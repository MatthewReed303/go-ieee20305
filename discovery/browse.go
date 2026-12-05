// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/dnsmsg"
	"github.com/otfabric/go-ieee20305/internal/lane"
)

// Intervals of the browser, variables so that tests can shorten them.
var (
	// firstRequery is the interval between the first and second query;
	// it doubles after each query up to maxRequery (RFC 6762, section 5.2).
	firstRequery = time.Second
	maxRequery   = time.Hour
	// sweepInterval is how often expired records are removed.
	sweepInterval = time.Second
	// resolveInterval is the interval between the first and second query
	// for a missing record of an instance; it doubles after each query up
	// to maxRequery (RFC 6762, section 5.2).
	resolveInterval = time.Second
)

// Bounds of the browser's cache, so that a peer on the link that floods
// records cannot grow it without end: a record of a new instance or host
// beyond them is dropped until records expire.
const (
	// maxCacheEntries bounds the instances, and the hosts, cached.
	maxCacheEntries = 1024
	// maxHostAddrs bounds the addresses cached of one host.
	maxHostAddrs = 16
	// maxCacheTTL bounds the TTL of a cached record to the 75 minutes
	// RFC 6762, section 10, recommends for records without a host name,
	// so that records of a peer with longer TTLs leave the cache in time;
	// the browser's periodic queries refresh records that are still
	// announced.
	maxCacheTTL = 4500
)

// BrowseOptions configures Browse.
type BrowseOptions struct {
	// Subtypes restricts browsing to servers announced under these
	// function-set subtypes, such as "_derp" or "_edev" (the leading
	// underscore is optional). Without subtypes Browse finds every
	// IEEE 2030.5 server.
	Subtypes []string
	// Interface is the network interface to browse on when Transport is
	// nil, and the zone of the IPv6 link-local addresses found. Nil means
	// the system's default multicast interface.
	Interface *net.Interface
	// Transport sends and receives the packets. Nil means a transport
	// from NewMulticastTransport(Interface). Browse closes it when it
	// ends.
	Transport PacketTransport
	// Unicast sets the unicast-response (QU) bit on the first query, so
	// that responders answer it directly instead of over multicast
	// (RFC 6762, section 5.4).
	Unicast bool
	// Logger receives the browser's log (see ieee20305.Logger), such as
	// queries that cannot be sent; none when nil. It runs on a goroutine
	// of its own: browseLogQueue (16) records wait for it, and a record
	// that finds them all waiting is dropped and counted
	// (BrowseDroppedLogRecords). When the browsing ends, the Logger gets
	// the records that wait for it, and BrowseAbandonedCallbacks counts
	// its goroutine while it is in the Logger. Since v0.17.0; before, the
	// Logger ran on the goroutines that read the responses, deliver and
	// write the queries, and one that blocked held them.
	Logger ieee20305.Logger
}

// Browse finds IEEE 2030.5 servers with multicast DNS: it queries for the
// PTR records of _smartenergy._tcp.local, or of
// <subtype>._sub._smartenergy._tcp.local for each subtype, at growing
// intervals, resolves the SRV, TXT, A and AAAA records of each instance
// found, and delivers a Service when an instance is complete or changes.
// When an instance is withdrawn with a goodbye or its records expire,
// Browse delivers it again with Removed set. Instances whose TXT record
// has no dcap key are ignored, as the standard requires.
//
// Each Service delivered is the receiver's: its TXT map and its slices are
// shared neither with the browser nor with another Service it delivers, so
// the receiver may keep and change them.
//
// Browsing goes on until ctx is done; then the channel is closed. The
// queries after the first are written on a goroutine of their own, and the
// packets read on another: the channel is closed without waiting for the
// transport, whose ReadPacket, WritePacket or Close still in progress is
// counted by BrowseAbandonedCallbacks until it returns; a query queued then
// is not written. Since v0.14.0; before, the channel was closed once the
// transport had closed and its ReadPacket had returned, and the queries
// were written on the goroutine that delivers.
func Browse(ctx context.Context, o BrowseOptions) (<-chan Service, error) {
	t := o.Transport
	if t == nil {
		var err error
		if t, err = NewMulticastTransport(o.Interface); err != nil {
			return nil, err
		}
	}
	inner := callback.Guard(ieee20305.ComponentLogger(o.Logger, "discovery"))
	b := &browser{
		t:        t,
		ifi:      o.Interface,
		queries:  map[string]string{},
		ptr:      map[string]map[string]time.Time{},
		srv:      map[string]srvEntry{},
		txt:      map[string]txtEntry{},
		addrs:    map[string]map[netip.Addr]time.Time{},
		names:    map[string]string{},
		emitted:  map[string]Service{},
		resolved: map[dnsmsg.Question]resolveState{},
	}
	if len(o.Subtypes) == 0 {
		b.queries[strings.ToLower(typeName)] = ""
		b.order = append(b.order, typeName)
	}
	for _, s := range o.Subtypes {
		n := subtypeName(s)
		b.queries[strings.ToLower(n)] = subtypeLabel(s)
		b.order = append(b.order, n)
	}
	b.logs = lane.New(lane.Options{Size: browseLogQueue, Start: b.startLogger, OnGoexit: func() {
		inner.Errorf("the Logger did not return normally (runtime.Goexit): its record is lost")
	}})
	b.log = browseLogger{b.logs, inner}
	if err := b.query(o.Unicast); err != nil {
		b.logs.Stop()
		_ = t.Close()
		return nil, err
	}
	out := make(chan Service)
	b.writes = make(chan []byte, browseQueue)
	go b.run(ctx, out)
	return out, nil
}

// browseQueue is how many messages of queries wait for the transport; a
// query that finds them all waiting is dropped, and logged: the browser
// queries again.
const browseQueue = 16

// browseLogQueue bounds the log records that wait for the Logger of a
// browser.
const browseLogQueue = 16

// droppedBrowseLogs counts the log records of every browser dropped
// because browseLogQueue records waited for its Logger, or because its
// browsing had ended.
var droppedBrowseLogs atomic.Uint64

// BrowseDroppedLogRecords returns the log records of every Browse dropped
// because browseLogQueue (16) records already waited for its Logger, or
// because its browsing had ended. Since v0.17.0.
func BrowseDroppedLogRecords() uint64 { return droppedBrowseLogs.Load() }

// browseLogger queues the records for the Logger of a browser on its lane,
// and counts those dropped.
type browseLogger struct {
	l     *lane.Lane
	inner ieee20305.Logger
}

func (g browseLogger) do(f func()) {
	if !g.l.Do(f) {
		droppedBrowseLogs.Add(1)
	}
}

func (g browseLogger) Debugf(format string, args ...any) {
	g.do(func() { g.inner.Debugf(format, args...) })
}

func (g browseLogger) Infof(format string, args ...any) {
	g.do(func() { g.inner.Infof(format, args...) })
}

func (g browseLogger) Warnf(format string, args ...any) {
	g.do(func() { g.inner.Warnf(format, args...) })
}

func (g browseLogger) Errorf(format string, args ...any) {
	g.do(func() { g.inner.Errorf(format, args...) })
}

// browseLogWorker counts the goroutine of the Logger, while it is in the
// Logger, as the goroutines in the transport are counted.
type browseLogWorker struct{ b *browser }

func (b *browser) startLogger() lane.Worker { return browseLogWorker{b} }

func (w browseLogWorker) Enter() { w.b.enter() }
func (w browseLogWorker) Leave() { w.b.leave() }
func (browseLogWorker) End()     {}

// abandonedBrowse counts the goroutines of ended browsers still in code of
// their transport.
var abandonedBrowse atomic.Int64

// BrowseAbandonedCallbacks returns the goroutines of the browsing of every
// Browse whose context is done and whose channel is closed that are still
// in the code of its transport (ReadPacket, WritePacket or Close), or, since
// v0.17.0, in its Logger: they end when it returns, and write nothing more.
// Since v0.14.0.
func BrowseAbandonedCallbacks() int { return int(abandonedBrowse.Load()) }

type srvEntry struct {
	target string
	port   uint16
	expiry time.Time
}

type txtEntry struct {
	txt    map[string]string
	expiry time.Time
}

type browser struct {
	t PacketTransport
	// writes are the messages of queries for the sender.
	writes chan []byte
	// inTransport counts the goroutines in code of the transport or of
	// the Logger, and ended is set when the channel is closed, both under
	// mu: from then on they count in abandonedBrowse.
	mu          sync.Mutex
	inTransport int
	ended       bool
	ifi         *net.Interface
	// log queues the records for the Logger on logs.
	log  ieee20305.Logger
	logs *lane.Lane
	// queries maps the lower-case names browsed for to their subtype
	// label, "" for the service type; order lists them as given.
	queries map[string]string
	order   []string
	// The cache, keyed by lower-case names: ptr maps an instance to the
	// browsed names that point to it, addrs a host to its addresses, each
	// with the expiry of the record.
	ptr   map[string]map[string]time.Time
	names map[string]string // instance key to the name as received
	srv   map[string]srvEntry
	txt   map[string]txtEntry
	addrs map[string]map[netip.Addr]time.Time
	// emitted holds the last Service delivered for each instance;
	// resolved the queries sent for each missing record.
	emitted  map[string]Service
	resolved map[dnsmsg.Question]resolveState
}

// resolveState is the time of the last query for a missing record and the
// interval until the next.
type resolveState struct {
	last     time.Time
	interval time.Duration
}

// send sends the questions qs, in as many messages as it takes to keep
// each within maxPacket bytes.
func (b *browser) send(qs []dnsmsg.Question, write func([]byte) error) error {
	for len(qs) > 0 {
		// The presentation form of a name plus two bytes bounds its
		// uncompressed wire form; each question adds type and class.
		n, size := 0, headerLen
		for n < len(qs) && (n == 0 || size+len(qs[n].Name)+6 <= maxPacket) {
			size += len(qs[n].Name) + 6
			n++
		}
		data, err := (&dnsmsg.Message{Questions: qs[:n]}).Encode()
		if err != nil {
			return err
		}
		if err := write(data); err != nil {
			return err
		}
		qs = qs[n:]
	}
	return nil
}

// headerLen is the size of a DNS message header.
const headerLen = 12

// query writes the first queries, on the caller's goroutine; the browser
// queues the others (queue).
func (b *browser) query(unicast bool) error {
	return b.send(b.questions(unicast), func(data []byte) error { return b.t.WritePacket(data, netip.AddrPort{}) })
}

// questions returns the PTR questions of the names browsed for.
func (b *browser) questions(unicast bool) []dnsmsg.Question {
	qs := make([]dnsmsg.Question, 0, len(b.order))
	for _, n := range b.order {
		qs = append(qs, dnsmsg.Question{Name: n, Type: dnsmsg.TypePTR, Class: dnsmsg.ClassINET, Unicast: unicast})
	}
	return qs
}

// queue queues the questions qs for the sender; a message that finds the
// queue full is dropped.
func (b *browser) queue(qs []dnsmsg.Question) error {
	return b.send(qs, func(data []byte) error {
		select {
		case b.writes <- data:
			return nil
		default:
			return errors.New("discovery: the queries waiting for the transport are too many: dropped")
		}
	})
}

// enter and leave bracket code of the transport, or of the Logger.
func (b *browser) enter() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inTransport++
	if b.ended {
		abandonedBrowse.Add(1)
	}
}

func (b *browser) leave() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inTransport--
	if b.ended {
		abandonedBrowse.Add(-1)
	}
}

// end notes that the channel is closed: the goroutines in code of the
// transport or of the Logger count in abandonedBrowse.
func (b *browser) end() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ended = true
	abandonedBrowse.Add(int64(b.inTransport))
}

// read reads the packets of the transport into in until ReadPacket fails,
// then closes in, or until ctx is done.
func (b *browser) read(ctx context.Context, in chan<- packet) {
	for {
		b.enter()
		data, src, err := b.readPacket()
		if err != nil {
			close(in)
			return
		}
		select {
		case in <- packet{data, src}:
		case <-ctx.Done():
			return
		}
	}
}

// readPacket is ReadPacket, which b.enter counted.
func (b *browser) readPacket() ([]byte, netip.AddrPort, error) {
	defer b.leave()
	return b.t.ReadPacket()
}

// sender writes the queued queries until ctx is done and none is queued;
// none once the channel is closed.
func (b *browser) sender(ctx context.Context) {
	for {
		var data []byte
		select {
		case data = <-b.writes:
		default:
			select {
			case data = <-b.writes:
			case <-ctx.Done():
				return
			}
		}
		b.enter()
		if err := b.writePacket(data); err != nil {
			b.log.Warnf("sending a query: %v", err)
		}
	}
}

// writePacket writes data unless the channel is closed; b.enter counted
// it.
func (b *browser) writePacket(data []byte) error {
	defer b.leave()
	b.mu.Lock()
	ended := b.ended
	b.mu.Unlock()
	if ended {
		return nil
	}
	return b.t.WritePacket(data, netip.AddrPort{})
}

func (b *browser) run(ctx context.Context, out chan<- Service) {
	in := make(chan packet)
	go b.read(ctx, in)
	go b.sender(ctx)
	defer func() {
		// The last out: the goroutines in the transport end when it
		// returns.
		b.enter()
		go func() {
			defer b.leave()
			_ = b.t.Close()
		}()
		b.end()
		// The Logger gets what is queued, on its goroutine, which is not
		// waited for while it is in the Logger.
		b.logs.Stop()
		close(out)
	}()

	interval := firstRequery
	requery := time.NewTimer(interval)
	defer requery.Stop()
	sweep := time.NewTicker(sweepInterval)
	defer sweep.Stop()
	for {
		var pending []Service
		select {
		case <-ctx.Done():
			return
		case p, ok := <-in:
			if !ok {
				return
			}
			pending = b.handle(p, time.Now())
		case <-requery.C:
			if err := b.queue(b.questions(false)); err != nil {
				b.log.Warnf("sending a query: %v", err)
			}
			interval = min(2*interval, maxRequery)
			requery.Reset(interval)
		case now := <-sweep.C:
			b.expire(now)
			pending = b.reconcile(now)
		}
		if !b.deliver(ctx, out, pending) {
			return
		}
	}
}

// deliver sends the services to the receiver, each with a TXT map and
// slices of its own, and reports whether ctx is still live: the browser
// goes on comparing what it holds with what it delivered.
func (b *browser) deliver(ctx context.Context, out chan<- Service, pending []Service) bool {
	for _, s := range pending {
		select {
		case out <- s.own():
		case <-ctx.Done():
			return false
		}
	}
	return true
}

// handle caches the records of a response and returns the services to
// deliver.
func (b *browser) handle(p packet, now time.Time) []Service {
	if p.src.Port() != Port {
		// RFC 6762, section 6: responses must come from port 5353.
		return nil
	}
	m, err := dnsmsg.Parse(p.data)
	if err != nil || !m.Response || m.Opcode != 0 || m.RCode != 0 {
		return nil
	}
	flushed := map[string]bool{}
	changed := false
	for _, r := range append(m.Answers, m.Additionals...) {
		if r.Class != dnsmsg.ClassINET {
			continue
		}
		key := strings.ToLower(r.Name)
		expiry := now.Add(time.Duration(min(r.TTL, maxCacheTTL)) * time.Second)
		switch d := r.Data.(type) {
		case *dnsmsg.PTR:
			if _, ok := b.queries[key]; !ok {
				continue
			}
			if _, ok := instanceOf(d.Target); !ok {
				continue
			}
			inst := strings.ToLower(d.Target)
			if r.TTL == 0 {
				delete(b.ptr[inst], key)
				changed = true
				continue
			}
			if b.ptr[inst] == nil && len(b.ptr) >= maxCacheEntries {
				continue
			}
			changed = true
			if b.ptr[inst] == nil {
				b.ptr[inst] = map[string]time.Time{}
			}
			b.names[inst] = d.Target
			b.ptr[inst][key] = expiry
		case *dnsmsg.SRV:
			if r.TTL == 0 {
				delete(b.srv, key)
				changed = true
				continue
			}
			if !cacheable(key, b.srv) {
				continue
			}
			changed = true
			b.srv[key] = srvEntry{target: d.Target, port: d.Port, expiry: expiry}
		case *dnsmsg.TXT:
			if r.TTL == 0 {
				delete(b.txt, key)
				changed = true
				continue
			}
			if !cacheable(key, b.txt) {
				continue
			}
			changed = true
			b.txt[key] = txtEntry{txt: parseTXT(d.Strings), expiry: expiry}
		case *dnsmsg.A:
			b.addAddr(key, d.Addr, r, expiry, flushed)
			changed = true
		case *dnsmsg.AAAA:
			b.addAddr(key, d.Addr, r, expiry, flushed)
			changed = true
		}
	}
	if !changed {
		// Nothing of the packet was cached: the services are as they
		// were, and the sweep sends the queries that are due.
		return nil
	}
	return b.reconcile(now)
}

// cacheable reports whether the SRV or TXT record of name may be cached in
// m: name is an instance of the service type, and m has room for it.
func cacheable[V any](name string, m map[string]V) bool {
	if _, ok := m[name]; ok {
		return true
	}
	if _, ok := instanceOf(name); !ok {
		return false
	}
	return len(m) < maxCacheEntries
}

// addAddr caches an address of host. The first cache-flush record of a
// host in a packet replaces the addresses cached before.
func (b *browser) addAddr(host string, a netip.Addr, r dnsmsg.Resource, expiry time.Time, flushed map[string]bool) {
	if r.CacheFlush && !flushed[host] {
		flushed[host] = true
		delete(b.addrs, host)
	}
	if r.TTL == 0 {
		delete(b.addrs[host], a)
		return
	}
	as := b.addrs[host]
	if as == nil {
		if len(b.addrs) >= maxCacheEntries {
			return
		}
		as = map[netip.Addr]time.Time{}
		b.addrs[host] = as
	}
	if _, ok := as[a]; !ok && len(as) >= maxHostAddrs {
		return
	}
	as[a] = expiry
}

// expire removes the records that expired at now.
func (b *browser) expire(now time.Time) {
	for inst, names := range b.ptr {
		maps.DeleteFunc(names, func(_ string, e time.Time) bool { return !now.Before(e) })
		if len(names) == 0 {
			delete(b.ptr, inst)
		}
	}
	maps.DeleteFunc(b.names, func(inst string, _ string) bool { return len(b.ptr[inst]) == 0 })
	maps.DeleteFunc(b.srv, func(_ string, e srvEntry) bool { return !now.Before(e.expiry) })
	maps.DeleteFunc(b.txt, func(_ string, e txtEntry) bool { return !now.Before(e.expiry) })
	for host, as := range b.addrs {
		maps.DeleteFunc(as, func(_ netip.Addr, e time.Time) bool { return !now.Before(e) })
		if len(as) == 0 {
			delete(b.addrs, host)
		}
	}
}

// reconcile returns the services that became complete, changed or went
// away, and queries for the missing records of incomplete instances.
func (b *browser) reconcile(now time.Time) []Service {
	insts := map[string]bool{}
	for inst := range b.ptr {
		insts[inst] = true
	}
	for inst := range b.emitted {
		insts[inst] = true
	}
	keys := slices.Sorted(maps.Keys(insts))
	var out []Service
	var missing []dnsmsg.Question
	needed := map[dnsmsg.Question]bool{}
	for _, inst := range keys {
		s, complete, need := b.service(inst)
		last, wasEmitted := b.emitted[inst]
		switch {
		case complete:
			if !wasEmitted || !equalServices(last, s) {
				b.emitted[inst] = s
				out = append(out, s)
			}
		case wasEmitted:
			delete(b.emitted, inst)
			last.Removed = true
			out = append(out, last)
		}
		for _, q := range need {
			key := q
			key.Name = strings.ToLower(q.Name)
			needed[key] = true
			st, ok := b.resolved[key]
			if ok && now.Sub(st.last) < st.interval {
				continue
			}
			if ok {
				st.interval = min(2*st.interval, maxRequery)
			} else {
				st.interval = resolveInterval
			}
			st.last = now
			b.resolved[key] = st
			missing = append(missing, q)
		}
	}
	// A record that is no longer missing starts again from the first
	// interval when it goes missing again.
	maps.DeleteFunc(b.resolved, func(q dnsmsg.Question, _ resolveState) bool { return !needed[q] })
	if len(missing) > 0 {
		if err := b.queue(missing); err != nil {
			b.log.Warnf("sending a query: %v", err)
		}
	}
	return out
}

// service builds the Service of an instance from the cache and reports
// whether it is complete, or which questions would complete it.
func (b *browser) service(inst string) (Service, bool, []dnsmsg.Question) {
	names := b.ptr[inst]
	if len(names) == 0 {
		return Service{}, false, nil
	}
	var s Service
	var full string
	for n := range names {
		if sub := b.queries[n]; sub != "" {
			s.Subtypes = append(s.Subtypes, sub)
		}
	}
	sort.Strings(s.Subtypes)
	srv, hasSRV := b.srv[inst]
	txt, hasTXT := b.txt[inst]
	if hasSRV {
		full = srv.target
	}
	var need []dnsmsg.Question
	q := func(name string, t dnsmsg.Type) {
		need = append(need, dnsmsg.Question{Name: name, Type: t, Class: dnsmsg.ClassINET})
	}
	if !hasSRV {
		q(b.names[inst], dnsmsg.TypeSRV)
	}
	if !hasTXT {
		q(b.names[inst], dnsmsg.TypeTXT)
	}
	if !hasSRV || !hasTXT {
		return s, false, need
	}
	s.Instance, _ = instanceOf(b.names[inst])
	s.Host = strings.TrimSuffix(full, ".")
	s.Port = int(srv.port)
	s.TXT = txt.txt
	for a := range b.addrs[strings.ToLower(full)] {
		if b.ifi != nil && a.Is6() && a.IsLinkLocalUnicast() {
			a = a.WithZone(b.ifi.Name)
		}
		s.Addrs = append(s.Addrs, a)
	}
	slices.SortFunc(s.Addrs, netip.Addr.Compare)
	if len(s.Addrs) == 0 {
		q(full, dnsmsg.TypeA)
		q(full, dnsmsg.TypeAAAA)
		return s, false, need
	}
	return s, s.TXT[KeyDcap] != "", nil
}

// instanceOf returns the instance label of name when name is an instance
// of the IEEE 2030.5 service type.
func instanceOf(name string) (string, bool) {
	labels, err := dnsmsg.SplitName(name)
	if err != nil || len(labels) != 4 {
		return "", false
	}
	if !dnsmsg.EqualNames(strings.Join(labels[1:], "."), typeName) {
		return "", false
	}
	return labels[0], true
}

func equalServices(a, b Service) bool {
	return a.Instance == b.Instance && a.Host == b.Host && a.Port == b.Port &&
		a.Removed == b.Removed &&
		slices.Equal(a.Addrs, b.Addrs) && slices.Equal(a.Subtypes, b.Subtypes) &&
		maps.Equal(a.TXT, b.TXT)
}
