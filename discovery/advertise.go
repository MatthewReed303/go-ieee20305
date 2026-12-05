// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/clamp"
	"github.com/otfabric/go-ieee20305/internal/dnsmsg"
	"github.com/otfabric/go-ieee20305/internal/lane"
)

// TTLs of the records of an advertisement (RFC 6762, section 10): records
// with a host name in them live 120 seconds, the others 75 minutes.
const (
	hostTTL  = 120
	otherTTL = 4500
	// legacyTTL caps the TTLs of answers to legacy unicast queries
	// (RFC 6762, section 6.7).
	legacyTTL = 10
)

// announceInterval is the interval between the two announcements of an
// advertisement, a variable so that tests can shorten it.
var announceInterval = time.Second

// enumName is the DNS-SD service type enumeration name (RFC 6763,
// section 9).
const enumName = "_services._dns-sd._udp." + Domain

// AdvertiseOptions configures Advertise.
type AdvertiseOptions struct {
	// Interface is the network interface to advertise on when Transport
	// is nil, and whose addresses are advertised when the Service has
	// none. Nil means the system's default multicast interface and the
	// addresses of every interface that is up.
	Interface *net.Interface
	// Transport sends and receives the packets. Nil means a transport
	// from NewMulticastTransport(Interface). The Advertisement closes it
	// when it is closed.
	Transport PacketTransport
	// Logger receives the advertisement's log (see ieee20305.Logger), such
	// as answers that cannot be sent; none when nil. It runs on a goroutine
	// of its own, never on the goroutines that read queries or write
	// packets: records wait for it in a queue of logQueue (16), and one
	// that finds the queue full is dropped and counted
	// (DroppedLogRecords). Since v0.15.0; before, those goroutines called
	// it.
	Logger ieee20305.Logger
}

// logQueue bounds the log records that wait for the Logger of an
// advertisement.
const logQueue = 16

// Advertisement is a service being advertised by Advertise.
type Advertisement struct {
	t       PacketTransport
	log     ieee20305.Logger
	svc     Service
	records []dnsmsg.Resource

	// mu orders the packets queued for the sender with closing: after
	// Close sets closed, nothing is queued but the goodbyes. No lock is
	// held while the transport writes.
	mu       sync.Mutex
	closed   bool
	announce []byte // an announcement for the sender, or nil
	// announcement is the announcement of the records, encoded.
	announcement []byte
	bye          []byte // the goodbyes for the sender, or nil
	wake         chan struct{}
	answers      chan outgoing
	dropped      atomic.Uint64
	// logs runs the Logger. writeErrors counts the packets the transport
	// failed to write; failLogged is set while a record of a failure
	// waits for the Logger, so that failures are logged at the pace of
	// the Logger.
	logs        *lane.Lane
	writeErrors atomic.Uint64
	failLogged  atomic.Bool

	// The sender writes every packet after the first announcement
	// (sender). byeSent is closed once the goodbyes were written, or
	// failed, with byeErr; gone once Close gave up waiting for them and
	// closed the transport. live counts the senders running.
	byeSent chan struct{}
	byeErr  error
	gone    chan struct{}
	live    atomic.Int32

	closing   chan struct{}
	done      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	err       error
}

// outgoing is an answer queued for the sender.
type outgoing struct {
	data []byte
	dst  netip.AddrPort
}

// answerQueue is the number of answers that wait for the transport. An
// answer to a query that finds the queue full is dropped and counted
// (DroppedAnswers): multicast DNS answers are best effort, and the
// querier asks again.
const answerQueue = 32

// goodbyeWait is the most Close waits for the goodbyes to be written, a
// variable so that tests can shorten it.
var goodbyeWait = time.Second

// Advertise announces s as an IEEE 2030.5 server with multicast DNS: it
// sends two announcements a second apart, answers the queries that match
// its records, and sends goodbyes when it is closed or ctx is done.
//
// s needs an Instance, a Port and a TXT record with a dcap path starting
// with "/"; "txtvers=1" is added when missing. Host is put in the .local
// domain and defaults to the host name of the system; Addrs default to
// the addresses of
// the interfaces (see AdvertiseOptions.Interface). The service is
// announced under ServiceType and each of its Subtypes. Advertise does
// not probe for name conflicts (RFC 6762, section 8).
//
// Advertise writes the first announcement itself, and returns its error.
// After that one goroutine of the advertisement writes every packet, in
// order, with no lock held: a WritePacket that blocks holds the packets
// after it, never the reading of queries or Close. Answers wait for it
// in a queue of answerQueue (32); one that finds the queue full is
// dropped and counted (DroppedAnswers).
func Advertise(ctx context.Context, s Service, o AdvertiseOptions) (*Advertisement, error) {
	s, err := completeService(s, o.Interface)
	if err != nil {
		return nil, err
	}
	t := o.Transport
	if t == nil {
		if t, err = NewMulticastTransport(o.Interface); err != nil {
			return nil, err
		}
	}
	inner := callback.Guard(ieee20305.ComponentLogger(o.Logger, "discovery"))
	a := &Advertisement{
		t:       t,
		svc:     s,
		records: records(s),
		wake:    make(chan struct{}, 1),
		answers: make(chan outgoing, answerQueue),
		byeSent: make(chan struct{}),
		gone:    make(chan struct{}),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
	}
	a.announcement, err = (&dnsmsg.Message{Header: responseHeader, Answers: a.records}).Encode()
	if err == nil {
		err = a.write(a.announcement, netip.AddrPort{})
	}
	if err != nil {
		_ = t.Close()
		return nil, err
	}
	a.logs = lane.New(lane.Options{Size: logQueue, Start: a.startLogger, OnGoexit: func() {
		inner.Errorf("the Logger did not return normally (runtime.Goexit): its record is lost")
	}})
	a.log = lane.Logger(a.logs, inner)
	a.startSender()
	a.wg.Go(func() {
		select {
		case <-time.After(announceInterval):
			a.queueAnnouncement()
		case <-a.closing:
		}
	})
	a.live.Add(1) // the reader, in ReadPacket
	go a.serve()
	go func() {
		select {
		case <-ctx.Done():
			_ = a.Close()
		case <-a.closing:
		}
	}()
	return a, nil
}

// Service returns the service as advertised, with its defaults filled in.
func (a *Advertisement) Service() Service { return a.svc }

// Close sends goodbyes for the records of the advertisement, stops
// answering queries and closes the transport. It returns the error of
// sending the goodbyes or closing the transport, the same on every call:
// it may be called more than once, and from several goroutines at once.
//
// The goodbyes are written after the packets queued before them. Close
// waits for them for at most one second: when the transport has not
// written them by then (a WritePacket that blocks), Close closes the
// transport all the same and its error matches ieee20305.ErrTimeout. The
// goroutine still in WritePacket is not waited for: AbandonedCallbacks
// counts it until it returns, and it writes nothing more. Since v0.13.0;
// before, Close waited for every WritePacket in progress and for the
// goodbyes without a bound.
//
// Then Close closes the transport, and waits for its Close and for its
// ReadPacket to return for at most one second more: when either has not,
// Close returns an error that matches ieee20305.ErrTimeout, and
// AbandonedCallbacks counts the goroutine in it until it returns. A Close
// of the transport that panics or ends its goroutine is an error of
// Close. Since v0.14.0; before, Close waited for both without a bound.
func (a *Advertisement) Close() error {
	a.closeOnce.Do(func() {
		close(a.closing)
		a.wg.Wait()
		bye := make([]dnsmsg.Resource, len(a.records))
		for i, r := range a.records {
			r.TTL = 0
			bye[i] = r
		}
		data, err := (&dnsmsg.Message{Header: responseHeader, Answers: bye}).Encode()
		a.mu.Lock()
		a.closed = true
		a.bye = data
		a.mu.Unlock()
		if err == nil {
			a.signal()
			timer := time.NewTimer(goodbyeWait)
			select {
			case <-a.byeSent:
				err = a.byeErr
			case <-timer.C:
				err = fmt.Errorf("%w: discovery: the goodbyes were not written within %v", ieee20305.ErrTimeout, goodbyeWait)
			}
			timer.Stop()
		}
		close(a.gone)
		a.err = errors.Join(err, a.closeTransport())
		// The Logger gets what is queued, on its goroutine, which Close
		// does not wait for while it is in the Logger (AbandonedCallbacks).
		a.logs.Stop()
	})
	return a.err
}

// logWorker counts the goroutine of the Logger in live.
type logWorker struct{ a *Advertisement }

func (a *Advertisement) startLogger() lane.Worker {
	a.live.Add(1)
	return logWorker{a}
}

func (logWorker) Enter() {}
func (logWorker) Leave() {}
func (w logWorker) End() { w.a.live.Add(-1) }

// writeFailed counts a packet the transport failed to write, and logs it
// unless a record of an earlier failure still waits for the Logger.
func (a *Advertisement) writeFailed(format string, arg any, err error) {
	n := a.writeErrors.Add(1)
	if !a.failLogged.CompareAndSwap(false, true) {
		return
	}
	if !a.logs.Do(func() {
		a.failLogged.Store(false)
		a.log.Warnf(format+": %v (%d packets not written so far)", arg, err, n)
	}) {
		a.failLogged.Store(false)
	}
}

// WriteErrors returns the packets (answers, announcements) the transport
// failed to write. Since v0.15.0.
func (a *Advertisement) WriteErrors() uint64 { return a.writeErrors.Load() }

// DroppedLogRecords returns the log records dropped because logQueue (16)
// records already waited for the Logger, or because the advertisement was
// closed (since v0.17.0). Since v0.15.0.
func (a *Advertisement) DroppedLogRecords() uint64 { return a.logs.Dropped() }

// closeTransport closes the transport on a goroutine of its own, counted
// in live, and waits goodbyeWait at most for its Close and then for the
// reader to return: neither waits for the other.
func (a *Advertisement) closeTransport() error {
	closed := make(chan error, 1)
	a.live.Add(1)
	go func() {
		err := errCloseExited
		defer func() {
			if r := recover(); r != nil {
				err = callback.Recovered("PacketTransport.Close", r)
			}
			a.live.Add(-1)
			closed <- err
		}()
		err = a.t.Close()
	}()
	timer := time.NewTimer(goodbyeWait)
	defer timer.Stop()
	select {
	case err := <-closed:
		select {
		case <-a.done:
			return err
		case <-timer.C:
			return errors.Join(err, fmt.Errorf("%w: discovery: the transport's ReadPacket did not return within %v of its Close", ieee20305.ErrTimeout, goodbyeWait))
		}
	case <-timer.C:
		return fmt.Errorf("%w: discovery: the transport's Close did not return within %v", ieee20305.ErrTimeout, goodbyeWait)
	}
}

// errCloseExited is the error of a Close of the transport that ended its
// goroutine.
var errCloseExited = errors.New("discovery: the transport's Close ended its goroutine (runtime.Goexit)")

// AbandonedCallbacks returns, once Close has returned, the goroutines of
// the advertisement still in the transport's WritePacket, ReadPacket or
// Close: Close did not wait for them. Zero before Close and once they have
// returned. Since v0.13.0; ReadPacket and Close since v0.14.0.
func (a *Advertisement) AbandonedCallbacks() int {
	select {
	case <-a.gone:
		return int(a.live.Load())
	default:
		return 0
	}
}

// DroppedAnswers returns the answers to queries that were dropped because
// answerQueue (32) answers already waited for the transport. Since v0.13.0.
func (a *Advertisement) DroppedAnswers() uint64 { return a.dropped.Load() }

var responseHeader = dnsmsg.Header{Response: true, Authoritative: true}

// queueAnnouncement queues the announcement of the records (as Advertise
// encoded it) for the sender. It runs before Close sets closed: Close
// waits for the goroutine that calls it.
func (a *Advertisement) queueAnnouncement() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.announce = a.announcement
	a.signal()
}

// queueAnswer queues the answer m to dst for the sender, or drops and
// counts it when the queue is full; none after Close.
func (a *Advertisement) queueAnswer(m *dnsmsg.Message, dst netip.AddrPort) {
	data, err := m.Encode()
	if err != nil {
		a.log.Warnf("answering %v: %v", dst, err)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	select {
	case a.answers <- outgoing{data, dst}:
	default:
		a.dropped.Add(1)
	}
}

// signal wakes the sender for an announcement or the goodbyes.
func (a *Advertisement) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// write writes data to dst with the transport, and returns a panic of
// WritePacket as its error.
func (a *Advertisement) write(data []byte, dst netip.AddrPort) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = callback.Recovered("PacketTransport.WritePacket", r)
		}
	}()
	return a.t.WritePacket(data, dst)
}

// startSender starts a sender, counted in live.
func (a *Advertisement) startSender() {
	a.live.Add(1)
	go a.sender()
}

// sender writes the packets queued for the transport, one at a time and
// in order, until it has written the goodbyes, or Close has given up on
// them. A WritePacket that ends the goroutine (runtime.Goexit) is logged;
// the sender goes on on a new goroutine, or, when that was the goodbyes,
// Close gets the failure.
func (a *Advertisement) sender() {
	returned, byeing := false, false
	defer func() {
		if returned {
			return
		}
		a.log.Errorf("the transport's WritePacket did not return normally (runtime.Goexit): the advertisement goes on")
		if byeing {
			a.finishBye(errWriteExited)
			return
		}
		a.startSender()
		a.live.Add(-1)
	}()
	for {
		select {
		case <-a.gone:
			returned = true
			a.live.Add(-1)
			return
		default:
		}
		select {
		case <-a.wake:
			a.mu.Lock()
			announce, bye := a.announce, a.bye
			a.announce = nil
			a.mu.Unlock()
			if announce != nil {
				if err := a.write(announce, netip.AddrPort{}); err != nil {
					a.writeFailed("announcing %s again", a.svc.Instance, err)
				}
			}
			if bye != nil {
				byeing = true
				err := a.write(bye, netip.AddrPort{})
				returned = true
				a.finishBye(err)
				return
			}
		case p := <-a.answers:
			if err := a.write(p.data, p.dst); err != nil {
				a.writeFailed("answering %v", p.dst, err)
			}
		}
	}
}

// finishBye ends the sender that wrote the goodbyes, with their error.
func (a *Advertisement) finishBye(err error) {
	a.byeErr = err
	a.live.Add(-1)
	close(a.byeSent)
}

// errWriteExited is the error of goodbyes whose WritePacket ended its
// goroutine.
var errWriteExited = errors.New("discovery: the transport's WritePacket ended its goroutine (runtime.Goexit)")

func (a *Advertisement) serve() {
	defer close(a.done)
	defer a.live.Add(-1)
	for {
		data, src, err := a.t.ReadPacket()
		if err != nil {
			return
		}
		if m, dst, ok := a.respond(data, src); ok {
			a.queueAnswer(m, dst)
		}
	}
}

// respond returns the response to the query data from src and where to
// send it, or false when the advertisement has nothing to answer.
func (a *Advertisement) respond(data []byte, src netip.AddrPort) (*dnsmsg.Message, netip.AddrPort, bool) {
	q, err := dnsmsg.Parse(data)
	if err != nil || q.Response || q.Opcode != 0 {
		return nil, netip.AddrPort{}, false
	}
	legacy := src.Port() != Port
	unicast := legacy
	// The known answers are checked once per record, and a question
	// asked again is answered once, so that the work is linear in the
	// size of the query.
	suppressed := make([]bool, len(a.records))
	for i, r := range a.records {
		suppressed[i] = knownAnswer(q.Answers, r)
	}
	seen := make(map[dnsmsg.Question]bool, min(len(q.Questions), len(a.records)))
	var answers []dnsmsg.Resource
	for _, qu := range q.Questions {
		key := qu
		key.Name = strings.ToLower(qu.Name)
		if seen[key] {
			continue
		}
		seen[key] = true
		matched := false
		for i, r := range a.records {
			if matches(qu, r) && !suppressed[i] && !contains(answers, r) {
				answers = append(answers, r)
				matched = true
			}
		}
		unicast = unicast || (matched && qu.Unicast)
	}
	if len(answers) == 0 {
		return nil, netip.AddrPort{}, false
	}
	var extra []dnsmsg.Resource
	for _, r := range answers {
		for _, x := range a.additionals(r) {
			if !contains(answers, x) && !contains(extra, x) {
				extra = append(extra, x)
			}
		}
	}
	m := &dnsmsg.Message{Header: responseHeader, Answers: answers, Additionals: extra}
	dst := netip.AddrPort{}
	if unicast {
		dst = src
	}
	if legacy {
		m.ID = q.ID
		m.Questions = q.Questions
		m.Answers = legacyRecords(m.Answers)
		m.Additionals = legacyRecords(m.Additionals)
	}
	return m, dst, true
}

// additionals returns the records RFC 6763, section 12, recommends adding
// to an answer r.
func (a *Advertisement) additionals(r dnsmsg.Resource) []dnsmsg.Resource {
	var target string
	var types []dnsmsg.Type
	switch d := r.Data.(type) {
	case *dnsmsg.PTR:
		target, types = d.Target, []dnsmsg.Type{dnsmsg.TypeSRV, dnsmsg.TypeTXT}
	case *dnsmsg.SRV:
		target = d.Target
	default:
		return nil
	}
	var out []dnsmsg.Resource
	for _, x := range a.records {
		if dnsmsg.EqualNames(x.Name, target) && (len(types) == 0 || containsType(types, x.Type())) {
			out = append(out, x)
			out = append(out, a.additionals(x)...)
		}
	}
	return out
}

func containsType(ts []dnsmsg.Type, t dnsmsg.Type) bool {
	return slices.Contains(ts, t)
}

func matches(q dnsmsg.Question, r dnsmsg.Resource) bool {
	return (q.Class == dnsmsg.ClassINET || q.Class == dnsmsg.ClassANY) &&
		(q.Type == r.Type() || q.Type == dnsmsg.TypeANY) &&
		dnsmsg.EqualNames(q.Name, r.Name)
}

// knownAnswer reports whether the querier listed r among its known
// answers with at least half its TTL left (RFC 6762, section 7.1).
func knownAnswer(known []dnsmsg.Resource, r dnsmsg.Resource) bool {
	for _, k := range known {
		if sameRecord(k, r) && k.TTL >= r.TTL/2 {
			return true
		}
	}
	return false
}

func contains(rs []dnsmsg.Resource, r dnsmsg.Resource) bool {
	for _, x := range rs {
		if sameRecord(x, r) {
			return true
		}
	}
	return false
}

// sameRecord reports whether two records have the same name, type, class
// and data.
func sameRecord(a, b dnsmsg.Resource) bool {
	if !dnsmsg.EqualNames(a.Name, b.Name) || a.Class != b.Class || a.Type() != b.Type() {
		return false
	}
	switch x := a.Data.(type) {
	case *dnsmsg.PTR:
		y, ok := b.Data.(*dnsmsg.PTR)
		return ok && dnsmsg.EqualNames(x.Target, y.Target)
	case *dnsmsg.SRV:
		y, ok := b.Data.(*dnsmsg.SRV)
		return ok && x.Port == y.Port && x.Priority == y.Priority && x.Weight == y.Weight &&
			dnsmsg.EqualNames(x.Target, y.Target)
	case *dnsmsg.TXT:
		y, ok := b.Data.(*dnsmsg.TXT)
		return ok && slices.Equal(x.Strings, y.Strings)
	case *dnsmsg.A:
		y, ok := b.Data.(*dnsmsg.A)
		return ok && x.Addr == y.Addr
	case *dnsmsg.AAAA:
		y, ok := b.Data.(*dnsmsg.AAAA)
		return ok && x.Addr == y.Addr
	default:
		return false
	}
}

func legacyRecords(rs []dnsmsg.Resource) []dnsmsg.Resource {
	out := make([]dnsmsg.Resource, len(rs))
	for i, r := range rs {
		r.CacheFlush = false
		r.TTL = min(r.TTL, legacyTTL)
		out[i] = r
	}
	return out
}

// completeService checks s and fills in its defaults.
func completeService(s Service, ifi *net.Interface) (Service, error) {
	if s.Instance == "" {
		return s, fmt.Errorf("%w: discovery: service without an instance name", ieee20305.ErrConfiguration)
	}
	if s.Port < 1 || s.Port > 0xffff {
		return s, fmt.Errorf("%w: discovery: service port %d out of range", ieee20305.ErrConfiguration, s.Port)
	}
	if dcap := s.TXT[KeyDcap]; !strings.HasPrefix(dcap, "/") {
		return s, fmt.Errorf("%w: dcap=%q", ErrNoDcap, dcap)
	}
	s.TXT = maps.Clone(s.TXT)
	if _, ok := s.TXT[KeyTXTVersion]; !ok {
		s.TXT[KeyTXTVersion] = "1"
	}
	if s.Host == "" {
		h, err := os.Hostname()
		if err != nil {
			return s, fmt.Errorf("%w: discovery: host name: %w", ieee20305.ErrConfiguration, err)
		}
		s.Host, _, _ = strings.Cut(h, ".")
	}
	s.Host = strings.TrimSuffix(s.Host, ".")
	if !strings.HasSuffix(strings.ToLower(s.Host), "."+Domain) {
		s.Host += "." + Domain
	}
	if len(s.Addrs) == 0 {
		addrs, err := interfaceAddrs(ifi)
		if err != nil {
			return s, err
		}
		s.Addrs = addrs
	}
	if len(s.Addrs) == 0 {
		return s, fmt.Errorf("%w: discovery: no address to advertise", ieee20305.ErrConfiguration)
	}
	subs := make([]string, 0, len(s.Subtypes))
	for _, sub := range s.Subtypes {
		subs = append(subs, subtypeLabel(sub))
	}
	s.Subtypes = subs
	s.Removed = false
	if _, err := (&dnsmsg.Message{Answers: records(s)}).Encode(); err != nil {
		return s, fmt.Errorf("%w: discovery: service cannot be advertised: %w", ieee20305.ErrConfiguration, err)
	}
	return s, nil
}

// interfaceAddrs returns the unicast addresses of ifi, or of every
// interface that is up and not a loopback when ifi is nil.
func interfaceAddrs(ifi *net.Interface) ([]netip.Addr, error) {
	ifis := []net.Interface{}
	if ifi != nil {
		ifis = append(ifis, *ifi)
	} else {
		all, err := net.Interfaces()
		if err != nil {
			return nil, fmt.Errorf("discovery: interfaces: %w", err)
		}
		for _, i := range all {
			if i.Flags&net.FlagUp != 0 && i.Flags&net.FlagLoopback == 0 {
				ifis = append(ifis, i)
			}
		}
	}
	var out []netip.Addr
	for _, i := range ifis {
		as, err := i.Addrs()
		if err != nil {
			return nil, fmt.Errorf("discovery: addresses of %s: %w", i.Name, err)
		}
		for _, a := range as {
			if p, err := netip.ParsePrefix(a.String()); err == nil {
				out = append(out, p.Addr().WithZone(""))
			}
		}
	}
	return out, nil
}

// records returns the records that advertise s.
func records(s Service) []dnsmsg.Resource {
	inst := instanceName(s.Instance)
	rec := func(name string, flush bool, ttl uint32, d dnsmsg.RData) dnsmsg.Resource {
		return dnsmsg.Resource{Name: name, Class: dnsmsg.ClassINET, CacheFlush: flush, TTL: ttl, Data: d}
	}
	rs := []dnsmsg.Resource{
		rec(typeName, false, otherTTL, &dnsmsg.PTR{Target: inst}),
	}
	for _, sub := range s.Subtypes {
		rs = append(rs, rec(subtypeName(sub), false, otherTTL, &dnsmsg.PTR{Target: inst}))
	}
	rs = append(rs,
		rec(enumName, false, otherTTL, &dnsmsg.PTR{Target: typeName}),
		rec(inst, true, hostTTL, &dnsmsg.SRV{Port: clamp.Uint16(s.Port), Target: s.Host}),
		rec(inst, true, otherTTL, &dnsmsg.TXT{Strings: txtStrings(s.TXT)}),
	)
	for _, a := range s.Addrs {
		if a.Unmap().Is4() {
			rs = append(rs, rec(s.Host, true, hostTTL, &dnsmsg.A{Addr: a.Unmap()}))
		} else {
			rs = append(rs, rec(s.Host, true, hostTTL, &dnsmsg.AAAA{Addr: a.WithZone("")}))
		}
	}
	return rs
}
