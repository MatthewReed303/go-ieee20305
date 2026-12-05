// SPDX-License-Identifier: MIT

package tlsccm

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/tlsccm/internal/gotls"
)

// defaultHandshakeTimeout bounds a handshake when Options.HandshakeTimeout
// is zero.
const defaultHandshakeTimeout = 10 * time.Second

// closeWait bounds the wait of Close for the Close of the inner listener
// and of the connections in their handshake, and then for the goroutines
// of the listener: both waits together.
var closeWait = time.Second

// errCloseExited is the error of a Close of the inner listener that ended
// its goroutine (runtime.Goexit).
var errCloseExited = errors.New("tlsccm: the Close of the inner listener did not return")

// maxPending bounds the connections a listener holds before Accept returns
// them: in their handshake, or handshaken and waiting for Accept. A
// connection over the bound is closed at once.
var maxPending = 1024

// defaultPendingPerSource bounds the places of maxPending the connections
// of one source (sourceOf) hold when Options.MaxPendingPerSource is zero: a
// sixteenth, so that it takes 16 sources to hold every place. A connection
// over it is closed at once.
const defaultPendingPerSource = 64

// sourceOf is the source whose share the connections from a take: its IPv4
// address, or the /64 prefix of its IPv6 address, since one IPv6 host
// commonly has a whole /64. An IPv4 address mapped into IPv6 counts as the
// IPv4 address. An address that is no IP address and port has no source:
// its connections take only places of maxPending.
func sourceOf(a net.Addr) (netip.Prefix, bool) {
	var ap netip.AddrPort
	switch a := a.(type) {
	case nil:
		return netip.Prefix{}, false
	case *net.TCPAddr:
		ap = a.AddrPort()
	default:
		var err error
		if ap, err = netip.ParseAddrPort(a.String()); err != nil {
			return netip.Prefix{}, false
		}
	}
	ip := ap.Addr().Unmap().WithZone("")
	if !ip.IsValid() {
		return netip.Prefix{}, false
	}
	bits := 32
	if ip.Is6() {
		bits = 64
	}
	p, _ := ip.Prefix(bits) // cannot fail: bits is within the address
	return p, true
}

// testHookHandshaken, when set by a test, is called each time a handshake
// returns, before its timer is stopped.
var testHookHandshaken func()

// testHookReleased, when set by a test, is called each time a connection
// releases its place among the pending ones.
var testHookReleased func()

// testHookAddr, when set by a test, is called with the address of each
// connection once the listener has decided on it: when it has taken the
// share of its source (or has none), or was refused at the share, and
// when it was refused at the bound and closed.
var testHookAddr func(net.Addr)

// testHookStarted, when set by a test, is called by the goroutine of each
// connection given a place, as it starts.
var testHookStarted func()

// testHookAccepted, when set by a test, is called by Accept with each
// connection it receives, before it checks for Close.
var testHookAccepted func()

// maxRefusing bounds the goroutines that close the connections refused at
// the bound of pending (refuse). With every one of them still in a Close,
// a connection over the bound waits, on the accept loop, for one of them or
// for a place among the pending connections, whichever comes first.
var maxRefusing = 64

// listener completes the handshake of each connection of a gotls listener
// before Accept returns it, as net/http does for crypto/tls connections:
// net/http does not know gotls connections, and would otherwise run their
// handshakes on its own goroutine without a bound, and without logging
// their failures.
//
// The accept loop calls the inner Accept and no method of a connection: it
// gives each connection a place among at most maxPending before Accept
// returns them, and a goroutine of its own (handshake) until then. That
// goroutine takes the address of the connection (RemoteAddr), then a place
// of the share of its source (sourceOf), then runs the handshake. A
// connection over the share is closed on its own goroutine; one over
// maxPending is closed on one of at most maxRefusing goroutines (refuse).
// A connection holds its place for at most timeout, from before its
// RemoteAddr to the end of its handshake: the handshake runs no code of the
// application but the methods of the connection (the client's certificate
// is verified by package security), and a timer closes the connection at
// the timeout, which ends any read or write of it. A panic in a method of a
// connection fails that connection; runtime.Goexit in one ends its
// goroutine, and the connection is closed: both are counted (failed) and
// logged. The Logger is called on a goroutine of its own (logLane), after
// the connection is closed and its place released, so that a Logger that
// blocks or panics holds no connection and no place.
//
// A temporary Accept error goes to the caller, which net/http retries.
// Close closes the inner listener, and the connections in their handshake,
// on goroutines of their own, and closes the connections Accept has not
// returned. It waits for that and for the goroutines of the listener for
// at most closeWait, and then for a call of the Logger for at most
// logCloseWait. No goroutine of the listener waits for code of the
// application: one that is still in it when Close returns (the inner
// Accept or Close, a method of a connection, the Logger) is counted in
// running, or by the logLane, and ends when that code returns.
type listener struct {
	net.Listener
	timeout time.Duration
	log     *logLane // nil without a Logger

	conns chan net.Conn
	errs  chan error // temporary Accept errors, for the caller to retry

	// pending has a place for each connection the listener holds before
	// Accept returns it.
	pending chan struct{}
	// share bounds the places the connections of one source hold;
	// sources counts them, under sourceMu.
	share    int
	sourceMu sync.Mutex
	sources  map[netip.Prefix]int
	// refused counts the connections closed at the bound of pending,
	// refusedSource those closed at the share of their source.
	refused       atomic.Uint64
	refusedSource atomic.Uint64
	// refusing has a place for each goroutine that closes a connection
	// refused at the bound of pending.
	refusing chan struct{}
	// failed counts the calls of a method of a connection that panicked or
	// ended their goroutine (runtime.Goexit).
	failed atomic.Uint64

	// stopped is closed when acceptLoop returns; acceptErr is set before.
	stopped   chan struct{}
	acceptErr error

	ctx    context.Context
	cancel context.CancelFunc

	// mu guards running, closing, handshaking and the inFlight values;
	// idle is closed once closing is set and running is 0.
	mu sync.Mutex
	// running counts the goroutines of the listener: its accept loop,
	// its handshakes, the timers of the handshakes, the goroutines that
	// close refused connections, and the closers of Close. Each is counted
	// before it starts, by a goroutine that is counted itself, and
	// uncounted as it ends; a timer is uncounted when it is stopped.
	running int
	closing bool
	idle    chan struct{}
	// handshaking holds the connections in their handshake, under the TLS
	// layer, for Close to close.
	handshaking map[net.Conn]*inFlight
}

// inFlight is a handshake in progress: the timer that closes its
// connection at the timeout, and whether Close stopped it.
type inFlight struct {
	timer   *time.Timer
	stopped bool
}

func newListener(inner net.Listener, log ieee20305.Logger, timeout time.Duration, share int) *listener {
	ctx, cancel := context.WithCancel(context.Background())
	l := &listener{
		Listener: inner,
		timeout:  timeout,
		conns:    make(chan net.Conn),
		errs:     make(chan error),
		pending:  make(chan struct{}, maxPending),
		refusing: make(chan struct{}, maxRefusing),
		share:    min(share, maxPending),
		sources:  make(map[netip.Prefix]int),
		stopped:  make(chan struct{}),
		ctx:      ctx,
		cancel:   cancel,
		running:  1, // acceptLoop

		idle:        make(chan struct{}),
		handshaking: make(map[net.Conn]*inFlight),
	}
	if log != nil {
		l.log = newLogLane(log)
	}
	go l.acceptLoop()
	return l
}

// enter counts a goroutine of the listener before it starts.
func (l *listener) enter() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.running++
}

// leave uncounts a goroutine of the listener as it ends; the last one
// after Close closes idle. No goroutine of the listener waits for another.
func (l *listener) leave() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running--; l.running == 0 && l.closing {
		close(l.idle)
	}
}

func (l *listener) acceptLoop() {
	defer l.leave()
	defer close(l.stopped)
	for {
		c, err := l.Listener.Accept()
		if err == nil && l.ctx.Err() != nil {
			// Accepted as Close closed the listener.
			l.closeLate(c)
			l.acceptErr = net.ErrClosed
			return
		}
		if err == nil {
			l.admit(c)
			continue
		}
		if l.ctx.Err() == nil && temporary(err) {
			select {
			case l.errs <- err:
				continue
			case <-l.ctx.Done():
			}
		}
		if l.ctx.Err() != nil {
			err = net.ErrClosed
		}
		l.acceptErr = err
		return
	}
}

// admit starts the handshake of c on a goroutine of its own when it finds
// a place among the pending connections; otherwise it refuses c, on
// another goroutine (refuse). It calls no method of c. With every
// goroutine of refuse still in a Close, it waits for one of them, or for a
// place, which c then takes; once Close has begun, c is closed on a
// goroutine of its own.
func (l *listener) admit(c net.Conn) {
	select {
	case l.pending <- struct{}{}:
		l.enter()
		go l.handshake(c)
		return
	default:
	}
	select {
	case l.refusing <- struct{}{}:
	default:
		select {
		case l.refusing <- struct{}{}:
		case l.pending <- struct{}{}:
			l.enter()
			go l.handshake(c)
			return
		case <-l.ctx.Done():
			l.closeLate(c)
			return
		}
	}
	l.refused.Add(1)
	l.enter()
	go l.refuse(c)
}

// refuse closes c, which found no place among the pending connections, and
// logs that with the address of c, taken once c is closed. It holds a
// place of refusing.
func (l *listener) refuse(c net.Conn) {
	defer l.leave()
	defer func() { <-l.refusing }()
	raw := netConn(c)
	l.closeConn(raw)
	var addr net.Addr
	if !l.call("net.Conn.RemoteAddr", func() { addr = raw.RemoteAddr() }) {
		return
	}
	l.log.warnf("refused a connection from %s: %d connections are in their handshake or waiting for Accept", addrString(addr), cap(l.pending))
	if testHookAddr != nil {
		testHookAddr(addr)
	}
}

// closeLate closes c, accepted once Close has begun, on a goroutine of its
// own.
func (l *listener) closeLate(c net.Conn) {
	l.enter()
	go func() {
		defer l.leave()
		l.closeConn(netConn(c))
	}()
}

// netConn returns the connection of the inner listener under c.
func netConn(c net.Conn) net.Conn {
	if gc, ok := c.(*gotls.Conn); ok {
		return gc.NetConn()
	}
	return c
}

// addrString is the text of a, which may be nil.
func addrString(a net.Addr) string {
	if a == nil {
		return "an unknown address"
	}
	return a.String()
}

// call calls f, a method of a connection of the application named name,
// and reports whether it returned. A panic in it is recovered; with
// runtime.Goexit in it the goroutine ends once its deferred calls have
// run. Both are counted in failed, and logged.
func (l *listener) call(name string, f func()) (returned bool) {
	defer func() {
		if !returned {
			l.fail(name, recover())
		}
	}()
	f()
	return true
}

// fail counts and logs a call of a method of a connection, named name, that
// panicked with r, or that ended its goroutine when r is nil.
func (l *listener) fail(name string, r any) {
	l.failed.Add(1)
	if r != nil {
		l.log.warnf("a connection failed: %v", callback.Recovered(name, r))
		return
	}
	l.log.warnf("a connection failed: %s ended its goroutine (runtime.Goexit)", name)
}

// closeConn closes c, a connection of the application (see call).
func (l *listener) closeConn(c net.Conn) {
	l.call("net.Conn.Close", func() { _ = c.Close() })
}

// place is the place of a connection among the pending ones, and the place
// of the share of its source once it has taken one.
type place struct {
	l        *listener
	src      netip.Prefix
	sourced  bool
	released bool
}

// source takes a place of the share of the source of a, when a has one,
// and reports whether one was left; src is that source.
func (p *place) source(a net.Addr) (src netip.Prefix, ok bool) {
	src, hasSrc := sourceOf(a)
	if !hasSrc {
		return src, true
	}
	l := p.l
	l.sourceMu.Lock()
	n := l.sources[src]
	if n < l.share {
		l.sources[src] = n + 1
	}
	l.sourceMu.Unlock()
	if n >= l.share {
		return src, false
	}
	p.src, p.sourced = src, true
	return src, true
}

// release gives back the place, and that of the share, once.
func (p *place) release() {
	if p.released {
		return
	}
	p.released = true
	<-p.l.pending
	if p.sourced {
		p.l.unsource(p.src)
	}
	if testHookReleased != nil {
		testHookReleased()
	}
}

// unsource gives back a place of the share of src.
func (l *listener) unsource(src netip.Prefix) {
	l.sourceMu.Lock()
	defer l.sourceMu.Unlock()
	if l.sources[src]--; l.sources[src] == 0 {
		delete(l.sources, src)
	}
}

// temporary matches the errors the Serve loop of net/http retries, such as
// EMFILE, with the same check it uses.
func temporary(err error) bool {
	te, ok := err.(interface{ Temporary() bool })
	return ok && te.Temporary()
}

// handshake runs on a goroutine of its own for c, which holds a place
// among the pending connections that it gives back as it ends. Within the
// timeout, which runs from before the RemoteAddr of c, it takes the address
// of c and the place of the share of its source, and completes the
// handshake; then it hands c to Accept. A timer closes the connection at
// the timeout, and Close closes it too: either ends the reads and writes of
// the handshake. The handshake has no context, so that no goroutine of
// gotls waits for that Close.
func (l *listener) handshake(c net.Conn) {
	defer l.leave()
	p := &place{l: l}
	defer p.release()
	if testHookStarted != nil {
		testHookStarted()
	}
	gc, _ := c.(*gotls.Conn)
	raw := netConn(c)
	h := l.track(raw)
	if h == nil {
		l.closeConn(raw)
		return
	}
	o, expired, err := l.complete(gc, raw, h, p)
	if o.refused {
		l.refusedSource.Add(1)
		l.closeConn(raw)
		p.release()
		l.log.warnf("refused a connection from %s: %d connections from %s are in their handshake or waiting for Accept", o.addr, l.share, o.src)
		return
	}
	if expired {
		err = fmt.Errorf("no handshake within %v", l.timeout)
	}
	if err != nil {
		l.closeConn(c)
		p.release()
		// A handshake that Close cut short is not the peer's failure.
		if l.ctx.Err() == nil {
			l.log.warnf("TLS handshake error from %s: %v", o.addr, err.Error())
		}
		return
	}
	// A connection reaches this point only with its handshake done and its
	// timer stopped before it fired: no timer closes it later.
	select {
	case l.conns <- c:
	case <-l.ctx.Done():
		l.closeConn(c)
	}
}

// opening is what complete found of a connection: its address, and the
// source whose share it was refused.
type opening struct {
	addr    string
	src     netip.Prefix
	refused bool
	call    string // the method of the connection in progress
}

// complete takes the address of raw (RemoteAddr) and the place of the
// share of its source in p, and runs the handshake of gc unless that share
// is taken up (refused) or gc is nil; then it untracks raw, on every path.
// A panic in the connection is an error of the handshake, and
// runtime.Goexit in it closes raw before the goroutine ends: both are
// counted in failed. expired reports that the timer fired: the handshake
// has failed, whatever it returned, since the timer closes raw.
func (l *listener) complete(gc *gotls.Conn, raw net.Conn, h *inFlight, p *place) (o opening, expired bool, err error) {
	o = opening{addr: addrString(nil), call: "net.Conn.RemoteAddr"}
	returned := false
	defer func() {
		if !returned {
			if r := recover(); r != nil {
				l.failed.Add(1)
				err = callback.Recovered(o.call, r)
			} else {
				l.fail(o.call, nil)
				l.closeConn(raw)
			}
		}
		expired = l.untrack(raw, h)
	}()
	err = l.open(gc, raw, p, &o)
	returned = true
	return o, false, err
}

// open is the work of complete.
func (l *listener) open(gc *gotls.Conn, raw net.Conn, p *place, o *opening) error {
	a := raw.RemoteAddr()
	o.addr = addrString(a)
	src, ok := p.source(a)
	if testHookAddr != nil {
		testHookAddr(a)
	}
	if !ok {
		o.src, o.refused = src, true
		return nil
	}
	if gc == nil {
		return nil
	}
	o.call = "net.Conn"
	err := gc.Handshake()
	if testHookHandshaken != nil {
		testHookHandshaken()
	}
	return err
}

// track holds raw among the connections in their handshake, for Close to
// close, with a timer, counted, that closes it at the timeout; or returns
// nil once Close has begun.
func (l *listener) track(raw net.Conn) *inFlight {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closing {
		return nil
	}
	h := &inFlight{}
	l.running++
	h.timer = time.AfterFunc(l.timeout, func() { l.expire(raw) })
	l.handshaking[raw] = h
	return h
}

// untrack ends the handshake of raw: it stops its timer, and reports
// whether the timer had fired.
func (l *listener) untrack(raw net.Conn, h *inFlight) (expired bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.handshaking, raw)
	if h.timer.Stop() {
		l.running-- // this goroutine is counted too: running stays above 0
		return false
	}
	return !h.stopped
}

// expire closes the connection of a handshake at its timeout, on the
// timer's goroutine, which track counted.
func (l *listener) expire(raw net.Conn) {
	defer l.leave()
	l.closeConn(raw)
}

// Accept returns the next connection whose handshake succeeded.
func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		if testHookAccepted != nil {
			testHookAccepted()
		}
		// Both cases may be ready after Close: hand out no connection
		// once the listener is closed.
		select {
		case <-l.ctx.Done():
			l.closeConn(c)
			return nil, net.ErrClosed
		default:
			return c, nil
		}
	case err := <-l.errs:
		return nil, err
	case <-l.stopped:
		return nil, l.acceptErr
	case <-l.ctx.Done():
		// Closed while the accept loop may still be in the inner Accept.
		select {
		case <-l.stopped:
			return nil, l.acceptErr
		default:
			return nil, net.ErrClosed
		}
	}
}

// Close stops accepting: it closes the inner listener (closeAll) and the
// connections in their handshake (closeConns) on goroutines of their own,
// and ends the waits for Accept. It waits for the Close of the inner
// listener and then for the goroutines of the listener for at most
// closeWait in all, and then for the goroutine of
// the Logger for at most logCloseWait. A wait that runs out leaves the
// goroutines still in code of the application, counted (AbandonedCallbacks),
// and Close returns an error that matches ieee20305.ErrTimeout. A second
// Close returns net.ErrClosed.
func (l *listener) Close() error {
	// Canceled first: Accept returns no connection after this, and a
	// connection it returned before is no longer in handshaking.
	l.cancel()
	l.mu.Lock()
	if l.closing {
		l.mu.Unlock()
		return fmt.Errorf("tlsccm: %w", net.ErrClosed)
	}
	l.closing = true
	l.running++ // closeAll
	conns := make([]net.Conn, 0, len(l.handshaking))
	for c, h := range l.handshaking {
		conns = append(conns, c)
		// closeConns closes c: a timer that has not fired is not needed.
		if h.timer.Stop() {
			h.stopped = true
			l.running-- // closeAll and the handshake are counted: running stays above 0
		}
	}
	if len(conns) > 0 {
		l.running++ // closeConns
	}
	l.mu.Unlock()
	errc := make(chan error, 1)
	go l.closeAll(errc)
	if len(conns) > 0 {
		go l.closeConns(conns)
	}
	t := time.NewTimer(closeWait)
	defer t.Stop()
	var err error
	select {
	case err = <-errc:
		select {
		case <-l.idle:
		case <-t.C:
			err = errors.Join(err, l.timedOut())
		}
	case <-t.C:
		err = l.timedOut()
	}
	l.log.close()
	return err
}

// closeAll closes the inner listener and sends the error of that to errc.
// A Close that panics is an error of it.
func (l *listener) closeAll(errc chan<- error) {
	defer l.leave()
	sent := false
	defer func() {
		if !sent { // runtime.Goexit in the inner Close
			errc <- errCloseExited
		}
	}()
	err := closeOf("net.Listener.Close", l.Listener.Close)
	sent = true
	errc <- err
}

// closeConns closes conns in order (see call). When the Close of one ends
// the goroutine (runtime.Goexit), those after it are closed on a new one.
func (l *listener) closeConns(conns []net.Conn) {
	defer l.leave()
	i := 0
	defer func() {
		if i < len(conns)-1 { // runtime.Goexit in the Close of conns[i]
			l.enter()
			go l.closeConns(conns[i+1:])
		}
	}()
	for ; i < len(conns); i++ {
		l.closeConn(conns[i])
	}
}

// closeOf calls a Close of the application: a panic of it is its error.
func closeOf(name string, f func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = callback.Recovered(name, r)
		}
	}()
	return f()
}

// timedOut is the error of a Close whose wait ran out.
func (l *listener) timedOut() error {
	return fmt.Errorf("%w: tlsccm: the inner listener or a connection did not return within %v of Close", ieee20305.ErrTimeout, closeWait)
}

// AbandonedCallbacks returns, for a listener of NewListener that was
// closed, the goroutines that Close left in code of the application, each
// of which ends when that code returns: the Accept or Close of the inner
// listener, a method of a connection (its RemoteAddr, a read, write or
// Close), and a call of Options.Logger. It is 0 before Close, and for any
// other listener. Since v0.6.0.
func AbandonedCallbacks(nl net.Listener) int {
	l, ok := nl.(*listener)
	if !ok {
		return 0
	}
	l.mu.Lock()
	closing, n := l.closing, l.running
	l.mu.Unlock()
	if !closing {
		return 0
	}
	if l.log != nil {
		select {
		case <-l.log.done:
		default:
			n++
		}
	}
	return n
}
