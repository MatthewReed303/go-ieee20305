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

// listener completes the handshake of each connection of a gotls listener
// before Accept returns it, as net/http does for crypto/tls connections:
// net/http does not know gotls connections, and would otherwise run their
// handshakes on its own goroutine without a bound, and without logging
// their failures.
//
// It holds at most maxPending connections before Accept returns them, each
// on a goroutine of its own until then, and at most share of them from one
// source (sourceOf): a connection over either bound is closed as it is
// accepted. A connection holds its place in its handshake for at most
// timeout: the handshake runs no code of the application but the reads
// and writes of the connection (the client's certificate is verified by
// package security), and a timer closes the connection at the timeout,
// which ends any read or write of it. The Logger is called on a goroutine
// of its own (logLane), after the connection is closed and its place
// released, so that a Logger that blocks or panics holds no connection and
// no place.
//
// A temporary Accept error goes to the caller, which net/http retries.
// Close closes the inner listener and the connections in their handshake
// on a goroutine of its own, and closes the connections Accept has not
// returned. It waits for that and for the goroutines of the listener for
// at most closeWait, and then for a call of the Logger for at most
// logCloseWait. No goroutine of the listener waits for code of the
// application: one that is still in it when Close returns (the inner
// Accept or Close, a read, write or Close of a connection, the Logger) is
// counted in running, or by the logLane, and ends when that code returns.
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

	// stopped is closed when acceptLoop returns; acceptErr is set before.
	stopped   chan struct{}
	acceptErr error

	ctx    context.Context
	cancel context.CancelFunc

	// mu guards running, closing, handshaking and the inFlight values;
	// idle is closed once closing is set and running is 0.
	mu sync.Mutex
	// running counts the goroutines of the listener: its accept loop,
	// its handshakes, the timers of the handshakes, and the closer of
	// Close. Each is counted before it starts and uncounted as it ends; a
	// timer is uncounted when it is stopped.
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
			_ = c.Close()
			l.acceptErr = net.ErrClosed
			return
		}
		if err == nil {
			if release, ok := l.reserve(c); ok {
				l.enter()
				go l.handshake(c, release)
			}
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

// reserve takes a place for c among the pending connections, and one of
// the share of its source. When either is taken up it closes c, counts and
// logs that, and reports false. release gives both back, once.
func (l *listener) reserve(c net.Conn) (release func(), ok bool) {
	select {
	case l.pending <- struct{}{}:
	default:
		l.refuse(c, &l.refused, "%d connections are in their handshake or waiting for Accept", cap(l.pending))
		return nil, false
	}
	src, hasSrc := sourceOf(c.RemoteAddr())
	if hasSrc {
		l.sourceMu.Lock()
		n := l.sources[src]
		if n < l.share {
			l.sources[src] = n + 1
		}
		l.sourceMu.Unlock()
		if n >= l.share {
			<-l.pending
			l.refuse(c, &l.refusedSource, "%d connections from %s are in their handshake or waiting for Accept", l.share, src)
			return nil, false
		}
	}
	released := false
	return func() {
		if released {
			return
		}
		released = true
		<-l.pending
		if hasSrc {
			l.unsource(src)
		}
		if testHookReleased != nil {
			testHookReleased()
		}
	}, true
}

// refuse closes c, counts it in n and logs why.
func (l *listener) refuse(c net.Conn, n *atomic.Uint64, why string, args ...any) {
	n.Add(1)
	addr := c.RemoteAddr().String()
	_ = c.Close()
	l.log.warnf("refused a connection from %s: "+why, append([]any{addr}, args...)...)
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

// handshake completes the handshake of c, which holds a place that release
// gives back, and hands c to Accept. release is called on this goroutine
// only. A timer closes the connection at the timeout, and Close closes it
// too: either ends the reads and writes of the handshake. The handshake
// has no context, so that no goroutine of gotls waits for that Close.
func (l *listener) handshake(c net.Conn, release func()) {
	defer l.leave()
	defer release()
	if gc, ok := c.(*gotls.Conn); ok {
		raw := gc.NetConn()
		h := l.track(raw)
		if h == nil {
			_ = closeOf("net.Conn.Close", raw.Close)
			return
		}
		expired, err := l.complete(gc, raw, h)
		if expired {
			err = fmt.Errorf("no handshake within %v", l.timeout)
		}
		if err != nil {
			addr := c.RemoteAddr().String()
			_ = closeOf("net.Conn.Close", c.Close)
			release()
			// A handshake that Close cut short is not the peer's failure.
			if l.ctx.Err() == nil {
				l.log.warnf("TLS handshake error from %s: %v", addr, err.Error())
			}
			return
		}
	}
	// A connection reaches this point only with its handshake done and its
	// timer stopped before it fired: no timer closes it later.
	select {
	case l.conns <- c:
	case <-l.ctx.Done():
		_ = closeOf("net.Conn.Close", c.Close)
	}
}

// complete runs the handshake of gc, whose connection is raw, and then
// untracks raw, on every path: a panic in the connection is an error of
// the handshake, and runtime.Goexit in it closes raw before the goroutine
// ends. expired reports that the timer fired: the handshake has failed,
// whatever it returned, since the timer closes raw.
func (l *listener) complete(gc *gotls.Conn, raw net.Conn, h *inFlight) (expired bool, err error) {
	returned := false
	defer func() {
		if r := recover(); r != nil {
			err = callback.Recovered("net.Conn", r)
		} else if !returned {
			_ = closeOf("net.Conn.Close", raw.Close)
		}
		expired = l.untrack(raw, h)
	}()
	err = gc.Handshake()
	returned = true
	if testHookHandshaken != nil {
		testHookHandshaken()
	}
	return false, err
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
	_ = closeOf("net.Conn.Close", raw.Close)
}

// Accept returns the next connection whose handshake succeeded.
func (l *listener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		// Both cases may be ready after Close: hand out no connection
		// once the listener is closed.
		select {
		case <-l.ctx.Done():
			_ = c.Close()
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

// Close stops accepting: it closes the inner listener and the connections
// in their handshake on a goroutine of its own (closeAll), and ends the
// waits for Accept. It waits for that goroutine and then for the others of
// the listener for at most closeWait in all, and then for the goroutine of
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
		// closeAll closes c: a timer that has not fired is not needed.
		if h.timer.Stop() {
			h.stopped = true
			l.running-- // closeAll and the handshake are counted: running stays above 0
		}
	}
	l.mu.Unlock()
	errc := make(chan error, 1)
	go l.closeAll(conns, errc)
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

// closeAll closes the inner listener, sends the error of that to errc, and
// closes conns. A Close that panics is an error of it.
func (l *listener) closeAll(conns []net.Conn, errc chan<- error) {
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
	for _, c := range conns {
		_ = closeOf("net.Conn.Close", c.Close)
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
// listener, a read, write or Close of a connection, and a call of
// Options.Logger. It is 0 before Close, and for any other listener.
// Since v0.6.0.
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
