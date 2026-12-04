// SPDX-License-Identifier: MIT

package tlsccm

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/tlsccm/internal/gotls"
)

// defaultHandshakeTimeout bounds a handshake when Options.HandshakeTimeout
// is zero.
const defaultHandshakeTimeout = 10 * time.Second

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
// timeout: the handshake runs no code of the application (the client's
// certificate is verified by package security), and the end of its
// context closes the connection, which ends any read or write of it. The
// Logger is called on a goroutine of its own (logLane), after the
// connection is closed and its place released, so that a Logger that
// blocks or panics holds no connection and no place.
//
// A temporary Accept error goes to the caller, which net/http retries.
// Close cancels the handshakes in flight, closes the connections Accept
// has not returned, and returns once every goroutine of the listener has
// ended, except one that is still in a call of the Logger after
// logCloseWait: that call is abandoned.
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
	wg     sync.WaitGroup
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
	}
	if log != nil {
		l.log = newLogLane(log)
	}
	l.wg.Add(1)
	go l.acceptLoop()
	return l
}

func (l *listener) acceptLoop() {
	defer l.wg.Done()
	defer close(l.stopped)
	for {
		c, err := l.Listener.Accept()
		if err == nil {
			if release, ok := l.reserve(c); ok {
				l.wg.Add(1)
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
// only.
func (l *listener) handshake(c net.Conn, release func()) {
	defer l.wg.Done()
	defer release()
	if gc, ok := c.(*gotls.Conn); ok {
		ctx, cancel := context.WithTimeout(l.ctx, l.timeout)
		err := gc.HandshakeContext(ctx)
		cancel()
		if err != nil {
			addr := c.RemoteAddr().String()
			_ = c.Close()
			release()
			// A handshake that Close cut short is not the peer's failure.
			if l.ctx.Err() == nil {
				l.log.warnf("TLS handshake error from %s: %v", addr, err.Error())
			}
			return
		}
	}
	select {
	case l.conns <- c:
	case <-l.ctx.Done():
		_ = c.Close()
	}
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
	}
}

// Close stops accepting, cancels the handshakes in flight, and waits for
// the goroutines of the listener, which call no code of the application
// but the inner listener; then for the goroutine of the Logger for at most
// logCloseWait.
func (l *listener) Close() error {
	l.cancel()
	err := l.Listener.Close()
	l.wg.Wait()
	l.log.close()
	return err
}
