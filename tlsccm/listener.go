// SPDX-License-Identifier: MIT

package tlsccm

import (
	"context"
	"net"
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
// on a goroutine of its own until then: a connection over the bound is
// closed as it is accepted. The Logger is called on a goroutine of its own
// (logLane), after the connection is closed and its place released, so
// that a Logger that blocks or panics holds no connection and no place.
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
	// refused counts the connections closed at the bound.
	refused atomic.Uint64

	// stopped is closed when acceptLoop returns; acceptErr is set before.
	stopped   chan struct{}
	acceptErr error

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newListener(inner net.Listener, log ieee20305.Logger, timeout time.Duration) *listener {
	ctx, cancel := context.WithCancel(context.Background())
	l := &listener{
		Listener: inner,
		timeout:  timeout,
		conns:    make(chan net.Conn),
		errs:     make(chan error),
		pending:  make(chan struct{}, maxPending),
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
			select {
			case l.pending <- struct{}{}:
				l.wg.Add(1)
				go l.handshake(c)
			default:
				l.refused.Add(1)
				addr := c.RemoteAddr().String()
				_ = c.Close()
				l.log.warnf("refused a connection from %s: %d connections are in their handshake or waiting for Accept", addr, cap(l.pending))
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

// temporary matches the errors the Serve loop of net/http retries, such as
// EMFILE, with the same check it uses.
func temporary(err error) bool {
	te, ok := err.(interface{ Temporary() bool })
	return ok && te.Temporary()
}

func (l *listener) handshake(c net.Conn) {
	defer l.wg.Done()
	released := false
	release := func() {
		if !released {
			released = true
			<-l.pending
			if testHookReleased != nil {
				testHookReleased()
			}
		}
	}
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
