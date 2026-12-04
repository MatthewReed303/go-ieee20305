// SPDX-License-Identifier: MIT

package tlsccm

import (
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
)

// heldListener is an inner listener of the application that returns the
// connections of conns. Its Accept, when holdAccept, and its Close, when
// holdClose, hold until open is closed, whatever Close does, and the held
// Accept then returns late when it is set; failClose runs in Close once
// the listener is closed.
type heldListener struct {
	conns      chan net.Conn
	open       chan struct{}
	holdAccept bool
	holdClose  bool
	failClose  func()
	late       net.Conn

	once   sync.Once
	closed chan struct{}
}

func newHeldListener(open chan struct{}) *heldListener {
	return &heldListener{conns: make(chan net.Conn, 1), open: open, closed: make(chan struct{})}
}

func (h *heldListener) Accept() (net.Conn, error) {
	if h.holdAccept {
		<-h.open
		if h.late != nil {
			c := h.late
			h.late = nil
			return c, nil
		}
		return nil, net.ErrClosed
	}
	select {
	case c := <-h.conns:
		return c, nil
	case <-h.closed:
		return nil, net.ErrClosed
	}
}

func (h *heldListener) Close() error {
	h.once.Do(func() { close(h.closed) })
	if h.failClose != nil {
		h.failClose()
	}
	if h.holdClose {
		<-h.open
	}
	return nil
}

func (h *heldListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443} }

// heldConn is a connection of the application whose Read, when holdRead,
// and whose Close, when holdClose, hold until open is closed, whatever
// Close or a deadline does. Otherwise Read ends at once with io.EOF. Its
// first RemoteAddr, when addr is set, tells of its call on addr and waits
// for a value of it.
type heldConn struct {
	net.Conn  // nil: the methods it would serve are not called
	open      chan struct{}
	holdRead  bool
	holdClose bool
	addr      chan struct{}
	closed    atomic.Bool
}

func (c *heldConn) Read([]byte) (int, error) {
	if c.holdRead {
		<-c.open
	}
	return 0, io.EOF
}

func (c *heldConn) Write(b []byte) (int, error) { return len(b), nil }

func (c *heldConn) Close() error {
	c.closed.Store(true)
	if c.holdClose {
		<-c.open
	}
	return nil
}

func (c *heldConn) RemoteAddr() net.Addr {
	if a := c.addr; a != nil {
		c.addr = nil
		a <- struct{}{}
		<-a
	}
	return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 50000}
}

func (c *heldConn) SetDeadline(time.Time) error      { return nil }
func (c *heldConn) SetReadDeadline(time.Time) error  { return nil }
func (c *heldConn) SetWriteDeadline(time.Time) error { return nil }

// onlyHeld checks that the goroutines started since before are n, each
// with frame in its stack.
func onlyHeld(t *testing.T, before leakcheck.Snapshot, frame string, n int) {
	t.Helper()
	left := before.Leaked(0)
	ok := len(left) == n
	for _, g := range left {
		ok = ok && strings.Contains(g.Stack, frame)
	}
	if !ok {
		t.Errorf("want %d goroutine(s), each in %s; %s", n, frame, leakcheck.Report(left))
	}
}

// C11. Close of a listener whose inner listener, connection or Logger
// does not return: Close returns after closeWait (and logCloseWait for the
// Logger) with ErrTimeout, or with no error when only the Logger holds,
// and leaves only the goroutines in that code, counted until they return.
func TestCloseWithHeldApplicationCode(t *testing.T) {
	c := newTestCerts(t)
	for _, tc := range []struct {
		name  string
		setup func(h *heldListener, open chan struct{}, o *Options)
		frame string
		held  int
		wait  time.Duration
		// timeout: Close returns ErrTimeout (the Logger is abandoned
		// without an error)
		timeout bool
	}{
		{"inner Accept", func(h *heldListener, _ chan struct{}, _ *Options) {
			h.holdAccept = true
		}, "(*heldListener).Accept", 1, closeWait, true},
		{"inner Close", func(h *heldListener, _ chan struct{}, _ *Options) {
			h.holdClose = true
		}, "(*heldListener).Close", 1, closeWait, true},
		{"Read in a handshake", func(h *heldListener, open chan struct{}, _ *Options) {
			h.conns <- &heldConn{open: open, holdRead: true}
		}, "(*heldConn).Read", 1, closeWait, true},
		// The timer closes the connection at the timeout, and Close
		// again: the handshake's Read and both Closes are held.
		{"Read and Close in a handshake", func(h *heldListener, open chan struct{}, o *Options) {
			h.conns <- &heldConn{open: open, holdRead: true, holdClose: true}
			o.HandshakeTimeout = time.Second
		}, "(*heldConn).", 3, closeWait, true},
		{"Logger", func(h *heldListener, open chan struct{}, o *Options) {
			h.conns <- &heldConn{open: open}
			o.Logger = &lineLog{gate: open}
		}, "(*lineLog).Warnf", 1, logCloseWait, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				before := leakcheck.Take()
				open := make(chan struct{})
				h := newHeldListener(open)
				var o Options
				tc.setup(h, open, &o)
				nl, err := NewListener(h, c.server, c.roots, o)
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(2 * time.Second) // past the handshake timeout of the case that sets one
				synctest.Wait()
				if n := AbandonedCallbacks(nl); n != 0 {
					t.Errorf("AbandonedCallbacks = %d before Close, want 0", n)
				}
				start := time.Now()
				err = nl.Close()
				if d := time.Since(start); d != tc.wait {
					t.Errorf("Close took %v, want %v", d, tc.wait)
				}
				if timedOut := errors.Is(err, ieee20305.ErrTimeout); timedOut != tc.timeout {
					t.Errorf("Close = %v", err)
				}
				if _, err := nl.Accept(); !errors.Is(err, net.ErrClosed) {
					t.Errorf("Accept after Close = %v, want net.ErrClosed", err)
				}
				synctest.Wait()
				if n := AbandonedCallbacks(nl); n != tc.held {
					t.Errorf("AbandonedCallbacks = %d, want %d", n, tc.held)
				}
				onlyHeld(t, before, tc.frame, tc.held)
				close(open)
				synctest.Wait()
				if n := AbandonedCallbacks(nl); n != 0 {
					t.Errorf("AbandonedCallbacks = %d once the code returned, want 0", n)
				}
				onlyHeld(t, before, "", 0)
			})
		})
	}
}

// C10. A Close of the inner listener that panics or ends its goroutine is
// an error of Close; a second Close returns net.ErrClosed. Another
// listener has no abandoned callbacks.
func TestAnInnerCloseThatFails(t *testing.T) {
	c := newTestCerts(t)
	for _, tc := range []struct {
		name string
		fail func()
	}{{"panic", func() { panic("close") }}, {"Goexit", runtime.Goexit}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHeldListener(nil)
				h.failClose = tc.fail
				nl, err := NewListener(h, c.server, c.roots, Options{})
				if err != nil {
					t.Fatal(err)
				}
				err = nl.Close()
				failed := errors.Is(err, errCloseExited)
				if ce, ok := errors.AsType[*callback.Error](err); tc.name == "panic" {
					failed = ok && ce.Callback == "net.Listener.Close"
				}
				if !failed || errors.Is(err, ieee20305.ErrTimeout) {
					t.Errorf("Close = %v", err)
				}
				if err := nl.Close(); !errors.Is(err, net.ErrClosed) {
					t.Errorf("a second Close = %v, want net.ErrClosed", err)
				}
				if n := AbandonedCallbacks(nl); n != 0 {
					t.Errorf("AbandonedCallbacks = %d, want 0", n)
				}
			})
		})
	}
	if n := AbandonedCallbacks(newHeldListener(nil)); n != 0 {
		t.Errorf("AbandonedCallbacks of another listener = %d", n)
	}
}

// A connection that the inner listener returns as Close begins is closed
// without a handshake: one accepted after Close, and one whose handshake
// starts after it.
func TestConnectionsAcceptedAsCloseBegins(t *testing.T) {
	c := newTestCerts(t)
	t.Run("after Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			open := make(chan struct{})
			h := newHeldListener(open)
			h.holdAccept = true
			conn := &heldConn{open: open}
			h.late = conn
			nl, err := NewListener(h, c.server, c.roots, Options{})
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if err := nl.Close(); !errors.Is(err, ieee20305.ErrTimeout) {
				t.Errorf("Close = %v", err)
			}
			close(open)
			synctest.Wait()
			if !conn.closed.Load() {
				t.Error("the connection accepted after Close is open")
			}
			if n := AbandonedCallbacks(nl); n != 0 {
				t.Errorf("AbandonedCallbacks = %d, want 0", n)
			}
		})
	})
	t.Run("handshake after Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newHeldListener(nil)
			addr := make(chan struct{})
			conn := &heldConn{addr: addr}
			h.conns <- conn
			nl, err := NewListener(h, c.server, c.roots, Options{})
			if err != nil {
				t.Fatal(err)
			}
			<-addr // the accept loop reserves a place for conn
			closed := make(chan error, 1)
			go func() { closed <- nl.Close() }()
			synctest.Wait()
			addr <- struct{}{}
			if err := <-closed; err != nil {
				t.Errorf("Close = %v", err)
			}
			if !conn.closed.Load() {
				t.Error("the connection whose handshake started after Close is open")
			}
		})
	})
}
