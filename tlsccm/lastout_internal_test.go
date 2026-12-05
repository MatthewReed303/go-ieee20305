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
	"github.com/otfabric/go-ieee20305/tlsccm/internal/gotls"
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
	return &heldListener{conns: make(chan net.Conn, 4), open: open, closed: make(chan struct{})}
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

// startedSince returns the goroutines started since before that still
// exist, but those of the runtime that run cleanups and finalizers: the
// runtime starts them when it needs them, and they show in a dump while
// they run one.
func startedSince(before leakcheck.Snapshot) []leakcheck.Goroutine {
	var left []leakcheck.Goroutine
	for _, g := range before.Leaked(0) {
		if !strings.Contains(g.Stack, "\nruntime.runCleanups(") && !strings.Contains(g.Stack, "\nruntime.runFinalizers(") {
			left = append(left, g)
		}
	}
	return left
}

// A goroutine of the runtime that runs a cleanup is not one a test
// started.
func TestStartedSinceLeavesOutCleanups(t *testing.T) {
	before := leakcheck.Take()
	running, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	func() { // obj is unreachable once this returns
		obj := new([64]byte)
		runtime.AddCleanup(obj, func(running chan struct{}) {
			close(running)
			<-release
		}, running)
	}()
	deadline := time.Now().Add(stepWait)
	for {
		runtime.GC()
		select {
		case <-running:
		case <-time.After(10 * time.Millisecond):
			if time.Now().Before(deadline) {
				continue
			}
			t.Fatal("the cleanup did not run")
		}
		break
	}
	if left := startedSince(before); len(left) != 0 {
		t.Errorf("%s", leakcheck.Report(left))
	}
}

// onlyHeld checks that the goroutines started since before are n, each
// with frame in its stack.
func onlyHeld(t *testing.T, before leakcheck.Snapshot, frame string, n int) {
	t.Helper()
	left := startedSince(before)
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
			<-addr // the goroutine of conn takes its address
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

// A connection whose goroutine starts once Close has begun is closed
// without its RemoteAddr or a handshake; one that Accept receives as Close
// begins is closed, and Accept returns net.ErrClosed.
func TestConnectionsAsCloseBegins(t *testing.T) {
	c := newTestCerts(t)
	t.Run("goroutine after Close", func(t *testing.T) {
		defer func() { testHookStarted = nil }()
		synctest.Test(t, func(t *testing.T) {
			start := make(chan struct{})
			testHookStarted = func() { <-start }
			h := newHeldListener(nil)
			conn := newFakeConn(2, nil)
			conn.seen = make(chan struct{}, 1)
			h.conns <- conn
			nl, err := NewListener(h, c.server, c.roots, Options{})
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			closed := make(chan error, 1)
			go func() { closed <- nl.Close() }()
			synctest.Wait()
			close(start)
			if err := <-closed; err != nil {
				t.Errorf("Close = %v", err)
			}
			if !conn.isClosed() {
				t.Error("the connection is open")
			}
			select {
			case <-conn.seen:
				t.Error("its RemoteAddr was called")
			default:
			}
		})
	})
	t.Run("Accept as Close begins", func(t *testing.T) {
		defer func() { testHookAccepted = nil }()
		synctest.Test(t, func(t *testing.T) {
			c := newTestCerts(t) // valid from the time of the bubble
			nl, _, dial := pipeListener(t, c, Options{})
			testHookAccepted = func() { _ = nl.Close() }
			got := accepting(nl)
			server, client := dial(nil)
			_, done := clientHandshake(c, client)
			if err := <-done; err != nil {
				t.Fatalf("the client's handshake: %v", err)
			}
			if conn := <-got; conn != nil {
				t.Errorf("Accept returned %v as Close began", conn)
			}
			if !server.closed.Load() {
				t.Error("the connection is open")
			}
			_ = client.Close()
		})
	})
}

// pipeConn is the server end of a net.Pipe: it tells whether it was
// closed, and calls onRead, when set, at each Read.
type pipeConn struct {
	net.Conn
	closed atomic.Bool
	onRead func()
}

func (p *pipeConn) Read(b []byte) (int, error) {
	if p.onRead != nil {
		p.onRead()
	}
	return p.Conn.Read(b)
}

func (p *pipeConn) Close() error {
	p.closed.Store(true)
	return p.Conn.Close()
}

// state returns the goroutines a listener of NewListener counts, the
// connections in their handshake and the places taken.
func state(nl net.Listener) (running, handshaking, places int) {
	l := nl.(*listener)
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running, len(l.handshaking), len(l.pending)
}

// pipeListener returns a listener of NewListener on h, with a Logger, and
// a function that gives it the server end of a new pipe and returns the
// client end.
func pipeListener(t *testing.T, c testCerts, o Options) (net.Listener, *lineLog, func(onRead func()) (*pipeConn, net.Conn)) {
	t.Helper()
	h := newHeldListener(nil)
	log := &lineLog{}
	o.Logger = log
	nl, err := NewListener(h, c.server, c.roots, o)
	if err != nil {
		t.Fatal(err)
	}
	return nl, log, func(onRead func()) (*pipeConn, net.Conn) {
		server, client := net.Pipe()
		p := &pipeConn{Conn: server, onRead: onRead}
		h.conns <- p
		return p, client
	}
}

// clientHandshake runs the handshake of the device of c on conn, on a
// goroutine of its own, and returns its connection and its result.
func clientHandshake(c testCerts, conn net.Conn) (*gotls.Conn, <-chan error) {
	cc := gotls.Client(conn, clientConfig(c.device, c.roots, Options{}))
	done := make(chan error, 1)
	go func() { done <- cc.Handshake() }()
	return cc, done
}

// accepting calls Accept on a goroutine of its own.
func accepting(nl net.Listener) <-chan net.Conn {
	ch := make(chan net.Conn, 1)
	go func() {
		c, err := nl.Accept()
		if err != nil {
			c = nil
		}
		ch <- c
	}()
	return ch
}

// A handshake that completes as its timer fires, in both orders. Timer
// first (the handshake returns, then its timer fires before it is
// stopped): the connection failed; it is closed, its place and its timer
// are released, and Accept never returns it. Handshake first (the timer
// is stopped before it fires): the connection is accepted, and no timer
// closes it later.
func TestAHandshakeAndItsTimer(t *testing.T) {
	// The certificates are made in the bubbles, valid from their time.
	t.Run("timer first", func(t *testing.T) {
		defer func() { testHookHandshaken = nil }()
		synctest.Test(t, func(t *testing.T) {
			c := newTestCerts(t)
			testHookHandshaken = func() { time.Sleep(2 * time.Second) }
			nl, log, dial := pipeListener(t, c, Options{HandshakeTimeout: time.Second})
			got := accepting(nl)
			server, client := dial(nil)
			_, done := clientHandshake(c, client)
			if err := <-done; err != nil {
				t.Fatalf("the client's handshake: %v", err)
			}
			time.Sleep(3 * time.Second) // past the timer, and the hook
			synctest.Wait()
			select {
			case conn := <-got:
				t.Fatalf("Accept returned %v", conn)
			default:
			}
			if !server.closed.Load() {
				t.Error("the connection whose timer fired is open")
			}
			if lines := log.got(); len(lines) != 1 || !strings.Contains(lines[0], "no handshake within 1s") {
				t.Errorf("logged %q", lines)
			}
			if r, h, p := state(nl); r != 1 || h != 0 || p != 0 {
				t.Errorf("running %d, handshaking %d, places %d; want 1 (the accept loop), 0, 0", r, h, p)
			}
			_ = client.Close()
			_ = nl.Close()
			if conn := <-got; conn != nil {
				t.Errorf("Accept returned %v after Close", conn)
			}
		})
	})
	t.Run("handshake first", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newTestCerts(t)
			nl, log, dial := pipeListener(t, c, Options{HandshakeTimeout: time.Second})
			got := accepting(nl)
			server, client := dial(nil)
			cc, done := clientHandshake(c, client)
			if err := <-done; err != nil {
				t.Fatalf("the client's handshake: %v", err)
			}
			conn := <-got
			if conn == nil {
				t.Fatal("Accept returned no connection")
			}
			time.Sleep(10 * time.Second)
			synctest.Wait()
			if server.closed.Load() {
				t.Error("the timer closed an accepted connection")
			}
			if r, h, p := state(nl); r != 1 || h != 0 || p != 0 {
				t.Errorf("running %d, handshaking %d, places %d; want 1, 0, 0", r, h, p)
			}
			read := make(chan string, 1)
			go func() {
				b := make([]byte, 5)
				n, _ := cc.Read(b)
				read <- string(b[:n])
			}()
			if _, err := conn.Write([]byte("hello")); err != nil {
				t.Errorf("Write: %v", err)
			}
			if s := <-read; s != "hello" {
				t.Errorf("the client read %q", s)
			}
			if lines := log.got(); len(lines) != 0 {
				t.Errorf("logged %q", lines)
			}
			_ = conn.Close()
			_ = cc.Close()
			_ = nl.Close()
		})
	})
}

// C5, C6. Peers that send nothing hold their places and their timers
// within the bound of the listener: one more is closed at once. At the
// timeout their timers close them, and release their places and
// themselves.
func TestStalledPeersAndTheirTimers(t *testing.T) {
	saved := maxPending
	maxPending = 2
	defer func() { maxPending = saved }()
	synctest.Test(t, func(t *testing.T) {
		c := newTestCerts(t)
		nl, log, dial := pipeListener(t, c, Options{HandshakeTimeout: time.Second})
		var servers []*pipeConn
		var clients []net.Conn
		for range 3 {
			s, cl := dial(nil)
			servers, clients = append(servers, s), append(clients, cl)
			synctest.Wait()
		}
		if !servers[2].closed.Load() || refusedOf(nl) != 1 {
			t.Errorf("the connection over the bound: closed %v, refused %d", servers[2].closed.Load(), refusedOf(nl))
		}
		// The accept loop, two handshakes and their timers.
		if r, h, p := state(nl); r != 5 || h != 2 || p != 2 {
			t.Errorf("running %d, handshaking %d, places %d; want 5, 2, 2", r, h, p)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		for i, s := range servers[:2] {
			if !s.closed.Load() {
				t.Errorf("stalled connection %d is open after the timeout", i)
			}
		}
		if r, h, p := state(nl); r != 1 || h != 0 || p != 0 {
			t.Errorf("running %d, handshaking %d, places %d; want 1, 0, 0", r, h, p)
		}
		if n := len(log.got()); n != 3 {
			t.Errorf("logged %d entries, want 3 (a refusal and two timeouts)", n)
		}
		for _, cl := range clients {
			_ = cl.Close()
		}
		_ = nl.Close()
	})
}

// C10. A connection whose Read panics or ends the goroutine in its
// handshake: the handshake fails, the connection is closed, and its place
// and its timer are released. Both are counted and logged.
func TestAConnectionThatFailsInItsHandshake(t *testing.T) {
	c := newTestCerts(t)
	for _, tc := range []struct {
		name string
		fail func()
		log  string
	}{{"panic", func() { panic("read") }, "TLS handshake error from pipe: net.Conn did not return normally: read"},
		{"Goexit", runtime.Goexit, "a connection failed: net.Conn ended its goroutine (runtime.Goexit)"}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				nl, log, dial := pipeListener(t, c, Options{HandshakeTimeout: time.Second})
				server, client := dial(tc.fail)
				synctest.Wait()
				if !server.closed.Load() {
					t.Error("the connection is open")
				}
				if r, h, p := state(nl); r != 1 || h != 0 || p != 0 {
					t.Errorf("running %d, handshaking %d, places %d; want 1, 0, 0", r, h, p)
				}
				if lines := log.got(); len(lines) != 1 || !strings.Contains(lines[0], tc.log) {
					t.Errorf("logged %q", lines)
				}
				if n := failedOf(nl); n != 1 {
					t.Errorf("counted %d failed calls, want 1", n)
				}
				_ = client.Close()
				_ = nl.Close()
			})
		})
	}
}

// A connection handshaken and waiting for Accept at Close is closed, and
// its place released.
func TestAHandshakenConnectionAtClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestCerts(t)
		nl, _, dial := pipeListener(t, c, Options{})
		server, client := dial(nil)
		cc, done := clientHandshake(c, client)
		if err := <-done; err != nil {
			t.Fatalf("the client's handshake: %v", err)
		}
		go func() { _, _ = io.Copy(io.Discard, cc) }() // the close_notify of the server
		synctest.Wait()
		if err := nl.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		if !server.closed.Load() {
			t.Error("the connection waiting for Accept is open")
		}
		if r, h, p := state(nl); r != 0 || h != 0 || p != 0 {
			t.Errorf("running %d, handshaking %d, places %d; want 0, 0, 0", r, h, p)
		}
		_ = client.Close()
	})
}
