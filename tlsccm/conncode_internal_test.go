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
)

// fakeConn is a connection of the application from addr. Its Read ends
// once it is closed, or once open is closed. onAddr, when set, runs in each
// RemoteAddr, and onClose in each Close, after the connection is marked
// closed; holdClose holds each Close until open is closed. seen tells of a
// call of RemoteAddr, when set.
type fakeConn struct {
	net.Conn // nil: the methods it would serve are not called
	addr     net.Addr
	open     chan struct{}
	onAddr   func()
	onClose  func()
	seen     chan struct{}

	holdClose bool
	once      sync.Once
	closed    chan struct{}
	closes    atomic.Int32 // calls of Close that have begun
}

func newFakeConn(ip byte, open chan struct{}) *fakeConn {
	return &fakeConn{addr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, ip), Port: 50000}, open: open, closed: make(chan struct{})}
}

func (c *fakeConn) Read([]byte) (int, error) {
	select {
	case <-c.closed:
	case <-c.open:
	}
	return 0, io.EOF
}

func (c *fakeConn) Write(b []byte) (int, error) { return len(b), nil }

func (c *fakeConn) Close() error {
	c.closes.Add(1)
	c.once.Do(func() { close(c.closed) })
	if c.onClose != nil {
		c.onClose()
	}
	if c.holdClose {
		<-c.open
	}
	return nil
}

func (c *fakeConn) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *fakeConn) RemoteAddr() net.Addr {
	if c.seen != nil {
		select {
		case c.seen <- struct{}{}:
		default:
		}
	}
	if c.onAddr != nil {
		c.onAddr()
	}
	return c.addr
}

func (c *fakeConn) SetDeadline(time.Time) error      { return nil }
func (c *fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeConn) SetWriteDeadline(time.Time) error { return nil }

// headerTimeout is how long a waitConn waits for its header.
const headerTimeout = 2 * time.Second

// waitConn is a connection whose RemoteAddr reads a header line first,
// "FROM <ip>\n", for headerTimeout at most, as the connections of some
// inner listeners do; without a header its address is that of the
// connection under it.
type waitConn struct {
	net.Conn
	once   sync.Once
	remote net.Addr
}

func (c *waitConn) header() {
	c.once.Do(func() {
		c.remote = c.Conn.RemoteAddr()
		_ = c.SetReadDeadline(time.Now().Add(headerTimeout))
		defer func() { _ = c.SetReadDeadline(time.Time{}) }()
		var line []byte
		b := make([]byte, 1)
		for {
			if _, err := c.Conn.Read(b); err != nil {
				return
			}
			if b[0] == '\n' {
				break
			}
			line = append(line, b[0])
		}
		if f := strings.Fields(string(line)); len(f) == 2 && f[0] == "FROM" {
			c.remote = &net.TCPAddr{IP: net.ParseIP(f[1]), Port: 40000}
		}
	})
}

func (c *waitConn) RemoteAddr() net.Addr       { c.header(); return c.remote }
func (c *waitConn) Read(p []byte) (int, error) { c.header(); return c.Conn.Read(p) }

// listenOn returns a listener of NewListener on an inner listener whose
// connections the test gives it, with a Logger.
func listenOn(t *testing.T, c testCerts, o Options) (net.Listener, *heldListener, *lineLog) {
	t.Helper()
	h := newHeldListener(nil)
	h.conns = make(chan net.Conn, 64)
	log := &lineLog{}
	o.Logger = log
	nl, err := NewListener(h, c.server, c.roots, o)
	if err != nil {
		t.Fatal(err)
	}
	return nl, h, log
}

// acceptDevice gives the inner listener h the server end of a pipe whose
// client end runs the handshake of the device, and checks, once every
// goroutine of the bubble waits, that the handshake succeeded and that
// Accept of nl returned the connection.
func acceptDevice(t *testing.T, c testCerts, h *heldListener, nl net.Listener) {
	t.Helper()
	got := accepting(nl)
	server, client := net.Pipe()
	h.conns <- server
	cc, done := clientHandshake(c, client)
	synctest.Wait()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("the device's handshake: %v", err)
		}
	default:
		t.Error("the device's handshake did not complete")
	}
	select {
	case conn := <-got:
		if conn == nil {
			t.Error("the device was not accepted")
		} else {
			_ = conn.Close()
		}
	default:
		t.Error("the device was not accepted")
	}
	_ = cc.Close()
}

// logged reports whether an entry of log contains s.
func logged(log *lineLog, s string) bool {
	for _, l := range log.got() {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

// C1. A connection whose Close holds, refused at the share of its source,
// holds no connection from another source: that one has its RemoteAddr
// called, on its own goroutine.
func TestAHeldCloseHoldsNoOtherConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTestCerts(t)
		open := make(chan struct{})
		nl, h, _ := listenOn(t, c, Options{MaxPendingPerSource: 1, HandshakeTimeout: time.Hour})
		h.conns <- newFakeConn(2, open)
		held := newFakeConn(2, open)
		held.holdClose = true
		h.conns <- held
		other := newFakeConn(3, open)
		other.seen = make(chan struct{}, 1)
		h.conns <- other
		synctest.Wait()
		select {
		case <-other.seen:
		default:
			t.Errorf("a connection from another source was not taken (refused %d by source)", refusedSourceOf(nl))
		}
		if n := refusedSourceOf(nl); n != 1 {
			t.Errorf("refused %d at the share, want 1", n)
		}
		close(open)
		_ = nl.Close()
	})
}

// C10. A RemoteAddr or a Close of a connection that panics or ends its
// goroutine (runtime.Goexit): that connection is closed, the failure is
// counted and logged, and the listener goes on: the connections after it
// are refused or accepted as before.
func TestConnectionMethodsThatFail(t *testing.T) {
	fails := []struct {
		name string
		fail func()
		log  string
	}{
		{"panic", func() { panic("failed") }, "did not return normally: failed"},
		{"Goexit", runtime.Goexit, "ended its goroutine (runtime.Goexit)"},
	}
	for _, f := range fails {
		t.Run("RemoteAddr "+f.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestCerts(t)
				open := make(chan struct{})
				defer close(open)
				nl, h, log := listenOn(t, c, Options{})
				bad := newFakeConn(2, open)
				bad.onAddr = f.fail
				h.conns <- bad
				acceptDevice(t, c, h, nl)
				synctest.Wait()
				if !bad.isClosed() {
					t.Error("the connection whose RemoteAddr failed is open")
				}
				if n := failedOf(nl); n != 1 {
					t.Errorf("counted %d failed calls, want 1", n)
				}
				if !logged(log, "net.Conn.RemoteAddr "+f.log) {
					t.Errorf("logged %q", log.got())
				}
				if r, hs, p := state(nl); r != 1 || hs != 0 || p != 0 {
					t.Errorf("running %d, handshaking %d, places %d; want 1, 0, 0", r, hs, p)
				}
				if err := nl.Close(); err != nil {
					t.Errorf("Close = %v", err)
				}
			})
		})
		// Over the bound of the listener (one place, held): the Close, and
		// the RemoteAddr after it; over the share of a source (one place
		// each): the Close.
		for _, tc := range []struct{ method, at string }{{"Close", "bound"}, {"RemoteAddr", "bound"}, {"Close", "share"}} {
			method, at := tc.method, tc.at
			t.Run(method+" "+f.name+" at the "+at, func(t *testing.T) {
				saved := maxPending
				defer func() { maxPending = saved }()
				synctest.Test(t, func(t *testing.T) {
					c := newTestCerts(t)
					o := Options{HandshakeTimeout: time.Second}
					if at == "bound" {
						maxPending = 1
					} else {
						o.MaxPendingPerSource = 1
					}
					open := make(chan struct{})
					defer close(open)
					nl, h, log := listenOn(t, c, o)
					holder := newFakeConn(2, open)
					bad := newFakeConn(2, open)
					if method == "Close" {
						bad.onClose = f.fail
					} else {
						bad.onAddr = f.fail
					}
					next := newFakeConn(2, open)
					// One after the other: each takes its source's share, or is
					// refused it, before the next is accepted.
					for _, conn := range []*fakeConn{holder, bad, next} {
						h.conns <- conn
						synctest.Wait()
					}
					if !bad.isClosed() || !next.isClosed() || holder.isClosed() {
						t.Errorf("closed: the holder %v, the failing one %v, the next %v; want false, true, true",
							holder.isClosed(), bad.isClosed(), next.isClosed())
					}
					refused := refusedOf(nl)
					if at == "share" {
						refused = refusedSourceOf(nl)
					}
					if refused != 2 {
						t.Errorf("refused %d at the %s, want 2", refused, at)
					}
					if n := failedOf(nl); n != 1 {
						t.Errorf("counted %d failed calls, want 1", n)
					}
					if !logged(log, "net.Conn."+method+" "+f.log) {
						t.Errorf("logged %q", log.got())
					}
					// The holder's place is released at its timeout; a device
					// is accepted then.
					time.Sleep(time.Second)
					synctest.Wait()
					acceptDevice(t, c, h, nl)
					if err := nl.Close(); err != nil {
						t.Errorf("Close = %v", err)
					}
				})
			})
		}
	}
	// Close of the listener closes each connection in its handshake, also
	// those after one whose Close ends its goroutine.
	t.Run("Close Goexit at Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newTestCerts(t)
			open := make(chan struct{})
			defer close(open)
			nl, h, _ := listenOn(t, c, Options{})
			var conns []*fakeConn
			for i := range 3 {
				conn := newFakeConn(byte(2+i), open)
				conn.onClose = runtime.Goexit
				conns = append(conns, conn)
				h.conns <- conn
			}
			synctest.Wait()
			if err := nl.Close(); err != nil {
				t.Errorf("Close = %v", err)
			}
			synctest.Wait()
			for i, conn := range conns {
				if !conn.isClosed() {
					t.Errorf("connection %d is open after Close", i)
				}
			}
			if n := failedOf(nl); n < 3 {
				t.Errorf("counted %d failed calls, want at least 3", n)
			}
			if n := AbandonedCallbacks(nl); n != 0 {
				t.Errorf("AbandonedCallbacks = %d, want 0", n)
			}
		})
	})
}

// C5, C6. Connections that wait for their RemoteAddr hold places of the
// bound, each on its own goroutine, and for the handshake timeout at most:
// the connections over the bound are closed at once meanwhile. At the
// timeout the waiting connections are closed and their places released,
// and a device is accepted.
func TestConnectionsWaitingForTheirAddress(t *testing.T) {
	saved := maxPending
	maxPending = 8
	defer func() { maxPending = saved }()
	synctest.Test(t, func(t *testing.T) {
		c := newTestCerts(t)
		nl, h, _ := listenOn(t, c, Options{HandshakeTimeout: time.Second})
		var clients []net.Conn
		var over []*pipeConn
		for i := range maxPending + 20 {
			server, client := net.Pipe()
			p := &pipeConn{Conn: server}
			clients = append(clients, client)
			if i >= maxPending {
				over = append(over, p)
			}
			h.conns <- &waitConn{Conn: p}
		}
		synctest.Wait()
		closed := 0
		for _, p := range over {
			if p.closed.Load() {
				closed++
			}
		}
		if n := refusedOf(nl); closed != len(over) || n != uint64(len(over)) {
			t.Errorf("refused %d of the %d connections over the bound at once (%d closed)", n, len(over), closed)
		}
		if g := goroutinesWith("(*waitConn).RemoteAddr"); len(g) != maxPending {
			t.Errorf("%d goroutines wait in RemoteAddr, want %d", len(g), maxPending)
		}
		if r, hs, p := state(nl); r != 1+2*maxPending || hs != maxPending || p != maxPending {
			t.Errorf("running %d, handshaking %d, places %d; want %d, %d, %d", r, hs, p, 1+2*maxPending, maxPending, maxPending)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if r, hs, p := state(nl); r != 1 || hs != 0 || p != 0 {
			t.Errorf("at the timeout: running %d, handshaking %d, places %d; want 1, 0, 0", r, hs, p)
		}
		acceptDevice(t, c, h, nl)
		for _, cl := range clients {
			_ = cl.Close()
		}
		if err := nl.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
	})
}

// C1, C5, C11. Connections over the bound whose Close holds: at most
// maxRefusing of them are in their Close at once. The next one waits for
// one of them, and is refused when one returns, or for a place, which it
// takes when one is released; or for Close, which closes it. Close returns
// at its bound and counts the goroutines left in a Close.
func TestRefusedConnectionsWithAHeldClose(t *testing.T) {
	savedPending, savedRefusing := maxPending, maxRefusing
	maxPending, maxRefusing = 1, 2
	defer func() { maxPending, maxRefusing = savedPending, savedRefusing }()
	synctest.Test(t, func(t *testing.T) {
		c := newTestCerts(t)
		open, first := make(chan struct{}), make(chan struct{})
		nl, h, _ := listenOn(t, c, Options{HandshakeTimeout: time.Second})
		server, client := net.Pipe()
		holder := &pipeConn{Conn: server}
		h.conns <- holder
		var held []*fakeConn
		for i := range 5 {
			gate := open
			if i == 0 {
				gate = first
			}
			conn := newFakeConn(byte(2+i), gate)
			conn.holdClose = true
			conn.seen = make(chan struct{}, 1)
			held = append(held, conn)
		}
		closes := func() (n []int32) {
			for _, conn := range held {
				n = append(n, conn.closes.Load())
			}
			return n
		}
		want := func(step string, calls []int32, refused uint64) {
			t.Helper()
			got := closes()
			for i := range held {
				if got[i] != calls[i] {
					t.Errorf("%s: calls of Close %v, want %v", step, got, calls)
					break
				}
			}
			if n := refusedOf(nl); n != refused {
				t.Errorf("%s: refused %d, want %d", step, n, refused)
			}
		}
		for _, conn := range held[:3] {
			h.conns <- conn
		}
		synctest.Wait()
		want("two refused, one waiting", []int32{1, 1, 0, 0, 0}, 2)
		// The Close of the first returns: the waiting one is refused.
		close(first)
		synctest.Wait()
		want("a Close returned", []int32{1, 1, 1, 0, 0}, 3)
		// The holder's place is released at its timeout: the next one, which
		// waits, takes it.
		h.conns <- held[3]
		synctest.Wait()
		want("one more waiting", []int32{1, 1, 1, 0, 0}, 3)
		time.Sleep(time.Second)
		synctest.Wait()
		if !holder.closed.Load() {
			t.Error("the holder is open after its timeout")
		}
		select {
		case <-held[3].seen:
		default:
			t.Error("the connection waiting for a goroutine of refuse did not take the place released")
		}
		// The last one waits, and Close closes it.
		h.conns <- held[4]
		synctest.Wait()
		want("the last one waiting", []int32{1, 1, 1, 0, 0}, 3)
		start := time.Now()
		err := nl.Close()
		if d := time.Since(start); d != closeWait || !errors.Is(err, ieee20305.ErrTimeout) {
			t.Errorf("Close = %v after %v, want ErrTimeout after %v", err, d, closeWait)
		}
		synctest.Wait()
		// The second and third refused, the fourth's Close by Close and by
		// its handshake, and the last one's.
		want("Close", []int32{1, 1, 1, 2, 1}, 3)
		if n := AbandonedCallbacks(nl); n != 5 {
			t.Errorf("AbandonedCallbacks = %d, want 5", n)
		}
		close(open)
		synctest.Wait()
		if n := AbandonedCallbacks(nl); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once the Closes returned, want 0", n)
		}
		_ = client.Close()
	})
}

// A listener over connections that are not of gotls (newListener) hands
// them to Accept without a handshake, and refuses those over the bound.
func TestAListenerOfOtherConnections(t *testing.T) {
	savedPending := maxPending
	maxPending = 1
	defer func() { maxPending = savedPending }()
	synctest.Test(t, func(t *testing.T) {
		h := newHeldListener(nil)
		nl := newListener(h, nil, time.Second, 64)
		first, second := newFakeConn(2, nil), newFakeConn(3, nil)
		h.conns <- first
		synctest.Wait()
		h.conns <- second
		synctest.Wait()
		if !second.isClosed() || refusedOf(nl) != 1 {
			t.Errorf("the connection over the bound: closed %v, refused %d", second.isClosed(), refusedOf(nl))
		}
		if conn, err := nl.Accept(); conn != first || err != nil {
			t.Errorf("Accept = %v, %v", conn, err)
		}
		if err := nl.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
	})
}
