// SPDX-License-Identifier: MIT

package tlsccm

import (
	"context"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-ieee20305/tlsccm/internal/gotls"
)

// sourceListener gives each connection it accepts on loopback the remote
// address its client registered for its port (from), so that a test has
// peers of several addresses, IPv4 and IPv6, on one loopback address.
// Accept waits for the registration, for stepWait at most. decided holds
// the ports of the connections the listener of NewListener has decided on
// (testHookAddr).
type sourceListener struct {
	net.Listener
	mu      sync.Mutex
	from    map[int]netip.Addr
	decided map[int]bool
	changed chan struct{}
}

func (l *sourceListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	port := c.RemoteAddr().(*net.TCPAddr).Port
	deadline := time.After(stepWait)
	for {
		l.mu.Lock()
		ip, ok := l.from[port]
		changed := l.changed
		l.mu.Unlock()
		if ok {
			return sourceConn{c, net.TCPAddrFromAddrPort(netip.AddrPortFrom(ip, uint16(port)))}, nil
		}
		select {
		case <-changed:
		case <-deadline:
			return c, nil // the test fails: the peer's address is wrong
		}
	}
}

// register gives the connection of the client at local the address ip.
func (l *sourceListener) register(local net.Addr, ip netip.Addr) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.from[local.(*net.TCPAddr).Port] = ip
	close(l.changed)
	l.changed = make(chan struct{})
}

// decide records that the listener of NewListener decided on the
// connection of the address a: it took the share of its source, or
// refused it (testHookAddr).
func (l *sourceListener) decide(a net.Addr) {
	ta, ok := a.(*net.TCPAddr)
	if !ok {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.decided[ta.Port] = true
	close(l.changed)
	l.changed = make(chan struct{})
}

// waitDecided waits, stepWait at most, until the listener of NewListener
// has decided on the connection of the client at local: the connections
// of a test take the shares of their sources in the order they are opened.
func (l *sourceListener) waitDecided(t *testing.T, local net.Addr) {
	t.Helper()
	port := local.(*net.TCPAddr).Port
	deadline := time.After(stepWait)
	for {
		l.mu.Lock()
		done := l.decided[port]
		changed := l.changed
		l.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("the listener did not decide on the connection of port %d within %v", port, stepWait)
		}
	}
}

// sourceConn is a connection with another remote address.
type sourceConn struct {
	net.Conn
	remote net.Addr
}

func (c sourceConn) RemoteAddr() net.Addr { return c.remote }

// listenSources returns a listener of NewListener whose peers have the
// addresses they register, its address, and the connections it accepts.
func listenSources(t *testing.T, c testCerts, o Options) (net.Listener, *sourceListener, string, <-chan net.Conn) {
	t.Helper()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sl := &sourceListener{Listener: inner, from: map[int]netip.Addr{}, decided: map[int]bool{}, changed: make(chan struct{})}
	testHookAddr = sl.decide
	// Reset once the listener is closed: Cleanup runs its functions last
	// first.
	t.Cleanup(func() { testHookAddr = nil })
	l, err := NewListener(sl, c.server, c.roots, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	accepted := make(chan net.Conn, 16)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	return l, sl, inner.Addr().String(), accepted
}

// dialSilentFrom opens a TCP connection to addr from ip that says nothing,
// and waits until the listener has decided on it.
func dialSilentFrom(t *testing.T, sl *sourceListener, addr, ip string) net.Conn {
	t.Helper()
	conn := dialTCP(t, addr)
	sl.register(conn.LocalAddr(), netip.MustParseAddr(ip))
	sl.waitDecided(t, conn.LocalAddr())
	return conn
}

// dialDeviceFrom runs a CCM_8 handshake of the device with addr from ip.
func dialDeviceFrom(t *testing.T, c testCerts, sl *sourceListener, addr, ip string) error {
	t.Helper()
	conn := dialTCP(t, addr)
	sl.register(conn.LocalAddr(), netip.MustParseAddr(ip))
	ctx, cancel := context.WithTimeout(context.Background(), stepWait)
	defer cancel()
	return gotls.Client(conn, clientConfig(c.device, c.roots, Options{})).HandshakeContext(ctx)
}

// C5: one address that opens as many connections as the listener holds
// (1024), and says nothing on them, takes only its share of the places: a
// device of another address completes its handshake and is accepted.
func TestListenerOneAddressLeavesPlacesForOthers(t *testing.T) {
	c := newTestCerts(t)
	_, sl, addr, accepted := listenSources(t, c, Options{HandshakeTimeout: time.Minute})
	for range maxPending {
		dialSilentFrom(t, sl, addr, "192.0.2.1")
	}
	// The listener accepts in order: it has taken the silent connections
	// when it takes the device's.
	if err := dialDeviceFrom(t, c, sl, addr, "192.0.2.2"); err != nil {
		t.Fatalf("the device of another address: %v", err)
	}
	_ = receive(t, accepted, "accepted device").Close()
}

// C5: one source holds at most its share of the places, 64 of the 1024:
// an IPv4 address (with its form mapped into IPv6), or the addresses of
// one IPv6 /64 together. One more connection of it is closed at once.
func TestListenerOneSourceCappedAtItsShare(t *testing.T) {
	share := maxPending / 16
	c := newTestCerts(t)
	_, sl, addr, _ := listenSources(t, c, Options{HandshakeTimeout: time.Minute})
	for i := range share {
		ip := "192.0.2.1"
		if i%2 == 1 {
			ip = "::ffff:192.0.2.1"
		}
		dialSilentFrom(t, sl, addr, ip)
	}
	if !closedByServer(t, dialSilentFrom(t, sl, addr, "192.0.2.1")) {
		t.Fatalf("connection %d of 192.0.2.1 was not closed", share+1)
	}
	hosts := []string{"2001:db8::1", "2001:db8::2", "2001:db8::ffff:ffff:ffff:ffff"}
	for i := range share {
		dialSilentFrom(t, sl, addr, hosts[i%len(hosts)])
	}
	if !closedByServer(t, dialSilentFrom(t, sl, addr, "2001:db8::3")) {
		t.Fatalf("connection %d of 2001:db8::/64 was not closed", share+1)
	}
}

// C5: it takes 16 sources to hold every place. 16 sources (IPv4 addresses
// and IPv6 /64s) that each open one connection more than their share hold
// the 1024 places; a device of a 17th source finds none.
func TestListenerSixteenSourcesFillThePlaces(t *testing.T) {
	share := maxPending / 16
	c := newTestCerts(t)
	_, sl, addr, _ := listenSources(t, c, Options{HandshakeTimeout: time.Minute})
	for i := range 16 {
		ip := netip.AddrFrom4([4]byte{192, 0, 2, byte(i + 1)})
		if i%2 == 1 {
			ip = netip.AddrFrom16([16]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, byte(i), 0, 0, 0, 0, 0, 0, 0, byte(i)})
		}
		for range share {
			dialSilentFrom(t, sl, addr, ip.String())
		}
		if !closedByServer(t, dialSilentFrom(t, sl, addr, ip.String())) {
			t.Fatalf("connection %d of source %d (%s) was not closed", share+1, i+1, ip)
		}
	}
	if err := dialDeviceFrom(t, c, sl, addr, "198.51.100.1"); err == nil {
		t.Fatal("a device of a 17th source completed its handshake with every place held")
	}
}
