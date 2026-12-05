// SPDX-License-Identifier: MIT

package tlsccm

import (
	"errors"
	"maps"
	"net"
	"strings"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
)

// otherAddr is a net.Addr that is not a *net.TCPAddr.
type otherAddr string

func (otherAddr) Network() string  { return "other" }
func (a otherAddr) String() string { return string(a) }

// IPv4 addresses are sources of their own; IPv6 addresses share the source
// of their /64; an IPv4 address mapped into IPv6 is the IPv4 address.
func TestSourceOf(t *testing.T) {
	for _, tc := range []struct {
		addr net.Addr
		want string // "" when the address has no source
	}{
		{&net.TCPAddr{IP: net.ParseIP("192.0.2.1"), Port: 1}, "192.0.2.1/32"},
		{&net.TCPAddr{IP: net.ParseIP("::ffff:192.0.2.1"), Port: 1}, "192.0.2.1/32"},
		{&net.TCPAddr{IP: net.ParseIP("2001:db8::1"), Port: 1}, "2001:db8::/64"},
		{&net.TCPAddr{IP: net.ParseIP("2001:db8::ffff:ffff:ffff:ffff"), Port: 1}, "2001:db8::/64"},
		{&net.TCPAddr{IP: net.ParseIP("2001:db8:0:1::1"), Port: 1}, "2001:db8:0:1::/64"},
		{&net.TCPAddr{IP: net.ParseIP("fe80::1"), Port: 1, Zone: "en0"}, "fe80::/64"},
		{otherAddr("[2001:db8::7%eth0]:4443"), "2001:db8::/64"},
		{otherAddr("198.51.100.7:4443"), "198.51.100.7/32"},
		{otherAddr("pipe"), ""},
		{&net.TCPAddr{}, ""},
		{nil, ""},
	} {
		p, ok := sourceOf(tc.addr)
		got := ""
		if ok {
			got = p.String()
		}
		if got != tc.want {
			t.Errorf("sourceOf(%v) = %q, want %q", tc.addr, got, tc.want)
		}
	}
}

// C5: the connections of one source past its share are closed at once and
// counted, apart from the bound of the listener; IPv4 addresses are
// sources of their own, the addresses of one IPv6 /64 share one. Devices
// of other sources are accepted while the shares are taken.
func TestListenerShareOfASource(t *testing.T) {
	c := newTestCerts(t)
	log := &lineLog{}
	released := make(chan struct{}, 64)
	testHookReleased = func() { released <- struct{}{} }
	// Reset once the listener is closed: Cleanup runs its functions last
	// first.
	t.Cleanup(func() { testHookReleased = nil })
	l, sl, addr, accepted := listenSources(t, c, Options{Logger: log, HandshakeTimeout: time.Minute, MaxPendingPerSource: 4})

	// IPv4: 192.0.2.1 takes its 4, and is refused the fifth; 192.0.2.2,
	// ::ffff:192.0.2.1 counts as 192.0.2.1.
	for range 3 {
		dialSilentFrom(t, sl, addr, "192.0.2.1")
	}
	dialSilentFrom(t, sl, addr, "::ffff:192.0.2.1")
	if !closedByServer(t, dialSilentFrom(t, sl, addr, "192.0.2.1")) {
		t.Fatal("the fifth connection of 192.0.2.1 was not closed")
	}
	if err := dialDeviceFrom(t, c, sl, addr, "192.0.2.2"); err != nil {
		t.Fatalf("the device of 192.0.2.2: %v", err)
	}
	_ = receive(t, accepted, "accepted device").Close()

	// IPv6: three addresses of 2001:db8::/64 share its 4; a fourth address
	// of it is refused; a device of 2001:db8:0:1::/64 is accepted.
	for _, ip := range []string{"2001:db8::1", "2001:db8::2", "2001:db8::2", "2001:db8::ffff:1"} {
		dialSilentFrom(t, sl, addr, ip)
	}
	if !closedByServer(t, dialSilentFrom(t, sl, addr, "2001:db8::3")) {
		t.Fatal("a connection of 2001:db8::3 was not closed with the share of its /64 taken")
	}
	if err := dialDeviceFrom(t, c, sl, addr, "2001:db8:0:1::1"); err != nil {
		t.Fatalf("the device of another /64: %v", err)
	}
	_ = receive(t, accepted, "accepted device").Close()

	if n := refusedSourceOf(l); n != 2 {
		t.Errorf("refused %d at the share", n)
	}
	if n := refusedOf(l); n != 0 {
		t.Errorf("refused %d at the bound", n)
	}
	// The two connections refused and the two devices have released their
	// places; a device's goroutine releases its place once Accept has it.
	// The silent connections hold theirs.
	for range 4 {
		receive(t, released, "released place")
	}
	if got, want := sourcesOf(l), map[string]int{"192.0.2.1/32": 4, "2001:db8::/64": 4}; !maps.Equal(got, want) {
		t.Errorf("places of the sources %v, want %v", got, want)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	var refusals []string
	for _, e := range log.got() {
		if strings.HasPrefix(e, "refused") {
			refusals = append(refusals, e)
		}
	}
	if len(refusals) != 2 || !strings.Contains(refusals[0], "4 connections from 192.0.2.1/32 are in their handshake") ||
		!strings.Contains(refusals[1], "4 connections from 2001:db8::/64 are in their handshake") {
		t.Errorf("logged %q", refusals)
	}
	if n := len(sourcesOf(l)); n != 0 {
		t.Errorf("%d sources hold places after Close", n)
	}
}

// C5: at the bound of the listener a connection is refused as before, and
// gives back the place of its source's share it took.
func TestListenerBoundBeforeShare(t *testing.T) {
	savedMax := maxPending
	maxPending = 2 // a share of 64 counts as 2: the bound comes first
	defer func() { maxPending = savedMax }()
	c := newTestCerts(t)
	l, sl, addr, _ := listenSources(t, c, Options{HandshakeTimeout: time.Minute})
	dialSilentFrom(t, sl, addr, "192.0.2.1")
	dialSilentFrom(t, sl, addr, "192.0.2.2")
	if !closedByServer(t, dialSilentFrom(t, sl, addr, "192.0.2.3")) {
		t.Fatal("the connection over the bound was not closed")
	}
	if n, m := refusedOf(l), refusedSourceOf(l); n != 1 || m != 0 {
		t.Errorf("refused %d at the bound, %d at the share", n, m)
	}
	if got, want := sourcesOf(l), map[string]int{"192.0.2.1/32": 1, "192.0.2.2/32": 1}; !maps.Equal(got, want) {
		t.Errorf("places of the sources %v, want %v", got, want)
	}
}

// C6: connections that say nothing hold the share of their source for
// HandshakeTimeout at most: then they are closed, their places given back,
// and a device of that source is accepted.
func TestListenerShareReleasedAtHandshakeTimeout(t *testing.T) {
	released := make(chan struct{}, 64)
	testHookReleased = func() { released <- struct{}{} }
	defer func() { testHookReleased = nil }()
	c := newTestCerts(t)
	l, sl, addr, accepted := listenSources(t, c, Options{HandshakeTimeout: 300 * time.Millisecond, MaxPendingPerSource: 4})
	var silent []net.Conn
	for range 4 {
		silent = append(silent, dialSilentFrom(t, sl, addr, "2001:db8::1"))
	}
	for range 4 {
		receive(t, released, "released place")
	}
	for _, conn := range silent {
		if !closedByServer(t, conn) {
			t.Fatal("a silent connection was not closed at the handshake timeout")
		}
	}
	if n := len(sourcesOf(l)); n != 0 {
		t.Errorf("%d sources hold places", n)
	}
	if err := dialDeviceFrom(t, c, sl, addr, "2001:db8::2"); err != nil {
		t.Fatalf("the device of the /64: %v", err)
	}
	_ = receive(t, accepted, "accepted device").Close()
	if n := refusedSourceOf(l); n != 0 {
		t.Errorf("refused %d at the share", n)
	}
	// Closed before testHookReleased is reset, which its goroutines read.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

// MaxPendingPerSource: 64 when zero, at most the bound of the listener,
// ErrConfiguration when negative.
func TestListenerShareOption(t *testing.T) {
	c := newTestCerts(t)
	listen := func(o Options) (net.Listener, error) {
		inner, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = inner.Close() })
		return NewListener(inner, c.server, c.roots, o)
	}
	if _, err := listen(Options{MaxPendingPerSource: -1}); !errors.Is(err, ieee20305.ErrConfiguration) {
		t.Errorf("a negative MaxPendingPerSource: %v", err)
	}
	for _, tc := range []struct{ set, want int }{{0, 64}, {200, 200}, {5000, maxPending}} {
		l, err := listen(Options{MaxPendingPerSource: tc.set})
		if err != nil {
			t.Fatal(err)
		}
		if got := l.(*listener).share; got != tc.want {
			t.Errorf("MaxPendingPerSource %d: a share of %d, want %d", tc.set, got, tc.want)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
