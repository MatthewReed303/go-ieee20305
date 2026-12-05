// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"net/netip"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-ieee20305/internal/dnsmsg"
)

// unreachable is a transport that cannot send to one address, as when a
// querier's source cannot be answered.
type unreachable struct {
	*node
	to netip.AddrPort
}

func (u *unreachable) WritePacket(data []byte, dst netip.AddrPort) error {
	if dst == u.to {
		return errors.New("no route")
	}
	return u.node.WritePacket(data, dst)
}

// heldWarnings is a Logger whose first record waits on open.
type heldWarnings struct {
	once    sync.Once
	entered chan struct{}
	open    chan struct{}
	warnings
}

func (h *heldWarnings) Warnf(f string, a ...any) {
	first := false
	h.once.Do(func() { first = true; close(h.entered) })
	if first {
		<-h.open
	}
	h.warnings.Warnf(f, a...)
}

// legacyQuery hands the advertisement on n a query for the service type
// from src, a port other than 5353: its answer goes to src.
func legacyQuery(t *testing.T, n *node, src netip.AddrPort) {
	t.Helper()
	data, err := (&dnsmsg.Message{Questions: []dnsmsg.Question{{Name: typeName, Type: dnsmsg.TypePTR, Class: dnsmsg.ClassINET}}}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	n.packets <- packet{data, src}
}

// C1, C8. A Logger that blocks while queriers that cannot be answered
// keep asking: the answers to the others are still written, the failures
// are counted (WriteErrors), and they are logged at the pace of the
// Logger, from a goroutine of its own that Close does not wait for. Before
// v0.15.0 the sender logged each failure itself, and a blocked Logger held
// every answer and announcement.
func TestC08BlockedLoggerHoldsNoAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBus()
		bad := netip.AddrPortFrom(netip.AddrFrom4([4]byte{198, 51, 100, 7}), 40000)
		u := &unreachable{node: b.join(), to: bad}
		querier := b.join()
		log := &heldWarnings{entered: make(chan struct{}), open: make(chan struct{})}
		defer func() {
			select {
			case <-log.open:
			default:
				close(log.open)
			}
		}()
		a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: u, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for len(querier.packets) > 0 {
			<-querier.packets // the first announcement
		}
		const failing = 20
		legacyQuery(t, u.node, bad)
		synctest.Wait()
		select {
		case <-log.entered:
		default:
			t.Fatal("the failed answer was not logged")
		}
		for range failing - 1 {
			legacyQuery(t, u.node, bad)
			synctest.Wait()
		}
		query(t, u.node) // a querier on 5353: answered to the group
		synctest.Wait()
		answered := false
		for len(querier.packets) > 0 {
			p := <-querier.packets
			if m, err := dnsmsg.Parse(p.data); err == nil && m.Response && len(m.Answers) > 0 {
				answered = true
			}
		}
		if !answered {
			t.Fatal("the answer to another querier was not written while the Logger is blocked")
		}
		if n := a.WriteErrors(); n != failing {
			t.Errorf("WriteErrors = %d, want %d", n, failing)
		}
		if n := a.DroppedLogRecords(); n != 0 {
			t.Errorf("DroppedLogRecords = %d: failures are logged at the pace of the Logger", n)
		}
		if err := a.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		if n := a.AbandonedCallbacks(); n != 1 {
			t.Errorf("AbandonedCallbacks = %d with the Logger held, want 1", n)
		}
		close(log.open)
		synctest.Wait()
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once the Logger returned", n)
		}
		if !log.has("packets not written so far") {
			t.Errorf("the failures were not logged with their count: %q", log.entries)
		}
	})
}

// goexitOnce is a Logger whose first record ends its goroutine.
type goexitOnce struct {
	once sync.Once
	warnings
}

func (g *goexitOnce) Warnf(f string, a ...any) {
	exit := false
	g.once.Do(func() { exit = true })
	if exit {
		runtime.Goexit()
	}
	g.warnings.Warnf(f, a...)
}

// C10. A Logger that ends its goroutine loses that record; the
// advertisement reports it from the goroutine that takes over, and logs on.
func TestLoggerGoexitIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBus()
		bad := netip.AddrPortFrom(netip.AddrFrom4([4]byte{198, 51, 100, 7}), 40000)
		u := &unreachable{node: b.join(), to: bad}
		log := &goexitOnce{}
		a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: u, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		legacyQuery(t, u.node, bad)
		synctest.Wait()
		if !log.has("runtime.Goexit") {
			t.Errorf("the Goexit of the Logger was not reported: %q", log.entries)
		}
		legacyQuery(t, u.node, bad)
		synctest.Wait()
		if !log.has("packets not written so far") {
			t.Errorf("the next failure was not logged: %q", log.entries)
		}
		if err := a.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		synctest.Wait()
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d", n)
		}
	})
}
