// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/dnsmsg"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
)

// The transport's WritePacket is code of the application (policy 1.8,
// CONC-R02): no lock is held while it runs, a write that blocks holds
// neither the reading of queries nor Close beyond its bound (C1, C4,
// C11), and one that fails is contained (C10). testing/synctest bubbles
// over the in-memory bus.

// gatedWrites is a transport whose writes after the first (the first
// announcement, written by Advertise) call do with their number, from 2.
type gatedWrites struct {
	*node
	mu     sync.Mutex
	writes int
	do     func(n int)
}

func (g *gatedWrites) WritePacket(data []byte, dst netip.AddrPort) error {
	g.mu.Lock()
	g.writes++
	n, do := g.writes, g.do
	g.mu.Unlock()
	if n > 1 && do != nil {
		do(n)
	}
	return g.node.WritePacket(data, dst)
}

func (g *gatedWrites) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.writes
}

// query hands the advertisement on n a query for the service type, from
// a querier on port 5353: its answer goes to the group.
func query(t *testing.T, n *node) {
	t.Helper()
	data, err := (&dnsmsg.Message{Questions: []dnsmsg.Question{{Name: typeName, Type: dnsmsg.TypePTR, Class: dnsmsg.ClassINET}}}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	n.packets <- packet{data, netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, 200}), Port)}
}

// warnings is a Logger that keeps its Warn and Error entries.
type warnings struct {
	mu      sync.Mutex
	entries []string
}

func (w *warnings) Debugf(string, ...any) {}
func (w *warnings) Infof(string, ...any)  {}
func (w *warnings) Warnf(f string, a ...any) {
	w.add(f, a)
}

func (w *warnings) Errorf(f string, a ...any) {
	w.add(f, a)
}

func (w *warnings) add(f string, a []any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.entries = append(w.entries, fmt.Sprintf(f, a...))
}

func (w *warnings) has(s string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.entries {
		if strings.Contains(e, s) {
			return true
		}
	}
	return false
}

// C1. While the transport holds the write of an answer, the advertisement
// goes on reading queries: answerQueue answers wait, and those after them
// are dropped and counted.
func TestAHeldWriteHoldsNoQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		open := make(chan struct{})
		g := &gatedWrites{node: newBus().join(), do: func(int) { <-open }}
		a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: g})
		if err != nil {
			t.Fatal(err)
		}
		query(t, g.node) // its answer is held
		synctest.Wait()
		const extra = 5
		for range answerQueue + extra {
			query(t, g.node)
		}
		synctest.Wait()
		if n := len(g.packets); n != 0 {
			t.Errorf("%d queries not read while a write is held, want 0: reading waits for the transport", n)
		}
		if n := a.DroppedAnswers(); n != extra {
			t.Errorf("DroppedAnswers = %d, want %d", n, extra)
		}
		close(open)
		synctest.Wait()
		if n := g.count(); n != 2+answerQueue {
			t.Errorf("%d writes, want the announcement, the held answer and %d queued", n, answerQueue)
		}
		if err := a.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d, want 0", n)
		}
	})
}

// C11. Close with a write held by the transport returns once it has waited
// goodbyeWait for the goodbyes, with an error that matches ErrTimeout,
// and closes the transport; the writer is counted until its write
// returns, and writes nothing more.
func TestCloseWithAHeldWriteIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		before := leakcheck.Take()
		open := make(chan struct{})
		g := &gatedWrites{node: newBus().join(), do: func(int) { <-open }}
		a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: g})
		if err != nil {
			t.Fatal(err)
		}
		query(t, g.node)
		query(t, g.node)
		synctest.Wait()
		start := time.Now()
		err = a.Close()
		if d := time.Since(start); d != goodbyeWait {
			t.Errorf("Close took %v, want %v", d, goodbyeWait)
		}
		if !errors.Is(err, ieee20305.ErrTimeout) {
			t.Errorf("Close = %v, want ErrTimeout", err)
		}
		if n := a.AbandonedCallbacks(); n != 1 {
			t.Errorf("AbandonedCallbacks = %d with the write held, want 1", n)
		}
		// Only the goroutine in the held WritePacket is left: no goroutine
		// of the advertisement waits for it.
		synctest.Wait()
		onlyHeld(t, before, "(*gatedWrites).WritePacket", 1)
		writes := g.count()
		close(open)
		synctest.Wait()
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once the write returned, want 0", n)
		}
		onlyHeld(t, before, "", 0)
		if n := g.count(); n != writes {
			t.Errorf("%d writes after Close returned, want none", n-writes)
		}
		if again := a.Close(); again != err {
			t.Errorf("Close again = %v, want %v", again, err)
		}
	})
}

// C4. A WritePacket that calls Close: Close returns once it has waited
// goodbyeWait (the goodbyes would follow the write that calls it).
func TestCloseFromWritePacket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var a *Advertisement
		closed := make(chan error, 1)
		g := &gatedWrites{node: newBus().join()}
		g.do = func(n int) {
			if n == 2 {
				closed <- a.Close()
			}
		}
		var err error
		a, err = Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: g})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		query(t, g.node)
		// A Close that did not return would leave every goroutine of the
		// bubble blocked: synctest fails the test.
		if err := <-closed; !errors.Is(err, ieee20305.ErrTimeout) {
			t.Errorf("Close from WritePacket = %v, want ErrTimeout", err)
		}
		if d := time.Since(start); d != goodbyeWait {
			t.Errorf("Close from WritePacket took %v, want %v", d, goodbyeWait)
		}
		synctest.Wait()
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once WritePacket returned, want 0", n)
		}
	})
}

// C10. A WritePacket that panics fails its packet, which is logged; one
// that ends its goroutine is logged, and the advertisement goes on on a
// new goroutine; on the goodbyes, Close returns the failure.
func TestAFailingWritePacket(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func()
		log  string
	}{
		{"panic", func() { panic("write failed") }, "answering"},
		{"Goexit", runtime.Goexit, "did not return normally"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var failing atomic.Bool
				failing.Store(true)
				log := &warnings{}
				g := &gatedWrites{node: newBus().join(), do: func(int) {
					if failing.CompareAndSwap(true, false) {
						tc.fail()
					}
				}}
				a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: g, Logger: log})
				if err != nil {
					t.Fatal(err)
				}
				query(t, g.node)
				synctest.Wait()
				if !log.has(tc.log) {
					t.Errorf("the failure was not logged (%q)", tc.log)
				}
				query(t, g.node)
				synctest.Wait()
				if n := g.count(); n != 3 {
					t.Errorf("%d writes, want the announcement and both answers", n)
				}
				failing.Store(true) // the goodbyes
				err = a.Close()
				if tc.name == "panic" && (err == nil || !strings.Contains(err.Error(), "write failed")) {
					t.Errorf("Close = %v, want the panic of the goodbyes' write", err)
				}
				if tc.name == "Goexit" && !errors.Is(err, errWriteExited) {
					t.Errorf("Close = %v, want errWriteExited", err)
				}
				synctest.Wait()
				if n := a.AbandonedCallbacks(); n != 0 {
					t.Errorf("AbandonedCallbacks = %d, want 0", n)
				}
			})
		})
	}
}

// The edges of the queues: an answer that cannot be encoded is logged and
// dropped; an answer after Close is not queued; an announcement that finds
// the goodbyes pending wakes the sender once; AbandonedCallbacks is 0
// before Close; an announcement the transport fails is logged.
func TestSenderEdges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		open := make(chan struct{})
		var hold atomic.Bool
		log := &warnings{}
		g := &gatedWrites{node: newBus().join(), do: func(n int) {
			if hold.Load() {
				<-open
			}
			if n == 2 {
				panic("announcement failed")
			}
		}}
		a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: g, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d before Close, want 0", n)
		}
		time.Sleep(announceInterval) // the second announcement, which fails
		synctest.Wait()
		if !log.has("announcing") {
			t.Error("the failed announcement was not logged")
		}
		a.queueAnswer(&dnsmsg.Message{Answers: []dnsmsg.Resource{rec(strings.Repeat("x", 64)+".local", 1, false, &dnsmsg.PTR{Target: "y.local"})}}, netip.AddrPort{})
		synctest.Wait() // the Logger runs on a goroutine of its own
		if !log.has("answering") {
			t.Error("an answer that cannot be encoded was not logged")
		}
		hold.Store(true)
		query(t, g.node) // its write is held
		synctest.Wait()
		a.queueAnnouncement() // wakes the sender
		closed := make(chan error, 1)
		go func() { closed <- a.Close() }()
		synctest.Wait() // Close waits for the goodbyes; the wake-up is pending
		writes := g.count()
		query(t, g.node) // read after Close set closed: not answered
		synctest.Wait()
		if !errors.Is(<-closed, ieee20305.ErrTimeout) {
			t.Error("Close with a write held did not time out")
		}
		close(open)
		synctest.Wait()
		if n := g.count(); n != writes {
			t.Errorf("%d writes after Close, want none", n-writes)
		}
		if n := a.DroppedAnswers(); n != 0 {
			t.Errorf("DroppedAnswers = %d, want 0", n)
		}
	})
}

// onlyHeld fails t unless the goroutines started since before are n, each
// in the held code (its stack has frame): no goroutine of the library waits
// for an abandoned callback.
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
