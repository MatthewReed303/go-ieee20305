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
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/dnsmsg"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
)

// stuckTransport is a transport on the bus whose ReadPacket, Close or n-th
// WritePacket hold until open is closed, whatever Close does; or whose
// Close panics or ends its goroutine.
type stuckTransport struct {
	*node
	open      chan struct{}
	holdRead  bool
	holdClose bool
	holdWrite int // the WritePacket to hold, counted from 1; 0: none
	failClose func()

	mu     sync.Mutex
	writes int
}

func (s *stuckTransport) ReadPacket() ([]byte, netip.AddrPort, error) {
	if s.holdRead {
		<-s.open
		return nil, netip.AddrPort{}, errors.New("closed")
	}
	return s.node.ReadPacket()
}

func (s *stuckTransport) WritePacket(data []byte, dst netip.AddrPort) error {
	s.mu.Lock()
	s.writes++
	n := s.writes
	s.mu.Unlock()
	if n == s.holdWrite {
		<-s.open
	}
	return s.node.WritePacket(data, dst)
}

func (s *stuckTransport) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

func (s *stuckTransport) Close() error {
	if s.failClose != nil {
		s.failClose()
	}
	if s.holdClose {
		<-s.open
	}
	return s.node.Close()
}

// C11. A transport whose ReadPacket, or whose Close, does not return: Close
// returns one second after the goodbyes with ErrTimeout, and leaves only
// the goroutines in the transport, counted until they return.
func TestCloseWithAHeldTransport(t *testing.T) {
	for _, c := range []struct {
		name      string
		holdClose bool
		held      int
	}{{"ReadPacket", false, 1}, {"Close", true, 2}} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				before := leakcheck.Take()
				s := &stuckTransport{node: newBus().join(), open: make(chan struct{}), holdRead: true, holdClose: c.holdClose}
				a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: s})
				if err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				start := time.Now()
				err = a.Close()
				if d := time.Since(start); d != goodbyeWait {
					t.Errorf("Close took %v, want %v", d, goodbyeWait)
				}
				if !errors.Is(err, ieee20305.ErrTimeout) {
					t.Errorf("Close = %v, want ErrTimeout", err)
				}
				synctest.Wait()
				if n := a.AbandonedCallbacks(); n != c.held {
					t.Errorf("AbandonedCallbacks = %d, want %d", n, c.held)
				}
				onlyHeld(t, before, "(*stuckTransport).", c.held)
				close(s.open)
				synctest.Wait()
				if n := a.AbandonedCallbacks(); n != 0 {
					t.Errorf("AbandonedCallbacks = %d once the transport returned, want 0", n)
				}
				onlyHeld(t, before, "", 0)
			})
		})
	}
}

// C10. A Close of the transport that panics or ends its goroutine is an
// error of Close.
func TestATransportCloseThatFails(t *testing.T) {
	for _, c := range []struct {
		name string
		fail func()
	}{{"panic", func() { panic("close") }}, {"Goexit", runtime.Goexit}} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &stuckTransport{node: newBus().join(), open: make(chan struct{}), failClose: c.fail}
				a, err := Advertise(context.Background(), meter("m", 1), AdvertiseOptions{Transport: s})
				if err != nil {
					t.Fatal(err)
				}
				// The reader is not unblocked: Close waits for it for a
				// second, and the test closes the bus node after.
				err = a.Close()
				failed := errors.Is(err, errCloseExited)
				if ce, ok := errors.AsType[*callback.Error](err); c.name == "panic" {
					failed = ok && ce.Callback == "PacketTransport.Close"
				}
				if !failed || !errors.Is(err, ieee20305.ErrTimeout) {
					t.Errorf("Close = %v", err)
				}
				_ = s.node.Close()
				synctest.Wait()
				if n := a.AbandonedCallbacks(); n != 0 {
					t.Errorf("AbandonedCallbacks = %d, want 0", n)
				}
			})
		})
	}
}

// C1, C11. Browsing whose transport holds its ReadPacket or a WritePacket:
// the channel is closed once the context is done, the goroutine in the
// transport is counted until it returns, and the query queued meanwhile
// is not written.
func TestBrowseWithAHeldTransport(t *testing.T) {
	for _, c := range []struct {
		name string
		s    func(n *node, open chan struct{}) *stuckTransport
	}{
		{"ReadPacket", func(n *node, open chan struct{}) *stuckTransport {
			return &stuckTransport{node: n, open: open, holdRead: true}
		}},
		{"WritePacket", func(n *node, open chan struct{}) *stuckTransport {
			return &stuckTransport{node: n, open: open, holdWrite: 2}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			noAbandonedBrowsing(t)
			synctest.Test(t, func(t *testing.T) {
				before := leakcheck.Take()
				open := make(chan struct{})
				s := c.s(newBus().join(), open)
				ctx, cancel := context.WithCancel(context.Background())
				ch, err := Browse(ctx, BrowseOptions{Transport: s})
				if err != nil {
					t.Fatal(err)
				}
				// The second query is held (WritePacket), and the third
				// queued.
				time.Sleep(3*firstRequery + time.Millisecond)
				synctest.Wait()
				cancel()
				for range ch {
				}
				synctest.Wait()
				if n := BrowseAbandonedCallbacks(); n != 1 {
					t.Errorf("BrowseAbandonedCallbacks = %d, want 1", n)
				}
				onlyHeld(t, before, "(*stuckTransport).", 1)
				writes := s.count()
				close(open)
				synctest.Wait()
				if n := BrowseAbandonedCallbacks(); n != 0 {
					t.Errorf("BrowseAbandonedCallbacks = %d once the transport returned, want 0", n)
				}
				if n := s.count(); n != writes {
					t.Errorf("%d writes once the channel was closed", n-writes)
				}
				onlyHeld(t, before, "", 0)
			})
		})
	}
}

// A query that finds every message waiting for the transport is dropped,
// with an error the browser logs.
func TestBrowseQueueFull(t *testing.T) {
	b := testBrowser()
	for range browseQueue {
		b.writes <- nil
	}
	if err := b.queue([]dnsmsg.Question{{Name: typeName, Type: dnsmsg.TypePTR, Class: dnsmsg.ClassINET}}); err == nil {
		t.Error("a query with the queue full was not dropped")
	}
}

// C1. Requeries that find the queue full while the transport holds a write
// are dropped and logged; browsing goes on.
func TestBrowseRequeriesWhileTheTransportHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		open := make(chan struct{})
		s := &stuckTransport{node: newBus().join(), open: open, holdWrite: 2}
		w := &warnings{}
		ctx, cancel := context.WithCancel(context.Background())
		ch, err := Browse(ctx, BrowseOptions{Transport: s, Logger: w})
		if err != nil {
			t.Fatal(err)
		}
		// The first requery is held, the next browseQueue queued, and the
		// one after dropped: requeries come at most an hour apart.
		time.Sleep(time.Duration(browseQueue+2) * maxRequery)
		synctest.Wait()
		if !w.has("sending a query") {
			t.Error("a requery that found the queue full was not logged")
		}
		cancel()
		for range ch {
		}
		close(open)
		synctest.Wait()
	})
}
