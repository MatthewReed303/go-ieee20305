// SPDX-License-Identifier: MIT

package server

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// C11. Close while EventMetrics is held with transitions queued behind
// it: Close waits for them for its drain (closeDrainWait) at most, then
// discards them and counts them (Stats.DroppedEventTransitions). Before
// v0.17.0 Close discarded them at once and counted none.
func TestCloseCountsTheEventTransitionsItDiscards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHeldCode(anyGoroutine)
		m := &countingEventMetrics{h: h}
		s, err := New(Config{Metrics: m})
		if err != nil {
			t.Fatal(err)
		}
		h.armed.Store(true)
		activeEvent(t, s, 1)
		synctest.Wait()
		const queued = 10
		for i := range queued {
			activeEvent(t, s, 2+i)
		}
		synctest.Wait()
		before := s.Stats().DroppedEventTransitions
		start := time.Now()
		_ = s.Close()
		if d := time.Since(start); d > closeDrainWait {
			t.Errorf("Close took %v, more than its drain", d)
		}
		close(h.open)
		synctest.Wait()
		told := int(m.calls.Load())
		discarded := 1 + queued - told
		if got := s.Stats().DroppedEventTransitions - before; int(got) != discarded || discarded != queued {
			t.Errorf("Close discarded %d transitions queued for EventMetrics and counted %d (DroppedEventTransitions)", discarded, got)
		}
	})
}

// slowEventMetrics takes a second for each transition.
type slowEventMetrics struct {
	NopMetrics
	calls atomic.Int32
}

func (m *slowEventMetrics) OnEventTransition(string, schedule.Status, schedule.Status) {
	time.Sleep(closeDrainWait / 20)
	m.calls.Add(1)
}

// Close lets the status writes and EventMetrics that finish within its
// drain do so: every event is written and told, and nothing is
// discarded.
func TestCloseDrainsStatusWritesAndEventMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &slowEventMetrics{}
		s, err := New(Config{Metrics: m})
		if err != nil {
			t.Fatal(err)
		}
		const events = 10
		var hrefs []string
		for i := range events {
			hrefs = append(hrefs, activeEvent(t, s, 1+i))
		}
		_ = s.Close()
		synctest.Wait()
		if n := m.calls.Load(); n != events {
			t.Errorf("EventMetrics told of %d of %d transitions", n, events)
		}
		if st := s.Stats(); st.DroppedEventTransitions != 0 || st.DiscardedStatusWrites != 0 {
			t.Errorf("stats %+v after a drain that finished", st)
		}
		for _, href := range hrefs {
			if !active(t, s, href) {
				t.Errorf("%s is not Active after Close", href)
			}
		}
	})
}

// C11. Close while every slot of the status writes is held by a Store that
// ignores the context: the transitions still to be written when its drain
// ends are discarded and counted (Stats.DiscardedStatusWrites), and so are
// those that time out after it.
func TestCloseCountsTheStatusWritesItDiscards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &ctxIgnoringStore{Store: NewMemStore(nil), open: make(chan struct{})}
		s, err := New(Config{Store: st})
		if err != nil {
			t.Fatal(err)
		}
		const events = statusWriters + 5
		for i := range events {
			activeEvent(t, s, 1+i)
		}
		synctest.Wait()
		_ = s.Close()
		if n := s.Stats().DiscardedStatusWrites; n != 5 {
			t.Errorf("DiscardedStatusWrites = %d after Close with 5 writes waiting for a slot, want 5", n)
		}
		time.Sleep(statusWriteWait)
		synctest.Wait()
		close(st.open)
		synctest.Wait()
		if n := s.Stats().DiscardedStatusWrites; n != events {
			t.Errorf("DiscardedStatusWrites = %d once the held writes timed out and returned, want %d", n, events)
		}
	})
}

// C11. Close while a notification is held at its receiver: its drain
// waits for it, then Close cuts it short and counts it
// (Stats.DiscardedNotifications).
func TestCloseCountsTheNotificationsItCutsShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newShareHarness(t, ieee20305.NoRetry(), testLFDI)
		h.subscribe(t, testLFDI, 1, "held.example")
		h.change(t, testLFDI)
		synctest.Wait()
		if n := len(h.ls.held); n != 1 {
			t.Fatalf("%d deliveries in progress, want 1", n)
		}
		_ = h.s.Close()
		if n := h.s.Stats().DiscardedNotifications; n != 1 {
			t.Errorf("DiscardedNotifications = %d, want 1", n)
		}
		_ = h.s.Close()
		if n := h.s.Stats().DiscardedNotifications; n != 1 {
			t.Errorf("DiscardedNotifications = %d after a second Close, want 1", n)
		}
	})
}

// A transition drain takes after close has counted what was pending is
// discarded and counted too (Stats.DiscardedStatusWrites): close and the
// scheduler's last delivery may cross.
func TestATransitionTakenAfterCloseIsCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New(Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close(); synctest.Wait() }()
		// As close does, under pmu, while drain holds a transition.
		s.events.pmu.Lock()
		s.events.closed = true
		s.events.pmu.Unlock()
		activeEvent(t, s, 1)
		synctest.Wait()
		s.events.pmu.Lock()
		pending := len(s.events.pending)
		s.events.pmu.Unlock()
		if n := s.Stats().DiscardedStatusWrites; n == 0 || pending != 0 {
			t.Errorf("a transition taken after close: %d pending, %d counted (DiscardedStatusWrites)", pending, n)
		}
	})
}
