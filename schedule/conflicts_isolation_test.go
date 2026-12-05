// SPDX-License-Identifier: MIT

package schedule

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// C1, C2. Options.Conflicts is code of the application: the Scheduler
// calls it with no lock of its own held. One that blocks holds up only the
// Upsert that called it; one that calls the Scheduler does not deadlock.
// Before v0.17.0 evaluate called it with s.mu held.
func TestConflictsRunsWithNoLockHeld(t *testing.T) {
	start := time.Now().Add(time.Hour)
	ev := func(mrid string) Event {
		return Event{MRID: mrid, Start: start, Duration: time.Hour}
	}
	t.Run("Blocks", func(t *testing.T) {
		entered, open := make(chan struct{}), make(chan struct{})
		var once, first sync.Once
		release := func() { once.Do(func() { close(open) }) }
		defer release()
		s := New(Options{Conflicts: func(a, b Event) bool {
			first.Do(func() { close(entered) })
			<-open
			return true
		}})
		s.Upsert(ev("A"))
		upserted := make(chan struct{})
		go func() {
			defer close(upserted)
			s.Upsert(ev("B")) // compared with A: Conflicts holds
		}()
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("Conflicts was not called")
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = s.Stats()
			_ = s.Events()
			s.Cancel("A", false)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			release()
			<-done
			s.Close()
			t.Fatal("Stats, Events and Cancel have not returned after 10s while Options.Conflicts blocks in another call")
		}
		release()
		<-upserted
		s.Close()
	})
	t.Run("Reenters", func(t *testing.T) {
		var s *Scheduler
		s = New(Options{Conflicts: func(a, b Event) bool {
			_ = s.Events()
			return true
		}})
		s.Upsert(ev("A"))
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.Upsert(ev("B"))
		}()
		select {
		case <-done:
			s.Close()
		case <-time.After(10 * time.Second):
			t.Fatal("Upsert has not returned after 10s: Options.Conflicts that calls Events waits for the lock its caller holds")
		}
	})
}

// Conflicts is asked once for each pair of overlapping events, at the
// change that makes the pair: resolving them again (on the timer, a query,
// a removal) asks nothing.
func TestConflictsAskedOncePerPair(t *testing.T) {
	c := newFakeClock(t0)
	var calls atomic.Int64
	s := New(Options{Clock: c, Conflicts: func(a, b Event) bool { calls.Add(1); return false }})
	defer s.Close()
	s.UpsertAll([]Event{ev("A", 1, 0, 60, 600), ev("B", 2, 0, 120, 600), ev("C", 3, 0, 3600, 60)})
	if n := calls.Load(); n != 1 {
		t.Fatalf("Conflicts called %d times for 3 events of which 2 overlap, want 1", n)
	}
	c.Advance(10 * time.Minute)
	_ = s.Events()
	s.Remove("C")
	s.Cancel("B", false)
	if n := calls.Load(); n != 1 {
		t.Fatalf("Conflicts called %d times after the timer, a query, a removal and a cancellation, want 1", n)
	}
	// A change of A asks again for its pairs with the live events: B is
	// cancelled.
	s.Upsert(ev("A", 1, 1, 60, 600))
	if n := calls.Load(); n != 1 {
		t.Fatalf("Conflicts called %d times after A changed, with no live event overlapping it, want 1", n)
	}
	s.Upsert(ev("D", 4, 0, 300, 600))
	if n := calls.Load(); n != 2 {
		t.Fatalf("Conflicts called %d times after D, which overlaps A, want 2", n)
	}
}

// An event that another Upsert adds while Conflicts runs for this one is
// asked about before this one is resolved: the answers are those of the
// events as they are when the Upsert applies.
func TestConflictsAskedAgainAfterAConcurrentChange(t *testing.T) {
	c := newFakeClock(t0)
	var s *Scheduler
	var added atomic.Bool
	asked := map[[2]string]int{}
	var mu sync.Mutex
	s = New(Options{Clock: c, Conflicts: func(a, b Event) bool {
		mu.Lock()
		asked[[2]string{a.MRID, b.MRID}]++
		mu.Unlock()
		// While B is compared with A, another call adds H, of higher
		// precedence than B, over it.
		if added.CompareAndSwap(false, true) {
			s.Upsert(ev("H", 0, 0, 60, 600))
		}
		return true
	}})
	s.Upsert(ev("A", 1, 0, 60, 600))
	returns(t, "an Upsert whose Conflicts upserts another event", func() { s.Upsert(ev("B", 2, 0, 60, 600)) })
	mu.Lock()
	got := asked
	mu.Unlock()
	for _, p := range [][2]string{{"A", "B"}, {"H", "A"}, {"H", "B"}} {
		if got[p] != 1 {
			t.Errorf("Conflicts(%s, %s) asked %d times, want 1 (%v)", p[0], p[1], got[p], got)
		}
	}
	c.Advance(2 * time.Minute)
	for mrid, want := range map[string]Status{"H": Active, "A": Superseded, "B": Superseded} {
		if e, _ := s.Get(mrid); e.Status != want {
			t.Errorf("%s is %v, want %v", mrid, e.Status, want)
		}
	}
	if n := s.asked.Load(); n != 3 {
		t.Errorf("%d calls of Conflicts, want 3", n)
	}
	s.Close()
}

// An Upsert closed while Conflicts runs applies nothing.
func TestConflictsThenClosed(t *testing.T) {
	var s *Scheduler
	s = New(Options{Conflicts: func(a, b Event) bool {
		s.Close()
		return true
	}})
	start := time.Now().Add(time.Hour)
	s.Upsert(Event{MRID: "A", Start: start, Duration: time.Hour})
	returns(t, "an UpsertAll whose Conflicts closes the Scheduler", func() {
		if n := s.UpsertAll([]Event{{MRID: "B", Start: start, Duration: time.Hour}}); n != 0 {
			t.Errorf("refused %d", n)
		}
	})
	if _, ok := s.Get("B"); ok {
		t.Error("an Upsert closed while Conflicts ran applied its event")
	}
}

// A Conflicts that panics ends the Upsert that called it, which applies
// nothing; the Scheduler holds no lock and goes on.
func TestConflictsThatPanicsEndsOnlyItsUpsert(t *testing.T) {
	var fail atomic.Bool
	s := New(Options{Conflicts: func(a, b Event) bool {
		if fail.Load() {
			panic("conflicts")
		}
		return true
	}})
	defer s.Close()
	start := time.Now().Add(time.Hour)
	s.Upsert(Event{MRID: "A", Start: start, Duration: time.Hour})
	fail.Store(true)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the panic of Conflicts did not reach its Upsert")
			}
		}()
		s.Upsert(Event{MRID: "B", Start: start, Duration: time.Hour})
	}()
	if _, ok := s.Get("B"); ok {
		t.Error("an Upsert whose Conflicts panicked applied its event")
	}
	fail.Store(false)
	returns(t, "an Upsert after a Conflicts that panicked", func() {
		s.Upsert(Event{MRID: "C", Start: start, Duration: time.Hour})
	})
	if _, ok := s.Get("C"); !ok {
		t.Error("the Scheduler took no event after a Conflicts that panicked")
	}
}

// returns runs f, and fails the test when it has not returned after 10s
// (the goroutine is left: the test binary ends).
func returns(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s has not returned after 10s", what)
	}
}
