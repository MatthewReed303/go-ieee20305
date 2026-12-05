// SPDX-License-Identifier: MIT

package schedule

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// C11. Close accounts for the transitions it discards: those queued for a
// subscriber that has not read them, and the one taken for it and not
// delivered. Before v0.17.0 Close dropped them and counted none.
func TestCloseCountsTheTransitionsItDiscards(t *testing.T) {
	c := newFakeClock(t0)
	s := New(Options{Clock: c, Conflicts: func(a, b Event) bool { return false }})
	ch, _ := s.Subscribe()
	s.UpsertAll([]Event{ev("A", 1, 0, 60, 600), ev("B", 1, 1, 60, 600), ev("C", 1, 2, 60, 600)})
	<-ch // one read; the others wait
	before := s.Stats().Dropped
	s.Close()
	got := 1
	for range ch {
		got++
	}
	if d := s.Stats().Dropped - before; d != uint64(3-got) || got != 1 {
		t.Fatalf("Close discarded %d of 3 Received transitions and counted %d (Stats.Dropped)", 3-got, d)
	}
}

// Drain stops the scheduling and lets the subscribers take what is queued
// for them; Close then counts nothing.
func TestDrainHandsOverWhatIsQueued(t *testing.T) {
	c := newFakeClock(t0)
	s := New(Options{Clock: c, Conflicts: func(a, b Event) bool { return false }})
	ch, _ := s.Subscribe()
	s.UpsertAll([]Event{ev("A", 1, 0, 60, 600), ev("B", 1, 1, 60, 600)})
	got := make(chan int)
	go func() {
		n := 0
		for range ch {
			n++
		}
		got <- n
	}()
	if err := s.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Stopped: no transition is added.
	s.Upsert(ev("C", 1, 2, 60, 600))
	c.Advance(time.Hour)
	if err := s.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if n := <-got; n != 2 {
		t.Fatalf("%d transitions delivered, want the 2 Received", n)
	}
	if d := s.Stats().Dropped; d != 0 {
		t.Fatalf("Close after Drain counted %d dropped", d)
	}
}

// Drain waits for a subscriber that does not read only until its context
// ends, or until Close ends the subscription; Close then counts what it
// had not taken.
func TestDrainEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newFakeClock(t0)
		s := New(Options{Clock: c})
		_, stop := s.Subscribe()
		unread, _ := s.Subscribe()
		s.Upsert(ev("A", 1, 0, 60, 600))
		stop()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Drain = %v, want the end of its context", err)
		}
		drained := make(chan error, 1)
		go func() { drained <- s.Drain(context.Background()) }()
		synctest.Wait()
		s.Close()
		if err := <-drained; err != nil {
			t.Fatalf("Drain = %v once Close ended the subscription", err)
		}
		for range unread {
		}
		if d := s.Stats().Dropped; d != 1 {
			t.Fatalf("Close counted %d dropped, want 1", d)
		}
	})
}
