// SPDX-License-Identifier: MIT

package schedule

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// heldClock is a fakeClock whose Now, AfterFunc or Stop runs hook, once
// armed, on the next call only: the code of the application at that point.
type heldClock struct {
	*fakeClock
	mu                     sync.Mutex
	onNow, onAfter, onStop func()
}

func (c *heldClock) take(f *func()) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	h := *f
	*f = nil
	return h
}

func (c *heldClock) Now() time.Time {
	if h := c.take(&c.onNow); h != nil {
		h()
	}
	return c.fakeClock.Now()
}

func (c *heldClock) AfterFunc(d time.Duration, f func()) Stopper {
	if h := c.take(&c.onAfter); h != nil {
		h()
	}
	return heldStopper{c, c.fakeClock.AfterFunc(d, f)}
}

type heldStopper struct {
	c *heldClock
	s Stopper
}

func (t heldStopper) Stop() bool {
	if h := t.c.take(&t.c.onStop); h != nil {
		h()
	}
	return t.s.Stop()
}

func (c *heldClock) arm(f *func(), h func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	*f = h
}

// clockGate holds the Clock's call that enters it until released, at the
// latest when the test ends.
type clockGate struct {
	entered, open chan struct{}
	once          sync.Once
}

func newClockGate(t *testing.T) *clockGate {
	g := &clockGate{entered: make(chan struct{}), open: make(chan struct{})}
	t.Cleanup(g.release)
	return g
}

func (g *clockGate) hold() {
	close(g.entered)
	<-g.open
}

func (g *clockGate) release() { g.once.Do(func() { close(g.open) }) }

// heldScheduler returns a Scheduler on a heldClock, closed when the test
// ends unless it failed: a Scheduler that called the Clock with its lock
// held may never be closed then.
func heldScheduler(t *testing.T) (*Scheduler, *heldClock) {
	c := &heldClock{fakeClock: newFakeClock(t0)}
	s := New(Options{Clock: c})
	t.Cleanup(func() {
		if !t.Failed() {
			s.Close()
		}
	})
	return s, c
}

// returnsIn fails t when f does not return within 10 s.
func returnsIn(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// C1: a Clock whose Now blocks holds up only the call that reads it. The
// other methods, on other goroutines, go on; before v0.15.0 they waited for
// the Scheduler's lock, which the blocked call held.
func TestC01BlockingClockHoldsOnlyItsCall(t *testing.T) {
	for _, held := range []string{"Upsert", "timer"} {
		t.Run(held, func(t *testing.T) {
			s, c := heldScheduler(t)
			s.Upsert(ev("A", 1, 0, 10, 10))
			g := newClockGate(t)
			c.arm(&c.onNow, g.hold)
			done := make(chan struct{})
			go func() {
				defer close(done)
				if held == "Upsert" {
					s.Upsert(ev("B", 1, 0, 100, 10))
				} else {
					c.Advance(secs(10)) // the timer of A's start fires
				}
			}()
			<-g.entered
			returnsIn(t, "the Scheduler while a call's Clock is held", func() {
				s.Upsert(ev("C", 1, 0, 200, 10))
				if len(s.Events()) < 2 {
					t.Errorf("events: %v", s.Events())
				}
				s.Cancel("C", false)
				s.Window("A")
				s.Active(at(0))
				s.Timeline(at(0), at(300))
				s.Stats()
			})
			g.release()
			<-done
		})
	}
}

// C2: a Clock that calls the Scheduler from Now, AfterFunc or Stop gets its
// answer: the Scheduler holds no lock while it calls the Clock. Before
// v0.15.0 such a Clock deadlocked.
func TestC02ReentrantClock(t *testing.T) {
	s, c := heldScheduler(t)
	var got atomic.Int64
	reenter := func() { got.Add(int64(len(s.Events()))) }
	s.Upsert(ev("A", 1, 0, 10, 10))
	c.arm(&c.onNow, reenter)
	returnsIn(t, "Upsert with a Now that calls Events", func() { s.Upsert(ev("B", 1, 0, 20, 10)) })
	c.arm(&c.onAfter, reenter)
	returnsIn(t, "Upsert with an AfterFunc that calls Events", func() { s.Upsert(ev("C", 1, 0, 5, 1)) })
	c.arm(&c.onStop, reenter)
	returnsIn(t, "Upsert with a Stop that calls Events", func() { s.Upsert(ev("D", 1, 0, 1, 1)) })
	if got.Load() == 0 {
		t.Fatal("the Clock's calls of Events got no event")
	}
	if g := statuses(s); g != "A=Scheduled B=Scheduled C=Scheduled D=Scheduled" {
		t.Fatalf("statuses: %s", g)
	}
	// The timers the reentrant calls left are consistent: the events
	// still start on time.
	c.Advance(secs(1))
	if g := statuses(s); g != "A=Scheduled B=Scheduled C=Scheduled D=Active" {
		t.Fatalf("at 1 s: %s", g)
	}
}

// C11: Close returns while a Clock's Now is held in the timer, and while
// its Stop would block: Close calls no method of the Clock and takes the
// Scheduler's lock only briefly. Before v0.15.0 Close waited for the lock
// the blocked timer held, and called Stop with it.
func TestC11CloseWithABlockedClock(t *testing.T) {
	t.Run("Now in the timer", func(t *testing.T) {
		s, c := heldScheduler(t)
		ch, _ := s.Subscribe()
		s.Upsert(ev("A", 1, 0, 10, 10))
		<-ch
		g := newClockGate(t)
		c.arm(&c.onNow, g.hold)
		fired := make(chan struct{})
		go func() {
			defer close(fired)
			c.Advance(secs(10))
		}()
		<-g.entered
		returnsIn(t, "Close with the timer's Now held", s.Close)
		g.release()
		<-fired
		if _, ok := <-ch; ok {
			t.Fatal("a transition after Close")
		}
	})
	t.Run("Stop", func(t *testing.T) {
		s, c := heldScheduler(t)
		s.Upsert(ev("A", 1, 0, 10, 10))
		g := newClockGate(t)
		c.arm(&c.onStop, g.hold)
		returnsIn(t, "Close with a Stop that blocks", s.Close)
		select {
		case <-g.entered:
			t.Fatal("Close called the Clock's Stop")
		default:
		}
		c.Advance(secs(30)) // the timer left with the clock does nothing
		if g := statuses(s); g != "A=Scheduled" {
			t.Fatalf("after Close: %s", g)
		}
	})
}

// The time a call applies never goes back because two calls took the lock
// in another order than they read the Clock; a Clock that goes back between
// two calls is still followed.
func TestNowOrdersRacingReads(t *testing.T) {
	s := New(Options{Clock: newFakeClock(t0)})
	defer s.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := s.now(at(5), 2); !got.Equal(at(5)) {
		t.Fatalf("read 2: %v", got)
	}
	if got := s.now(at(3), 1); !got.Equal(at(5)) {
		t.Fatalf("read 1, overtaken by read 2: %v, want %v", got, at(5))
	}
	if got := s.now(at(7), 1); !got.Equal(at(7)) {
		t.Fatalf("read 1 later than read 2: %v", got)
	}
	if got := s.now(at(1), 3); !got.Equal(at(1)) {
		t.Fatalf("read 3, the Clock went back: %v, want %v", got, at(1))
	}
}
