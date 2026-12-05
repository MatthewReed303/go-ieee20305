// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/schedule"
)

// heldNowClock is the system clock whose next Now, once armed, waits on a
// gate: the Clock of the application, held.
type heldNowClock struct {
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	open    chan struct{}
	once    sync.Once
}

func newHeldNowClock(t *testing.T) *heldNowClock {
	c := &heldNowClock{entered: make(chan struct{}), open: make(chan struct{})}
	t.Cleanup(c.release)
	return c
}

func (c *heldNowClock) arm() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.armed = true
}

func (c *heldNowClock) release() { c.once.Do(func() { close(c.open) }) }

func (c *heldNowClock) Now() time.Time {
	c.mu.Lock()
	armed := c.armed
	c.armed = false
	c.mu.Unlock()
	if armed {
		close(c.entered)
		<-c.open
	}
	return time.Now()
}

func (c *heldNowClock) AfterFunc(d time.Duration, f func()) schedule.Stopper {
	return time.AfterFunc(d, f)
}

// C1, C11. A Config.Clock whose Now is held in the agent's reading of it:
// the agent's calls of its events, which read no clock of the application,
// and Close return, and the held reading is counted until it returns.
// Before v0.15.0 the scheduler called Now with its lock held, which Close
// and the other calls waited for; before v0.17.0 they called Now
// themselves.
func TestC11CloseWithAHeldClock(t *testing.T) {
	f := newFakeDocs()
	f.set("/derp/1/derc", derControls(derControl("B1", "")))
	c := newHeldNowClock(t)
	a := newBubbleAgent(t, f, Config{Clock: c, OnDERControl: func(context.Context, schedule.Transition) error { return nil }})
	c.arm()
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-c.entered
	done := make(chan struct{})
	go func() {
		defer close(done)
		if n := len(a.Events(DER)); n != 1 {
			t.Errorf("%d events while the Clock is held in the agent's reading, want 1", n)
		}
		a.Close()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Events and Close wait for the Clock held in the agent's reading")
	}
	if n := a.AbandonedCallbacks(); n != 1 {
		t.Errorf("AbandonedCallbacks = %d while the Clock is held, want 1", n)
	}
	c.release()
	waitFor(t, "no abandoned goroutine", func() bool { return a.AbandonedCallbacks() == 0 })
}

// pollHeldClock is the time of the bubble, whose Now blocks once armed
// until open closes.
type pollHeldClock struct {
	armed atomic.Bool
	calls atomic.Int32
	open  chan struct{}
}

func (c *pollHeldClock) Now() time.Time {
	if c.armed.Load() {
		c.calls.Add(1)
		<-c.open
	}
	return time.Now()
}

func (c *pollHeldClock) AfterFunc(d time.Duration, f func()) schedule.Stopper {
	return time.AfterFunc(d, f)
}

// C1. A Config.Clock whose Now blocks: Run's polls go on, and a new event
// reaches its handler. Before v0.17.0 the poll's scheduling of the events
// called Now on Run's goroutine, and the polls stopped.
func TestPollsGoOnWhileTheClockBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		c := &pollHeldClock{open: make(chan struct{})}
		got := make(chan string, 16)
		a := newBubbleAgent(t, f, Config{PollRate: time.Second, Clock: c,
			OnDERControl: func(_ context.Context, tr schedule.Transition) error {
				if tr.Received() {
					got <- tr.Event.MRID
				}
				return nil
			}})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		c.armed.Store(true)
		polls := f.count("GET /edev/1/fsa")
		f.set("/derp/1/derc", derControls(derControl("B1", "")))
		time.Sleep(10 * time.Second)
		synctest.Wait()
		n := f.count("GET /edev/1/fsa") - polls
		b1 := len(got) > 0 && <-got == "B1"
		reads := c.calls.Load()
		close(c.open)
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("Run: %v, want the end of its context", err)
		}
		synctest.Wait()
		if n < 5 || !b1 {
			t.Fatalf("Config.Clock held: %d polls in 10s (PollRate 1s); B1 reached its handler: %v", n, b1)
		}
		if reads != 1 {
			t.Errorf("Config.Clock was called %d times while a call of it was held, want 1", reads)
		}
	})
}

// failingClock is the system clock whose Now, after the first, panics or
// ends its goroutine once.
type failingClock struct {
	calls atomic.Int32
	how   string
}

func (c *failingClock) Now() time.Time {
	if c.calls.Add(1) == 2 {
		if c.how == "panic" {
			panic("clock")
		}
		runtime.Goexit()
	}
	return time.Now()
}

func (c *failingClock) AfterFunc(d time.Duration, f func()) schedule.Stopper {
	return time.AfterFunc(d, f)
}

// C10. A Config.Clock whose Now panics or ends its goroutine on the
// agent's reading of it: that is logged, the polls go on, and the clock is
// read again at the next poll.
func TestAClockThatFailsIsReadAgain(t *testing.T) {
	for _, how := range []string{"panic", "goexit"} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeDocs()
				c := &failingClock{how: how}
				l := &entries{}
				a := newBubbleAgent(t, f, Config{PollRate: time.Second, Clock: c, Logger: l})
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { done <- a.Run(ctx) }()
				time.Sleep(3 * time.Second)
				synctest.Wait()
				cancel()
				if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
					t.Errorf("Run: %v, want the end of its context", err)
				}
				a.Close()
				synctest.Wait()
				l.mu.Lock()
				defer l.mu.Unlock()
				if len(l.errors) == 0 || !strings.Contains(strings.Join(l.errors, "\n"), "Config.Clock") {
					t.Errorf("the failure of the clock was not logged: %q", l.errors)
				}
				if n := c.calls.Load(); n < 3 {
					t.Errorf("the clock was read %d times in 3 polls, want it read again after its failure", n)
				}
			})
		})
	}
}
