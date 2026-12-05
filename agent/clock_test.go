// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"sync"
	"testing"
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

// C1, C11. A Config.Clock whose Now is held in a call of the agent's
// events: Close returns, and the agent's other calls of its events go on.
// Before v0.15.0 the scheduler called Now with its lock held, which Close
// and the other calls waited for.
func TestC11CloseWithAHeldClock(t *testing.T) {
	f := newFakeDocs()
	f.set("/derp/1/derc", derControls(derControl("B1", "")))
	c := newHeldNowClock(t)
	a := newBubbleAgent(t, f, Config{Clock: c, OnDERControl: func(context.Context, schedule.Transition) error { return nil }})
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.arm()
	held := make(chan struct{})
	go func() {
		defer close(held)
		a.Events(DER)
	}()
	<-c.entered
	done := make(chan struct{})
	go func() {
		defer close(done)
		if n := len(a.Events(DER)); n != 1 {
			t.Errorf("%d events while the Clock is held in another call, want 1", n)
		}
		a.Close()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Events and Close wait for the Clock held in another call")
	}
	c.release()
	<-held
	// The held Clock ran on a goroutine of the application: nothing of
	// the agent is left once the lanes have run what they had queued.
	waitFor(t, "no abandoned goroutine", func() bool { return a.AbandonedCallbacks() == 0 })
}
