// SPDX-License-Identifier: MIT

package lane

import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-ieee20305/internal/leakcheck"
)

// TestMain fails the run when a test leaves a goroutine behind.
func TestMain(m *testing.M) { os.Exit(leakcheck.Main(m)) }

// counter counts the goroutines of a lane and their calls.
type counter struct {
	mu                  sync.Mutex
	live, inApp, starts int
}

type worker struct{ c *counter }

func (c *counter) start() Worker {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.live++
	c.starts++
	return worker{c}
}

func (w worker) Enter() { w.c.mu.Lock(); w.c.inApp++; w.c.mu.Unlock() }
func (w worker) Leave() { w.c.mu.Lock(); w.c.inApp--; w.c.mu.Unlock() }
func (w worker) End()   { w.c.mu.Lock(); w.c.live--; w.c.mu.Unlock() }

func (c *counter) get() (live, inApp, starts int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.live, c.inApp, c.starts
}

// The calls run in order on the lane's goroutine; a call that finds Size
// calls queued is dropped and counted; Close runs those queued and ends
// the goroutine; Do after Close drops and counts.
func TestOrderDropAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &counter{}
		l := New(Options{Size: 2, Start: c.start})
		open := make(chan struct{})
		var got []int
		l.Do(func() { <-open; got = append(got, 0) })
		synctest.Wait() // the first call runs
		for i := 1; i <= 4; i++ {
			l.Do(func() { got = append(got, i) })
		}
		if n := l.Queued(); n != 2 {
			t.Errorf("Queued = %d, want 2", n)
		}
		if n := l.Dropped(); n != 2 {
			t.Errorf("Dropped = %d, want 2", n)
		}
		if _, in, _ := c.get(); in != 1 {
			t.Errorf("%d in application code, want 1", in)
		}
		l.Close()
		if l.Do(func() {}) {
			t.Error("Do after Close queued a call")
		}
		if n := l.Dropped(); n != 3 {
			t.Errorf("Dropped after a call dropped after Close = %d, want 3", n)
		}
		close(open)
		<-l.done
		if len(got) != 3 || got[0] != 0 || got[1] != 1 || got[2] != 2 {
			t.Errorf("calls %v, want [0 1 2]", got)
		}
		if live, in, _ := c.get(); live != 0 || in != 0 {
			t.Errorf("live %d, in application code %d after Close, want 0", live, in)
		}
	})
}

// Stop returns while a call runs, without waiting for it, and once the
// goroutine has ended when none does.
func TestStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &counter{}
		l := New(Options{Size: 4, Start: c.start})
		open := make(chan struct{})
		l.Do(func() { <-open })
		l.Do(func() {})
		l.Stop()
		if live, in, _ := c.get(); live != 1 || in != 1 {
			t.Errorf("after Stop with a call held: live %d, in application code %d, want 1, 1", live, in)
		}
		close(open)
		synctest.Wait()
		if live, _, _ := c.get(); live != 0 {
			t.Errorf("live %d once the call returned, want 0", live)
		}

		idle := New(Options{Size: 4, Start: c.start})
		idle.Stop()
		if live, _, _ := c.get(); live != 0 {
			t.Errorf("live %d after Stop of an idle lane, want 0", live)
		}
	})
}

// A call that panics is stopped there; one that ends the goroutine is
// reported to OnGoexit on a new goroutine, and the lane goes on. An
// OnGoexit that ends its goroutine too is not reported again.
func TestPanicAndGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &counter{}
		var reported atomic.Int32
		var exitReport atomic.Bool
		l := New(Options{Size: 8, Start: c.start, OnGoexit: func() {
			reported.Add(1)
			if exitReport.CompareAndSwap(true, false) {
				runtime.Goexit()
			}
		}})
		ran := 0
		l.Do(func() { panic("observer failed") })
		l.Do(func() { ran++ })
		l.Do(runtime.Goexit)
		l.Do(func() { ran++ })
		synctest.Wait()
		if ran != 2 || reported.Load() != 1 {
			t.Errorf("ran %d, reported %d, want 2, 1", ran, reported.Load())
		}
		exitReport.Store(true)
		l.Do(runtime.Goexit)
		l.Do(func() { ran++ })
		synctest.Wait()
		if ran != 3 || reported.Load() != 2 {
			t.Errorf("ran %d, reported %d, want 3, 2", ran, reported.Load())
		}
		l.Stop()
		synctest.Wait()
		if live, in, starts := c.get(); live != 0 || in != 0 || starts != 4 {
			t.Errorf("live %d, in application code %d, started %d; want 0, 0, 4", live, in, starts)
		}
	})
}

// Logger queues each record for the inner Logger.
func TestLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &counter{}
		l := New(Options{Size: 8, Start: c.start})
		rec := &records{}
		log := Logger(l, rec)
		log.Debugf("d%d", 1)
		log.Infof("i%d", 2)
		log.Warnf("w%d", 3)
		log.Errorf("e%d", 4)
		l.Stop()
		synctest.Wait()
		if got := rec.String(); got != "d1 i2 w3 e4 " {
			t.Errorf("records %q", got)
		}
	})
}

type records struct {
	mu sync.Mutex
	s  string
}

func (r *records) add(format string, a ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.s += fmt.Sprintf(format, a...) + " "
}

func (r *records) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.s
}

func (r *records) Debugf(f string, a ...any) { r.add(f, a...) }
func (r *records) Infof(f string, a ...any)  { r.add(f, a...) }
func (r *records) Warnf(f string, a ...any)  { r.add(f, a...) }
func (r *records) Errorf(f string, a ...any) { r.add(f, a...) }

// A Transient lane has a goroutine only while calls are queued: none
// before the first, none once they have run, a new one for the next. The
// calls keep their order and the bound; a Goexit is reported, and Close
// and Stop of an idle lane return at once.
func TestTransient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &counter{}
		var exits atomic.Int32
		l := New(Options{Size: 2, Start: c.start, Transient: true, OnGoexit: func() { exits.Add(1) }})
		if live, _, starts := c.get(); live != 0 || starts != 0 {
			t.Fatalf("a new Transient lane: %d goroutines, %d started", live, starts)
		}
		open := make(chan struct{})
		var got []int
		l.Do(func() { <-open; got = append(got, 0) })
		synctest.Wait()
		for i := 1; i <= 3; i++ {
			l.Do(func() { got = append(got, i) })
		}
		close(open)
		synctest.Wait()
		if live, _, starts := c.get(); live != 0 || starts != 1 || fmt.Sprint(got) != "[0 1 2]" || l.Dropped() != 1 {
			t.Fatalf("after the calls: %d goroutines, %d started, ran %v, dropped %d", live, starts, got, l.Dropped())
		}
		l.Do(func() { runtime.Goexit() })
		l.Do(func() { got = append(got, 4) })
		synctest.Wait()
		if live, _, starts := c.get(); live != 0 || starts != 3 || exits.Load() != 1 || fmt.Sprint(got) != "[0 1 2 4]" {
			t.Fatalf("after a Goexit: %d goroutines, %d started, %d reported, ran %v", live, starts, exits.Load(), got)
		}
		l.Stop()
		l.Close()
		if l.Do(func() {}) {
			t.Error("Do after Close queued its call")
		}
	})
}
