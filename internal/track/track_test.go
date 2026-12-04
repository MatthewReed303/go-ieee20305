// SPDX-License-Identifier: MIT

package track

import (
	"testing"
	"testing/synctest"
)

// The calls of a goroutine are idempotent: Enter on a goroutine in
// application code, Leave on one in library code, and any call after End
// change nothing, and End counts a goroutine once, whether it ended in
// library code or in application code.
func TestGoroutineCounts(t *testing.T) {
	var g Goroutines
	check := func(live, busy int) {
		t.Helper()
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.live != live || g.busy != busy {
			t.Fatalf("live %d, busy %d, want %d, %d", g.live, g.busy, live, busy)
		}
	}
	a, b := g.Start(), g.Start()
	check(2, 2)
	a.Leave()
	check(2, 2)
	a.Enter()
	a.Enter()
	check(2, 1)
	b.Enter()
	g.WaitLibrary()
	check(2, 0)
	b.Leave()
	b.Leave()
	check(2, 1)
	a.End()
	check(1, 1)
	a.End()
	a.Enter()
	a.Leave()
	check(1, 1)
	if n := g.InApp(); n != 0 {
		t.Errorf("InApp = %d, want 0", n)
	}
	if n := g.Live(); n != 1 {
		t.Errorf("Live = %d, want 1", n)
	}
	b.End()
	b.End()
	check(0, 0)
	g.WaitLibrary()
}

// WaitLibrary waits while a goroutine runs library code, and returns once
// it enters application code or ends.
func TestWaitLibraryWaits(t *testing.T) {
	for _, how := range []string{"Enter", "End"} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var g Goroutines
				a := g.Start()
				waited := make(chan struct{})
				go func() {
					g.WaitLibrary()
					close(waited)
				}()
				synctest.Wait()
				select {
				case <-waited:
					t.Fatal("WaitLibrary returned while a goroutine runs library code")
				default:
				}
				if how == "Enter" {
					a.Enter()
				} else {
					a.End()
				}
				synctest.Wait()
				select {
				case <-waited:
				default:
					t.Fatalf("WaitLibrary still waits after %s", how)
				}
			})
		})
	}
}
