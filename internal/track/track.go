// SPDX-License-Identifier: MIT

// Package track counts the goroutines of a server or an agent for its
// Close: each is live from Start until End, and busy while it runs library
// code. A goroutine that calls application code leaves busy for the call
// (Enter, Leave). Close waits until none is busy (WaitLibrary): every
// goroutine still live then runs application code, and Close abandons it;
// Live counts it until it ends. Library code between calls of application
// code never blocks once its owner is closed, so that wait is bounded.
package track

import "sync"

// Goroutines counts the goroutines of one owner. The zero value is ready.
type Goroutines struct {
	mu         sync.Mutex
	cond       *sync.Cond
	live, busy int
}

// Goroutine is one counted goroutine. Its methods are called on that
// goroutine only.
type Goroutine struct {
	g     *Goroutines
	inApp bool
	ended bool
}

// Start counts a new goroutine, busy, before it is started.
func (g *Goroutines) Start() *Goroutine {
	g.mu.Lock()
	g.live++
	g.busy++
	g.mu.Unlock()
	return &Goroutine{g: g}
}

// Enter counts t as running application code, until Leave. Calls nest
// only through Leave: Enter on a goroutine in application code does
// nothing.
func (t *Goroutine) Enter() {
	if t.inApp || t.ended {
		return
	}
	t.inApp = true
	g := t.g
	g.mu.Lock()
	g.busy--
	idle := g.busy == 0
	g.mu.Unlock()
	if idle {
		g.broadcast()
	}
}

// Leave counts t as running library code again.
func (t *Goroutine) Leave() {
	if !t.inApp || t.ended {
		return
	}
	t.inApp = false
	g := t.g
	g.mu.Lock()
	g.busy++
	g.mu.Unlock()
}

// End counts the end of t; deferred first, it runs last, also on a panic
// or runtime.Goexit. A goroutine that goes on on a new goroutine starts
// that one (Start) before it ends.
func (t *Goroutine) End() {
	if t.ended {
		return
	}
	t.ended = true
	g := t.g
	g.mu.Lock()
	g.live--
	if !t.inApp {
		g.busy--
	}
	g.mu.Unlock()
	g.broadcast()
}

func (g *Goroutines) broadcast() {
	g.mu.Lock()
	c := g.cond
	g.mu.Unlock()
	if c != nil {
		c.Broadcast()
	}
}

// WaitLibrary waits until no goroutine runs library code.
func (g *Goroutines) WaitLibrary() {
	g.mu.Lock()
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
	for g.busy > 0 {
		g.cond.Wait()
	}
	g.mu.Unlock()
}

// InApp returns the goroutines that run application code now: those that
// Close, if it were called now, would not wait for.
func (g *Goroutines) InApp() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.live - g.busy
}

// Live returns the goroutines that have not ended.
func (g *Goroutines) Live() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.live
}
