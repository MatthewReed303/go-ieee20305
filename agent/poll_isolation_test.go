// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
	"github.com/otfabric/go-ieee20305/schedule"
)

// pollGate holds the first call of the application that enters it until
// released, at the latest when the test ends.
type pollGate struct {
	entered, open chan struct{}
	first, once   sync.Once
}

func newPollGate(t *testing.T) *pollGate {
	g := &pollGate{entered: make(chan struct{}), open: make(chan struct{})}
	t.Cleanup(g.release)
	return g
}

func (g *pollGate) hold() {
	held := false
	g.first.Do(func() { held = true; close(g.entered) })
	if held {
		<-g.open
	}
}

func (g *pollGate) release() { g.once.Do(func() { close(g.open) }) }

// heldLogger holds its first record on the gate.
type heldLogger struct{ g *pollGate }

func (l heldLogger) Debugf(string, ...any) { l.g.hold() }
func (l heldLogger) Infof(string, ...any)  { l.g.hold() }
func (l heldLogger) Warnf(string, ...any)  { l.g.hold() }
func (l heldLogger) Errorf(string, ...any) { l.g.hold() }

// heldPollMetrics holds its first OnPoll on the gate.
type heldPollMetrics struct {
	NopMetrics
	g *pollGate
}

func (m heldPollMetrics) OnPoll(time.Duration, error) { m.g.hold() }

// C1. OnAssignments, OnFile, OnDefaultDERControl, Metrics.OnPoll or the
// Logger held: Run's loop goes on polling, and an event the server lists
// later reaches its handler. Before v0.15.0 Run's loop ran them and waited.
// Once released, Close leaves no goroutine.
func TestC01HeldPollCallbackDoesNotStopPolling(t *testing.T) {
	defer func(d time.Duration) { pollCallbackWait = d }(pollCallbackWait)
	pollCallbackWait = 20 * time.Millisecond
	for _, held := range []string{"Config.OnAssignments", "Config.OnFile", "Config.OnDefaultDERControl", "Metrics.OnPoll", "Logger"} {
		t.Run(held, func(t *testing.T) {
			leakcheck.Check(t)
			f := newFake(t)
			f.set("/file", fileList("/file/1"))
			f.set("/derp/1/dderc", `<DefaultDERControl `+ns+` href="/derp/1/dderc"><mRID>D1</mRID><DERControlBase/></DefaultDERControl>`)
			g := newPollGate(t)
			got := make(chan string, 16)
			cfg := Config{PollRate: time.Millisecond,
				OnDERControl: func(_ context.Context, tr schedule.Transition) error {
					if tr.Received() {
						got <- tr.Event.MRID
					}
					return nil
				},
				OnAssignments:       func(context.Context, []*ieee20305.FunctionSetAssignments) error { return nil },
				OnFile:              func(context.Context, *ieee20305.File) error { return nil },
				OnDefaultDERControl: func(context.Context, any) error { return nil },
			}
			switch held {
			case "Config.OnAssignments":
				cfg.OnAssignments = func(context.Context, []*ieee20305.FunctionSetAssignments) error { g.hold(); return nil }
			case "Config.OnFile":
				cfg.OnFile = func(context.Context, *ieee20305.File) error { g.hold(); return nil }
			case "Config.OnDefaultDERControl":
				cfg.OnDefaultDERControl = func(context.Context, any) error { g.hold(); return nil }
			case "Metrics.OnPoll":
				cfg.Metrics = heldPollMetrics{g: g}
			case "Logger":
				cfg.Logger = heldLogger{g: g}
			}
			a := newTestAgent(t, f, cfg)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startRun(a, ctx)
			select {
			case <-g.entered:
			case <-time.After(within):
				t.Fatalf("%s was not called", held)
			}
			polls := f.count("GET /edev/1/fsa")
			f.set("/derp/1/derc", derControls(derControl("B1", "")))
			select {
			case mrid := <-got:
				if mrid != "B1" {
					t.Fatalf("the handler got %s", mrid)
				}
			case <-time.After(within):
				g.release()
				t.Fatalf("no poll after %d while %s is held: a new DERControl did not reach its handler", polls, held)
			}
			for deadline := time.Now().Add(within); f.count("GET /edev/1/fsa") <= polls+1 && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
			if n := f.count("GET /edev/1/fsa"); n <= polls+1 {
				t.Errorf("%d polls while %s is held, %d before", n, held, polls)
			}
			cancel()
			if err := runError(t, done); err == nil {
				t.Fatal("Run returned nil")
			}
			g.release()
			for deadline := time.Now().Add(within); a.AbandonedCallbacks() != 0 && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
			if n := a.AbandonedCallbacks(); n != 0 {
				t.Errorf("AbandonedCallbacks = %d once released", n)
			}
		})
	}
}

// C5, C8. A Logger that blocks while Run's loop fails poll after poll:
// the records beyond the queue are dropped and counted, the polls go on,
// and the agent's memory stays bounded by the queue.
func TestC08BlockedLoggerDropsAndCounts(t *testing.T) {
	leakcheck.Check(t)
	f := newFake(t)
	f.failWith("GET /edev/1/fsa", 503)
	g := newPollGate(t)
	var polls atomic.Int64
	a := newTestAgent(t, f, Config{Logger: heldLogger{g: g}, PollRate: time.Millisecond,
		Metrics: countPolls{n: &polls}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Each failing start logs a Warn.
	done := startRun(a, ctx)
	<-g.entered
	deadline := time.Now().Add(within)
	for a.DroppedObservations() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if a.DroppedObservations() == 0 {
		t.Fatalf("no record dropped with the Logger held (%d polls)", polls.Load())
	}
	if queued := a.obs.Queued(); queued > observeQueue {
		t.Errorf("%d records queued, over %d", queued, observeQueue)
	}
	cancel()
	_ = runError(t, done)
	g.release()
}

// countPolls counts the polls it is told of.
type countPolls struct {
	NopMetrics
	n *atomic.Int64
}

func (m countPolls) OnPoll(time.Duration, error) { m.n.Add(1) }
