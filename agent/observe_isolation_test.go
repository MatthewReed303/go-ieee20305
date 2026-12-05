// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/schedule"
)

// resendHeldMetrics holds every OnResponse after the first on its gate:
// those of a Response sent again.
type resendHeldMetrics struct {
	NopMetrics
	g     *gate
	calls atomic.Int64
}

func (m *resendHeldMetrics) OnResponse(FunctionSet, uint8, error) {
	if m.calls.Add(1) >= 2 {
		m.g.hold()
	}
}

// C1, C7. Metrics.OnResponse of a Response sent again, held: Run's polls
// go on, and a new event reaches its handler. Before v0.17.0 Run's poll
// loop called it, and stopped while it blocked.
func TestPollsGoOnWhileOnResponseBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		f.set("/derp/1/derc", derControls(derControl("A1", `replyTo="/rsp" responseRequired="01"`)))
		f.failTimes("POST /rsp", 503, 1)
		g := newGate()
		m := &resendHeldMetrics{g: g}
		got := make(chan string, 16)
		a := newBubbleAgent(t, f, Config{PollRate: time.Second, Metrics: m,
			OnDERControl: func(_ context.Context, tr schedule.Transition) error {
				if tr.Received() {
					got <- tr.Event.MRID
				}
				return nil
			}})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		for g.entered.Load() == 0 {
			time.Sleep(time.Second)
			synctest.Wait()
		}
		polls := f.count("GET /edev/1/fsa")
		f.set("/derp/1/derc", derControls(derControl("A1", `replyTo="/rsp" responseRequired="01"`), derControl("B1", "")))
		time.Sleep(10 * time.Second)
		synctest.Wait()
		n := f.count("GET /edev/1/fsa") - polls
		b1 := false
		for len(got) > 0 {
			b1 = b1 || <-got == "B1"
		}
		close(g.open)
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("Run: %v, want the end of its context", err)
		}
		synctest.Wait()
		if n < 5 || !b1 {
			t.Fatalf("Metrics.OnResponse held on a Response sent again: %d polls in 10s (PollRate 1s); B1 reached its handler: %v", n, b1)
		}
	})
}
