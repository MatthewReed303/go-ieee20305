// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/schedule"
)

// C11. Close while a handler is held with transitions queued behind it:
// Close waits for them for closeDrainWait at most, then discards them and
// counts them (EventStats, Dropped); a log record after Close is dropped
// and counted (DroppedObservations). Before v0.17.0 Close discarded them
// at once, and counted neither.
func TestCloseCountsTheTransitionsItDiscards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		f.set("/derp/1/derc", derControls(derControl("A1", ""), derControl("A2", ""), derControl("A3", "")))
		g := newGate()
		var handled atomic.Int64
		a := newBubbleAgent(t, f, Config{OnDERControl: func(context.Context, schedule.Transition) error {
			handled.Add(1)
			g.hold()
			return nil
		}})
		if err := a.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		events := len(a.Events(DER))
		start := time.Now()
		a.Close()
		if d := time.Since(start); d > closeDrainWait {
			t.Errorf("Close took %v, more than closeDrainWait (%v)", d, closeDrainWait)
		}
		dropped := a.DroppedObservations()
		a.log.Infof("after Close")
		close(g.open)
		synctest.Wait()
		discarded := int64(events) - handled.Load()
		if st := a.EventStats(DER); discarded != 2 || int64(st.Dropped) != discarded {
			t.Errorf("Close discarded %d transitions (Received of %d events, %d handled) and counted %d (EventStats %+v)",
				discarded, events, handled.Load(), st.Dropped, st)
		}
		if n := a.DroppedObservations() - dropped; n != 1 {
			t.Errorf("a log record after Close: DroppedObservations went up by %d, want 1", n)
		}
	})
}

// Close lets a handler that returns within closeDrainWait take the
// transitions queued for it, with the agent's context, so that their
// Responses are posted; it discards none.
func TestCloseDrainsTheQueuedTransitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		f.set("/derp/1/derc", derControls(derControl("A1", `replyTo="/rsp" responseRequired="01"`),
			derControl("A2", `replyTo="/rsp" responseRequired="01"`), derControl("A3", `replyTo="/rsp" responseRequired="01"`)))
		g := newGate()
		var handled atomic.Int64
		a := newBubbleAgent(t, f, Config{OnDERControl: func(ctx context.Context, _ schedule.Transition) error {
			if handled.Add(1) == 1 {
				g.hold()
			}
			return ctx.Err()
		}})
		if err := a.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			a.Close()
		}()
		time.Sleep(closeDrainWait / 2)
		close(g.open)
		<-closed
		synctest.Wait()
		if n := handled.Load(); n != 3 {
			t.Errorf("%d of 3 transitions handled", n)
		}
		if n := f.count("POST /rsp"); n != 3 {
			t.Errorf("%d Responses posted, want 3", n)
		}
		if st := a.EventStats(DER); st.Dropped != 0 {
			t.Errorf("Close counted %d dropped", st.Dropped)
		}
	})
}
