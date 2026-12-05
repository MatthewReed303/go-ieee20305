// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// C12. Every callback of the agent is optional: with none configured (no
// handler, Metrics, Logger or Clock), the agent polls, takes the events,
// answers those that ask for a Response, and closes with nothing
// abandoned.
func TestC12NothingConfigured(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		f.set("/derp/1/derc", derControls(derControl("A1", `replyTo="/rsp" responseRequired="01"`),
			derControl("A2", `replyTo="/rsp" responseRequired="01"`)))
		a := newBubbleAgent(t, f, Config{})
		if err := a.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := len(a.Events(DER)); n != 2 {
			t.Errorf("%d events, want 2", n)
		}
		if n := f.count("POST /rsp"); n != 2 {
			t.Errorf("%d Responses posted, want 2", n)
		}
		start := time.Now()
		a.Close()
		if d := time.Since(start); d != 0 {
			t.Errorf("Close took %v with nothing configured", d)
		}
		synctest.Wait()
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d, want 0", n)
		}
		if st := a.EventStats(DER); st.Dropped != 0 {
			t.Errorf("Close counted %d dropped", st.Dropped)
		}
	})
}
