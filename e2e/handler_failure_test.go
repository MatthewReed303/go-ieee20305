// SPDX-License-Identifier: MIT

package e2e_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/agent"
	"github.com/otfabric/go-ieee20305/client"
	"github.com/otfabric/go-ieee20305/schedule"
)

// A handler of DERControls that fails says nothing it did not do: after
// an error or a panic the agent posts no Response that the device started
// or completed the control, and one it answers with a ResponseError is
// posted with the status it chose. The Received of the control, which the
// device did not have to act on, is posted.
func TestDERHandlerFailureResponses(t *testing.T) {
	for _, mode := range []string{"error", "panic", "opt out"} {
		t.Run(mode, func(t *testing.T) {
			d := newDERSite(t)
			// ended is set once the handler was called for the end of the
			// control, which it saw received and started.
			var ended atomic.Bool
			a, lfdi := newAgent(t, d.env, "device-1", agent.Config{OnDERControl: func(_ context.Context, tr schedule.Transition) error {
				defer func() {
					if tr.To == schedule.Completed && !tr.Received() {
						ended.Store(true)
					}
				}()
				if tr.Received() {
					return nil
				}
				switch mode {
				case "panic":
					panic("the inverter driver failed")
				case "opt out":
					if tr.To == schedule.Active {
						return &agent.ResponseError{Status: schedule.ResponseOptOut, Err: errors.New("the user opted out")}
					}
					return nil
				}
				return errors.New("the inverter refused the control")
			}})
			d.device(t, lfdi)
			prog := d.program(t, 1)
			// Late enough that the agent receives it before it starts.
			d.control(t, prog, 1, time.Now().Add(2*time.Second), 1)
			run(t, a)
			eventually(t, "the end of the control", ended.Load)
			want := []uint8{schedule.ResponseReceived}
			if mode == "opt out" {
				want = []uint8{schedule.ResponseReceived, schedule.ResponseOptOut, schedule.ResponseCompleted}
			}
			eventually(t, "the Responses", func() bool { return has(d.responsesOf(1), want...) })
			time.Sleep(200 * time.Millisecond)
			got := d.responsesOf(1)
			if mode != "opt out" && (slices.Contains(got, schedule.ResponseStarted) || slices.Contains(got, schedule.ResponseCompleted)) {
				t.Errorf("Responses %v after the handler failed", got)
			}
			if mode == "opt out" && slices.Contains(got, schedule.ResponseStarted) {
				t.Errorf("Responses %v: started after an opt-out", got)
			}
		})
	}
}

// A handler that calls runtime.Goexit loses that transition, not the
// function set: the agent answers the transition, handles the ones that
// follow, and stops.
func TestDERHandlerGoexit(t *testing.T) {
	d := newDERSite(t)
	var calls atomic.Int32
	a, lfdi := newAgent(t, d.env, "device-1", agent.Config{OnDERControl: func(context.Context, schedule.Transition) error {
		if calls.Add(1) == 1 {
			runtime.Goexit()
		}
		return nil
	}})
	d.device(t, lfdi)
	prog := d.program(t, 1)
	d.control(t, prog, 1, time.Now().Add(2*time.Second), 1)
	d.control(t, prog, 2, time.Now().Add(time.Hour), 60)
	done := run(t, a)
	eventually(t, "the transitions after the Goexit", func() bool { return calls.Load() >= 4 })
	eventually(t, "the Responses", func() bool {
		return has(d.responsesOf(1), schedule.ResponseStarted, schedule.ResponseCompleted) &&
			has(d.responsesOf(2), schedule.ResponseReceived)
	})
	select {
	case err := <-done:
		t.Fatalf("Run returned: %v", err)
	default:
	}
}

// The agent's Config.OnNotification reports each notification its
// NotificationHandler answers.
func TestAgentOnNotification(t *testing.T) {
	d := newDERSite(t)
	var mu sync.Mutex
	var got []client.NotificationReport
	a, _ := newAgent(t, d.env, "device-1", agent.Config{
		NotificationAuthorize: func(*http.Request) error { return nil },
		OnNotification:        func(r client.NotificationReport) { mu.Lock(); got = append(got, r); mu.Unlock() },
	})
	run(t, a)
	n := &ieee20305.Notification{SubscriptionURI: "/edev/1/sub/1"}
	n.SubscribedResource = "/derp/1/derc"
	body, err := ieee20305.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	a.NotificationHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/n", bytes.NewReader(body)))
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0].Subscription != "/edev/1/sub/1" || got[0].Status != w.Code {
		t.Errorf("answered %d, reports %+v", w.Code, got)
	}
}
