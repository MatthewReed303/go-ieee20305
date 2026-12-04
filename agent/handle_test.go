// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// derTransition is a transition of a DERControl that asks for every
// Response, to the Status to (Scheduled: its receipt).
func derTransition(to schedule.Status) schedule.Transition {
	replyTo := "/rsp"
	flags := ieee20305.HexBinary8{schedule.RespondReceived | schedule.RespondSpecific}
	c := &ieee20305.DERControl{}
	c.ReplyTo, c.ResponseRequired, c.MRID = &replyTo, &flags, ieee20305.MRIDType{0xB1}
	from := schedule.Scheduled
	return schedule.Transition{Event: schedule.Event{MRID: "B1", Value: c}, From: from, To: to, At: time.Now()}
}

// The Response after a handler: the status of a *ResponseError it returned,
// wrapped or not; none that says the device carried out the event after one
// that failed; the receipt answered whatever the handler returned.
func TestRespondAfterHandler(t *testing.T) {
	ctx := context.Background()
	f := newFake(t)
	a := newTestAgent(t, f, Config{})
	der := &eventSets[DER]
	started := derTransition(schedule.Active)

	if err := a.respond(ctx, der, started, errors.New("the inverter refused")); err != nil {
		t.Fatal(err)
	}
	if n := f.count("POST /rsp"); n != 0 {
		t.Fatalf("%d Responses posted after a handler that failed, want none", n)
	}
	optOut := fmt.Errorf("handler: %w", &ResponseError{Status: schedule.ResponseOptOut})
	if err := a.respond(ctx, der, started, optOut); err != nil {
		t.Fatal(err)
	}
	if bodies := f.body("POST /rsp"); len(bodies) != 1 || !strings.Contains(bodies[0], fmt.Sprintf("<status>%d</status>", schedule.ResponseOptOut)) {
		t.Fatalf("posted %q, want one Response with the status of the ResponseError", bodies)
	}
	if err := a.respond(ctx, der, derTransition(schedule.Scheduled), errors.New("failed")); err != nil {
		t.Fatal(err)
	}
	if n := f.count("POST /rsp"); n != 2 {
		t.Fatalf("%d Responses posted, want the receipt answered too", n)
	}
}

// A handler that calls runtime.Goexit is answered as one that failed, and
// the function set's loop goes on with the next transition on a new
// goroutine; a Response that cannot be posted is logged, and the loop goes
// on as well.
func TestRunLoopHandlerGoexit(t *testing.T) {
	f := newFake(t)
	f.failWith("POST /rsp", 400)
	a := newTestAgent(t, f, Config{})
	var calls atomic.Int32
	set := &eventSet{fs: DER, response: eventSets[DER].response, name: "Config.OnDERControl",
		handler: func(*Config) func(context.Context, schedule.Transition) error {
			return func(context.Context, schedule.Transition) error {
				if calls.Add(1) == 1 {
					runtime.Goexit()
				}
				return nil
			}
		}}
	l := &eventLoop{set: set}
	ch := make(chan schedule.Transition, 2)
	ch <- derTransition(schedule.Active)
	ch <- derTransition(schedule.Active)
	close(ch)
	before := a.goroutines.Live()
	go a.runLoop(l, ch, a.goroutines.Start())
	for deadline := time.Now().Add(10 * time.Second); a.goroutines.Live() != before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the loop did not end with its channel")
		}
	}
	if n := calls.Load(); n != 2 {
		t.Fatalf("the handler was called %d times, want 2: the transition after the Goexit too", n)
	}
	// The first: no Started after the Goexit. The second: posted, refused.
	if n := f.count("POST /rsp"); n != 1 {
		t.Fatalf("%d Responses posted, want 1", n)
	}
}
