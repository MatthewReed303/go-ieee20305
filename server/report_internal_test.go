// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/otfabric/go-ieee20305/schedule"
)

// outcomeOf classifies by the server's own refusals first, then by status.
func TestOutcomeOf(t *testing.T) {
	for _, c := range []struct {
		status int
		err    error
		want   RequestOutcome
	}{
		{http.StatusForbidden, fmt.Errorf("x: %w", errResourceLimit), OutcomeResourceLimit},
		{http.StatusForbidden, fmt.Errorf("x: %w", errNotificationURI), OutcomeNotificationURI},
		{http.StatusServiceUnavailable, errClosed, OutcomeClosed},
		{http.StatusNoContent, nil, OutcomeAnswered},
		{http.StatusBadRequest, nil, OutcomeInvalid},
		{http.StatusNotAcceptable, nil, OutcomeInvalid},
		{http.StatusUnsupportedMediaType, nil, OutcomeInvalid},
		{http.StatusNotFound, nil, OutcomeNotFound},
		{http.StatusMethodNotAllowed, nil, OutcomeMethodNotAllowed},
		{http.StatusRequestEntityTooLarge, nil, OutcomeTooLarge},
		{http.StatusForbidden, nil, OutcomeForbidden},
		{http.StatusConflict, nil, OutcomeClientError},
		{http.StatusInternalServerError, nil, OutcomeFailed},
	} {
		if got := outcomeOf(&HTTPError{Status: c.status}, c.err); got != c.want {
			t.Errorf("%d %v: %v, want %v", c.status, c.err, got, c.want)
		}
	}
}

// A state of an event the store fails to write is logged; the writer goes
// on.
func TestEventWriteFails(t *testing.T) {
	f := newFaultStore(0)
	s, err := New(Config{Store: f})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	f.arm(1)
	written, again := s.events.contain(context.Background(), schedule.Transition{Event: schedule.Event{MRID: "/derp/1/derc/1"}, From: schedule.Scheduled, To: schedule.Active})
	if !written || again {
		t.Errorf("a failed write: written %v, again %v; want true, false", written, again)
	}
	if !f.wasHit() {
		t.Error("the store was not asked")
	}
}
