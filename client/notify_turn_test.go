// SPDX-License-Identifier: MIT

package client_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/client"
)

// Policy 1.8 requirement 1 (C1, C2): the handler holds none of its locks
// while handle runs. A failure would block on a mutex, which a
// testing/synctest bubble does not see as blocked: these tests run on real
// time, with bounded waits for the failure only.

// within is how long a failing test waits for what passes at once.
const within = 5 * time.Second

// postTo posts the notification body to h with ctx, and returns the
// status on the channel.
func postTo(ctx context.Context, h http.Handler, body []byte) <-chan int {
	done := make(chan int, 1)
	go func() {
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/ntfy", bytes.NewReader(body))
		r.Header.Set("Content-Type", client.MediaType)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		done <- w.Code
	}()
	return done
}

func statusWithin(t *testing.T, done <-chan int, what string) int {
	t.Helper()
	select {
	case code := <-done:
		return code
	case <-time.After(within):
		t.Fatalf("%s did not return within %v", what, within)
		return 0
	}
}

// C1, C5. While handle runs for a notification of a subscription, another
// of the same subscription is answered 503 with Retry-After at once, with a
// request that has no deadline, and counted (NotificationBusy,
// BusyAnswers); before v0.15.0 it waited for its turn for as long as its
// request lasted. A notification of another subscription is handled
// meanwhile, and the subscription takes notifications again afterwards.
func TestC01BusySubscriptionAnswers503AtOnce(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	reports := make(chan client.NotificationReport, 64)
	h, err := client.NewNotificationHandler(func(_ context.Context, n *ieee20305.Notification) error {
		if n.SubscriptionURI == "/edev/1/sub/1" && n.Resource.Value.(*ieee20305.DERProgram).Primacy == 1 {
			close(entered)
			<-release
		}
		return nil
	}, client.NotificationConfig{OnNotification: func(r client.NotificationReport) { reports <- r }})
	if err != nil {
		t.Fatal(err)
	}
	first := postTo(context.Background(), h, notification(t, "/edev/1/sub/1", 1, 1))
	<-entered
	const busy = 20
	for i := range busy {
		r := httptest.NewRequest(http.MethodPost, "/ntfy", bytes.NewReader(notification(t, "/edev/1/sub/1", ieee20305.PrimacyType(2+i), ieee20305.TimeType(2+i))))
		r.Header.Set("Content-Type", client.MediaType)
		w := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.ServeHTTP(w, r)
		}()
		select {
		case <-done:
		case <-time.After(within):
			close(release)
			t.Fatalf("notification %d of the busy subscription waits for its turn", i)
		}
		if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
			t.Errorf("notification %d of the busy subscription: %d, Retry-After %q; want 503 with Retry-After", i, w.Code, w.Header().Get("Retry-After"))
		}
	}
	other := postTo(context.Background(), h, notification(t, "/edev/1/sub/2", 1, 1))
	if code := statusWithin(t, other, "a notification of another subscription"); code != http.StatusCreated {
		t.Errorf("another subscription: %d, want 201", code)
	}
	close(release)
	if code := statusWithin(t, first, "the first notification"); code != http.StatusCreated {
		t.Errorf("the first notification: %d, want 201", code)
	}
	if n := h.BusyAnswers(); n != busy {
		t.Errorf("BusyAnswers = %d, want %d", n, busy)
	}
	got := 0
	for range busy + 2 {
		r := <-reports
		if r.Outcome == client.NotificationBusy {
			got++
			if !errors.Is(r.Err, ieee20305.ErrUnavailable) || r.Status != http.StatusServiceUnavailable {
				t.Errorf("busy report: %+v", r)
			}
		}
	}
	if got != busy {
		t.Errorf("%d NotificationBusy reports, want %d", got, busy)
	}
	if code := statusWithin(t, postTo(context.Background(), h, notification(t, "/edev/1/sub/1", 99, 99)), "the next notification"); code != http.StatusCreated {
		t.Errorf("next: %d, want 201", code)
	}
	if s := client.NotificationBusy.String(); s != "busy" {
		t.Errorf("NotificationBusy.String() = %q", s)
	}
}

// C2. handle may post a notification of its own subscription to the
// handler: that one is answered 503 at once, even with a request that
// never ends, and does not hold the handler.
func TestHandleMayPostToItsOwnHandler(t *testing.T) {
	var h *client.NotificationHandler
	inner := make(chan int, 1)
	h, err := client.NewNotificationHandler(func(ctx context.Context, n *ieee20305.Notification) error {
		if n.Resource.Value.(*ieee20305.DERProgram).Primacy == 1 {
			inner <- <-postTo(context.Background(), h, notification(t, n.SubscriptionURI, 2, 2))
		}
		return nil
	}, client.NotificationConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if code := statusWithin(t, postTo(context.Background(), h, notification(t, "/edev/1/sub/1", 1, 1)), "a handle that posts to its own handler"); code != http.StatusCreated {
		t.Errorf("outer: %d, want 201", code)
	}
	if code := <-inner; code != http.StatusServiceUnavailable {
		t.Errorf("inner: %d, want 503", code)
	}
	// The subscription takes notifications again.
	if code := statusWithin(t, postTo(context.Background(), h, notification(t, "/edev/1/sub/1", 3, 3)), "the next notification"); code != http.StatusCreated {
		t.Errorf("next: %d, want 201", code)
	}
}
