// SPDX-License-Identifier: MIT

package client_test

import (
	"bytes"
	"context"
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

// C1. While handle runs for a notification of a subscription, another of
// the same subscription waits for its turn only as long as its request:
// once that ends it is answered 503 (NotificationEnded). A notification of
// another subscription is handled meanwhile.
func TestNotificationWaitsForItsTurnWithinItsRequest(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var outcomes []client.NotificationOutcome
	reports := make(chan client.NotificationReport, 8)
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
	ctx, cancel := context.WithCancel(context.Background())
	waiting := postTo(ctx, h, notification(t, "/edev/1/sub/1", 2, 2))
	other := postTo(context.Background(), h, notification(t, "/edev/1/sub/2", 1, 1))
	if code := statusWithin(t, other, "a notification of another subscription"); code != http.StatusCreated {
		t.Errorf("another subscription: %d, want 201", code)
	}
	cancel()
	code := statusWithin(t, waiting, "a notification whose request ended while it waited for its turn")
	close(release)
	if code != http.StatusServiceUnavailable {
		t.Errorf("the waiting notification: %d, want 503", code)
	}
	if code := statusWithin(t, first, "the first notification"); code != http.StatusCreated {
		t.Errorf("the first notification: %d, want 201", code)
	}
	for range 3 {
		outcomes = append(outcomes, (<-reports).Outcome)
	}
	ended := 0
	for _, o := range outcomes {
		if o == client.NotificationEnded {
			ended++
		}
	}
	if ended != 1 {
		t.Errorf("outcomes %v, want one NotificationEnded", outcomes)
	}
}

// C2. handle may post a notification of its own subscription to the
// handler: that one waits for its turn within its request, and does not
// hold the handler for good.
func TestHandleMayPostToItsOwnHandler(t *testing.T) {
	var h *client.NotificationHandler
	inner := make(chan int, 1)
	h, err := client.NewNotificationHandler(func(ctx context.Context, n *ieee20305.Notification) error {
		if n.Resource.Value.(*ieee20305.DERProgram).Primacy == 1 {
			ictx, cancel := context.WithCancel(ctx)
			cancel() // its request ends at once: it does not get the turn
			inner <- <-postTo(ictx, h, notification(t, n.SubscriptionURI, 2, 2))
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
