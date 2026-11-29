// SPDX-License-Identifier: MIT

package client_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/client"
)

// notificationBody returns a Notification of subscription sub.
func notificationBody(t *testing.T, sub string, status ieee20305.UInt8) []byte {
	t.Helper()
	n := &ieee20305.Notification{SubscriptionURI: sub, Status: status}
	n.SubscribedResource = "/edev/1/fsa"
	out, err := ieee20305.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// Each request the handler answers is reported with its outcome, its
// status and the subscription it names; a report that panics changes
// nothing.
func TestNotificationReports(t *testing.T) {
	var mu sync.Mutex
	var reports []client.NotificationReport
	refuse := errors.New("not the server")
	var handleErr error
	h, err := client.NewNotificationHandler(func(context.Context, *ieee20305.Notification) error { return handleErr }, client.NotificationConfig{
		MaxBytes: 1024,
		Authorize: func(r *http.Request) error {
			if r.Header.Get("X-Refuse") != "" {
				return refuse
			}
			return nil
		},
		OnNotification: func(r client.NotificationReport) {
			mu.Lock()
			reports = append(reports, r)
			mu.Unlock()
			if r.Subscription == "/panic" {
				panic("the observer failed")
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, method, ctype, refuse string
		body                        []byte
		handleErr                   error
		status                      int
		outcome                     client.NotificationOutcome
		sub                         string
	}{
		{"taken", http.MethodPost, "", "", notificationBody(t, "/s/1", 0), nil, http.StatusCreated, client.NotificationTaken, "/s/1"},
		{"duplicate", http.MethodPost, "", "", notificationBody(t, "/s/1", 0), nil, http.StatusCreated, client.NotificationDuplicate, "/s/1"},
		{"refused", http.MethodPost, "", "yes", notificationBody(t, "/s/1", 1), nil, http.StatusForbidden, client.NotificationRefused, ""},
		{"method", http.MethodGet, "", "", nil, nil, http.StatusMethodNotAllowed, client.NotificationMethodNotAllowed, ""},
		{"type", http.MethodPost, "text/plain", "", notificationBody(t, "/s/1", 1), nil, http.StatusUnsupportedMediaType, client.NotificationUnsupportedType, ""},
		{"large", http.MethodPost, "", "", bytes.Repeat([]byte(" "), 2048), nil, http.StatusRequestEntityTooLarge, client.NotificationTooLarge, ""},
		{"garbage", http.MethodPost, "", "", []byte("<nope"), nil, http.StatusBadRequest, client.NotificationInvalid, ""},
		{"not a notification", http.MethodPost, "", "", []byte(`<Time xmlns="urn:ieee:std:2030.5:ns"><currentTime>0</currentTime><dstEndTime>0</dstEndTime><dstOffset>0</dstOffset><dstStartTime>0</dstStartTime><quality>7</quality><tzOffset>0</tzOffset></Time>`), nil, http.StatusBadRequest, client.NotificationInvalid, ""},
		{"not taken", http.MethodPost, "", "", notificationBody(t, "/s/2", 0), errors.New("busy"), http.StatusInternalServerError, client.NotificationNotTaken, "/s/2"},
		{"report panics", http.MethodPost, "", "", notificationBody(t, "/panic", 0), nil, http.StatusCreated, client.NotificationTaken, "/panic"},
	} {
		handleErr = c.handleErr
		var rd *bytes.Reader
		if c.body != nil {
			rd = bytes.NewReader(c.body)
		} else {
			rd = bytes.NewReader(nil)
		}
		r := httptest.NewRequest(c.method, "/n", rd)
		if c.ctype != "" {
			r.Header.Set("Content-Type", c.ctype)
		}
		if c.refuse != "" {
			r.Header.Set("X-Refuse", c.refuse)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		mu.Lock()
		last := reports[len(reports)-1]
		mu.Unlock()
		if w.Code != c.status || last.Status != c.status || last.Outcome != c.outcome || last.Subscription != c.sub || last.RemoteAddr == "" {
			t.Errorf("%s: %d, report %+v", c.name, w.Code, last)
		}
		if c.outcome == client.NotificationRefused && !errors.Is(last.Err, refuse) {
			t.Errorf("%s: Err %v", c.name, last.Err)
		}
		if (c.status >= 400) != (last.Err != nil) && c.outcome != client.NotificationMethodNotAllowed {
			t.Errorf("%s: Err %v", c.name, last.Err)
		}
	}
	for o := client.NotificationTaken; o <= client.NotificationNotAnswered+1; o++ {
		if o.String() == "" {
			t.Errorf("%d has no name", o)
		}
	}
}

// failingBody is a request body whose read fails.
type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("the connection broke") }

// A body that cannot be read is answered 400, and reported invalid.
func TestNotificationBodyFails(t *testing.T) {
	var got []client.NotificationReport
	h, err := client.NewNotificationHandler(func(context.Context, *ieee20305.Notification) error { return nil }, client.NotificationConfig{
		OnNotification: func(r client.NotificationReport) { got = append(got, r) },
	})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/n", failingBody{}))
	if w.Code != http.StatusBadRequest || len(got) != 1 || got[0].Outcome != client.NotificationInvalid || got[0].Err == nil {
		t.Errorf("%d, reports %+v", w.Code, got)
	}
}

// An Authorize that allows after its request ended refuses; one that
// panics or ends its goroutine passes nothing on, and is reported as not
// answered.
func TestNotificationAuthorizeFailures(t *testing.T) {
	for _, mode := range []string{"late", "panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			handled := false
			var got []client.NotificationReport
			h, err := client.NewNotificationHandler(func(context.Context, *ieee20305.Notification) error { handled = true; return nil }, client.NotificationConfig{
				Authorize: func(r *http.Request) error {
					switch mode {
					case "panic":
						panic("the authorizer failed")
					case "goexit":
						runtime.Goexit()
					}
					<-r.Context().Done()
					return nil
				},
				OnNotification: func(r client.NotificationReport) { got = append(got, r) },
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/n", bytes.NewReader(notificationBody(t, "/s/1", 0)))
			w := httptest.NewRecorder()
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { _ = recover() }()
				h.ServeHTTP(w, r)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("ServeHTTP did not end")
			}
			if handled || len(got) != 1 {
				t.Fatalf("handled %v, reports %+v", handled, got)
			}
			want, status := client.NotificationNotAnswered, 0
			if mode == "late" {
				want, status = client.NotificationEnded, http.StatusServiceUnavailable
			}
			if got[0].Outcome != want || got[0].Status != status {
				t.Errorf("report %+v", got[0])
			}
		})
	}
}

// The notification path allocates nothing more without OnNotification:
// the same as v0.8.0, measured with go1.26.10 and go1.27.4.
func TestNotificationHandler_AllocationBudgetUnset(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	if v := runtime.Version(); !strings.HasPrefix(v, "go1.26") && !strings.HasPrefix(v, "go1.27") {
		t.Skipf("the budget is measured with go1.26 and go1.27; this is %s", v)
	}
	h, err := client.NewNotificationHandler(func(context.Context, *ieee20305.Notification) error { return nil }, client.NotificationConfig{})
	if err != nil {
		t.Fatal(err)
	}
	body := notificationBody(t, "/edev/1/sub/1", 0)
	allocs := testing.AllocsPerRun(50, func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/n", bytes.NewReader(body)))
	})
	if allocs > 123 {
		t.Errorf("%v allocations, budget 123 (%s)", allocs, runtime.Version())
	}
}

// MetricsExtensions says which optional interfaces of Metrics the client
// found: a wrapper that embeds the interface hides them.
func TestClientMetricsExtensions(t *testing.T) {
	type wrapper struct{ client.Metrics }
	for _, c := range []struct {
		m    client.Metrics
		want bool
	}{
		{nil, false},
		{client.NopMetrics{}, true},
		{wrapper{client.NopMetrics{}}, false},
	} {
		cl, err := client.New(client.Config{Server: "https://127.0.0.1:1", HTTPClient: &http.Client{}, Metrics: c.m})
		if err != nil {
			t.Fatal(err)
		}
		if got := cl.MetricsExtensions(); got.Attempt != c.want {
			t.Errorf("%T: %+v", c.m, got)
		}
	}
}
