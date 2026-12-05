// SPDX-License-Identifier: MIT

package client_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/client"
)

// heldMetrics holds every call of OnRequest until open is closed.
type heldMetrics struct {
	client.NopMetrics
	open  chan struct{}
	calls atomic.Int32
}

func (m *heldMetrics) OnRequest(string, string) {
	m.calls.Add(1)
	<-m.open
}

// heldDebug is a Logger whose Debug records wait until open is closed.
type heldDebug struct {
	open chan struct{}
	errorEntries
}

func (l *heldDebug) Debugf(string, ...any) { <-l.open }

// returnsWithin runs f in a synctest bubble's goroutine, and reports
// whether it returned before the goroutines of the bubble all blocked.
func returnsWithin(f func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	synctest.Wait()
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// C1, C8. Metrics and a Logger that block: the calls of the client go on,
// as they do on an agent's poll loop, and the records and calls beyond
// the observation queue (64) are dropped and counted
// (DroppedObservations). Before v0.18.0 they ran on the goroutine of the
// call, which waited for them.
func TestCallsGoOnWhileMetricsAndLoggerBlock(t *testing.T) {
	for _, held := range []string{"Metrics", "Logger"} {
		t.Run(held, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				open := make(chan struct{})
				cfg := client.Config{Server: "https://server.example", HTTPClient: &http.Client{Transport: answers{doc: timeDocument}}}
				if held == "Metrics" {
					cfg.Metrics = &heldMetrics{open: open}
				} else {
					cfg.Logger = &heldDebug{open: open}
				}
				c, err := client.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				const calls = 100
				var tm ieee20305.Time
				ok := returnsWithin(func() {
					for range calls {
						if err := c.Get(context.Background(), "/tm", &tm); err != nil {
							t.Errorf("Get: %v", err)
							return
						}
					}
				})
				dropped := c.DroppedObservations()
				close(open)
				synctest.Wait()
				if !ok {
					t.Fatalf("%d calls of Get do not return while the %s blocks", calls, held)
				}
				if dropped == 0 {
					t.Errorf("DroppedObservations = 0 after %d calls while the %s blocks, want those beyond 64", calls, held)
				}
			})
		})
	}
}

// slowPolicy is a RetryPolicy of the application that answers (no retry)
// once open is closed, or panics, or ends its goroutine.
type slowPolicy struct {
	open  chan struct{}
	how   string
	calls atomic.Int32
}

func (p *slowPolicy) ShouldRetry(int, error) (bool, time.Duration) {
	p.calls.Add(1)
	switch p.how {
	case "panic":
		panic("policy")
	case "goexit":
		runtime.Goexit()
	}
	<-p.open
	return false, 0
}

// unavailable answers every request 503.
type unavailable struct{ requests atomic.Int32 }

func (u *unavailable) RoundTrip(req *http.Request) (*http.Response, error) {
	u.requests.Add(1)
	return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// warnings keeps the Warn and Error records of a Logger.
type warnings struct {
	mu      sync.Mutex
	records []string
}

func (w *warnings) Debugf(string, ...any) {}
func (w *warnings) Infof(string, ...any)  {}
func (w *warnings) Warnf(f string, a ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.records = append(w.records, fmt.Sprintf(f, a...))
}
func (w *warnings) Errorf(f string, a ...any) { w.Warnf(f, a...) }

func (w *warnings) has(s string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, r := range w.records {
		if strings.Contains(r, s) {
			return true
		}
	}
	return false
}

// C1, C6. A RetryPolicy of the application that does not answer: the call
// waits for it one second at most, then abandons it, counted
// (AbandonedCallbacks while it runs, AbandonedTotal), and returns the
// error of the request, which is not sent again; the policy returns
// later, and AbandonedCallbacks goes back to 0. Before v0.18.0 the call
// waited for it as long as it ran.
func TestARetryPolicyThatDoesNotAnswerIsAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &slowPolicy{open: make(chan struct{})}
		u := &unavailable{}
		log := &warnings{}
		c, err := client.New(client.Config{Server: "https://server.example", HTTPClient: &http.Client{Transport: u},
			RetryPolicy: p, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		var getErr error
		var d time.Duration
		done := make(chan struct{})
		go func() {
			defer close(done)
			var tm ieee20305.Time
			getErr = c.Get(context.Background(), "/tm", &tm)
			d = time.Since(start)
		}()
		time.Sleep(time.Minute)
		synctest.Wait()
		ok := false
		select {
		case <-done:
			ok = true
		default:
		}
		if !ok {
			close(p.open)
			synctest.Wait()
			t.Fatal("Get does not return while its RetryPolicy does not answer")
		}
		if !errors.Is(getErr, ieee20305.ErrUnavailable) || d > time.Second || u.requests.Load() != 1 {
			t.Errorf("Get: %v after %v and %d requests, want ErrUnavailable within 1s and no request again", getErr, d, u.requests.Load())
		}
		if n, total := c.AbandonedCallbacks(), c.AbandonedTotal(); n != 1 || total != 1 {
			t.Errorf("AbandonedCallbacks %d, AbandonedTotal %d while the RetryPolicy runs, want 1, 1", n, total)
		}
		if !log.has("RetryPolicy.ShouldRetry has not answered") {
			t.Errorf("the abandoned RetryPolicy was not logged: %q", log.records)
		}
		close(p.open)
		synctest.Wait()
		if n, total := c.AbandonedCallbacks(), c.AbandonedTotal(); n != 0 || total != 1 {
			t.Errorf("AbandonedCallbacks %d, AbandonedTotal %d once the RetryPolicy returned, want 0, 1", n, total)
		}
	})
}

// The wait for a RetryPolicy also ends with the context of the call.
func TestARetryPolicyIsWaitedForWithinTheContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &slowPolicy{open: make(chan struct{})}
		c, err := client.New(client.Config{Server: "https://server.example", HTTPClient: &http.Client{Transport: &unavailable{}},
			RetryPolicy: p})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		var tm ieee20305.Time
		if err := c.Get(ctx, "/tm", &tm); err == nil || time.Since(start) != 100*time.Millisecond {
			t.Errorf("Get: %v after %v, want an error when its context ends", err, time.Since(start))
		}
		if c.AbandonedTotal() != 1 {
			t.Errorf("AbandonedTotal = %d, want 1", c.AbandonedTotal())
		}
		close(p.open)
		synctest.Wait()
	})
}

// C10. A RetryPolicy of the application that panics or ends its
// goroutine: the call returns the error of the request, not sent again,
// and the failure is logged. Before v0.18.0 its panic reached the caller
// of the client, and its runtime.Goexit ended the caller's goroutine.
func TestARetryPolicyThatFailsIsLogged(t *testing.T) {
	for _, how := range []string{"panic", "goexit"} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := &slowPolicy{how: how}
				u := &unavailable{}
				log := &warnings{}
				c, err := client.New(client.Config{Server: "https://server.example", HTTPClient: &http.Client{Transport: u},
					RetryPolicy: p, Logger: log})
				if err != nil {
					t.Fatal(err)
				}
				var getErr error
				var panicked any
				returned := false
				done := make(chan struct{})
				go func() {
					defer close(done)
					defer func() { panicked = recover() }()
					var tm ieee20305.Time
					getErr = c.Get(context.Background(), "/tm", &tm)
					returned = true
				}()
				<-done
				synctest.Wait()
				if !returned || panicked != nil {
					t.Fatalf("Get with a RetryPolicy that does not return normally: returned %v, panic %v", returned, panicked)
				}
				if !errors.Is(getErr, ieee20305.ErrUnavailable) || u.requests.Load() != 1 {
					t.Errorf("Get: %v after %d requests, want ErrUnavailable and no request again", getErr, u.requests.Load())
				}
				if !log.has("did not return normally") {
					t.Errorf("the failure of the RetryPolicy was not logged: %q", log.records)
				}
			})
		})
	}
}

// retryOnce is a RetryPolicy of the application that sends a request
// again once, at once.
type retryOnce struct{}

func (retryOnce) ShouldRetry(attempt int, _ error) (bool, time.Duration) { return attempt == 0, 0 }

// A RetryPolicy of the application that answers in time is followed.
func TestARetryPolicyThatAnswersIsFollowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &flaky{}
		c, err := client.New(client.Config{Server: "https://server.example", HTTPClient: &http.Client{Transport: f},
			RetryPolicy: retryOnce{}})
		if err != nil {
			t.Fatal(err)
		}
		var tm ieee20305.Time
		if err := c.Get(context.Background(), "/tm", &tm); err != nil || tm.CurrentTime != 1 || f.requests != 2 {
			t.Errorf("Get: %v, time %d after %d requests, want the request sent again", err, tm.CurrentTime, f.requests)
		}
		if c.AbandonedTotal() != 0 {
			t.Errorf("AbandonedTotal = %d, want 0", c.AbandonedTotal())
		}
	})
}

// exitingMetrics ends the goroutine of its first OnRequest.
type exitingMetrics struct {
	client.NopMetrics
	once sync.Once
}

func (m *exitingMetrics) OnRequest(string, string) { m.once.Do(runtime.Goexit) }

// C10. A Metrics method that ends its goroutine (runtime.Goexit) is
// reported, and the client and its observations go on.
func TestMetricsThatEndTheirGoroutineAreReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &warnings{}
		c, err := client.New(client.Config{Server: "https://server.example",
			HTTPClient: &http.Client{Transport: answers{doc: timeDocument}}, Metrics: &exitingMetrics{}, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		var tm ieee20305.Time
		for range 2 {
			if err := c.Get(context.Background(), "/tm", &tm); err != nil {
				t.Fatalf("Get: %v", err)
			}
			synctest.Wait()
		}
		if !log.has("did not return normally (runtime.Goexit)") {
			t.Errorf("the runtime.Goexit of the Metrics was not reported: %q", log.records)
		}
	})
}
