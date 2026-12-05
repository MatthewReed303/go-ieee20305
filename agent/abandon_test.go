// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/client"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
	"github.com/otfabric/go-ieee20305/schedule"
	"github.com/otfabric/go-ieee20305/security"
)

// Policy 1.8 requirements 2 and 4 (C1, C11): Close does not wait for code
// of the application on the agent's goroutines, and counts it until it
// returns. The tests run in a testing/synctest bubble, with the fake server
// reached through fakeTransport; the bubble requires every goroutine to
// have ended when the test ends.

// fakeTransport serves the requests of a client with the fake server,
// without a network.
type fakeTransport struct{ f *fakeServer }

func (t fakeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	if r.Body == nil {
		r.Body = http.NoBody
	}
	rec := httptest.NewRecorder()
	t.f.serve(rec, r)
	return rec.Result(), nil
}

// newBubbleAgent is newTestAgent over fakeTransport.
func newBubbleAgent(t *testing.T, f *fakeServer, cfg Config) *Agent {
	t.Helper()
	if cfg.Client == nil {
		c, err := client.New(client.Config{Server: "https://fake.example", HTTPClient: &http.Client{Transport: fakeTransport{f}}})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Client = c
	}
	var lfdi security.LFDI
	for i := range lfdi {
		lfdi[i] = byte(i + 1)
	}
	cfg.Identity = client.Identity{LFDI: lfdi, SFDI: testSFDI}
	cfg.Backoff.Initial, cfg.Backoff.Max = time.Millisecond, 5*time.Millisecond
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// gate holds application code until it is opened.
type gate struct {
	entered atomic.Int32
	open    chan struct{}
}

func newGate() *gate { return &gate{open: make(chan struct{})} }

func (g *gate) hold() {
	g.entered.Add(1)
	<-g.open
}

// closeAndCheck closes a while application code is held on gate g, and
// checks that Close returns within closeDrainWait, counts the held code, leaves no
// goroutine started since before but the held one, and that it is counted
// no more once released.
func closeAndCheck(t *testing.T, before leakcheck.Snapshot, a *Agent, g *gate, what string) {
	t.Helper()
	synctest.Wait()
	if g.entered.Load() != 1 {
		t.Fatalf("%s was entered %d times, want 1", what, g.entered.Load())
	}
	if n := a.AbandonedCallbacks(); n != 0 {
		t.Errorf("AbandonedCallbacks = %d before Close, want 0", n)
	}
	closed := make(chan struct{})
	go func() {
		a.Close()
		close(closed)
	}()
	time.Sleep(closeDrainWait)
	synctest.Wait()
	select {
	case <-closed:
	default:
		close(g.open)
		<-closed
		t.Fatalf("Close waits for %s, which is held", what)
	}
	if n := a.AbandonedCallbacks(); n != 1 {
		t.Errorf("AbandonedCallbacks = %d while %s is held after Close, want 1", n, what)
	}
	onlyHeld(t, before, "(*gate).hold", 1)
	close(g.open)
	synctest.Wait()
	if n := a.AbandonedCallbacks(); n != 0 {
		t.Errorf("AbandonedCallbacks = %d once %s returned, want 0", n, what)
	}
	onlyHeld(t, before, "", 0)
}

// onlyHeld fails t unless the goroutines started since before are n, each
// in the held code (its stack has frame): no goroutine of the library waits
// for an abandoned callback.
func onlyHeld(t *testing.T, before leakcheck.Snapshot, frame string, n int) {
	t.Helper()
	left := before.Leaked(0)
	ok := len(left) == n
	for _, g := range left {
		ok = ok && strings.Contains(g.Stack, frame)
	}
	if !ok {
		t.Errorf("want %d goroutine(s), each in %s; %s", n, frame, leakcheck.Report(left))
	}
}

// C1, C11. A handler of events, or Metrics.OnEvent, held on the event loop
// of its function set: Close returns, counts it, and once it returns its
// Response is not posted and the loop ends.
func TestCloseAbandonsAHeldHandler(t *testing.T) {
	for _, where := range []string{"handler", "Metrics.OnEvent"} {
		t.Run(where, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				before := leakcheck.Take()
				f := newFakeDocs()
				f.set("/derp/1/derc", derControls(derControl("B1", "")))
				g := newGate()
				cfg := Config{OnDERControl: func(context.Context, schedule.Transition) error { return nil }}
				if where == "handler" {
					cfg.OnDERControl = func(context.Context, schedule.Transition) error {
						g.hold()
						return nil
					}
				} else {
					cfg.Metrics = &heldMetrics{g: g}
				}
				a := newBubbleAgent(t, f, cfg)
				if err := a.Start(context.Background()); err != nil {
					t.Fatal(err)
				}
				posted := f.count("POST /rsp")
				closeAndCheck(t, before, a, g, where)
				if n := f.count("POST /rsp"); n != posted {
					t.Errorf("%d Responses posted after Close, want none", n-posted)
				}
			})
		})
	}
}

// heldMetrics holds its first OnEvent on its gate.
type heldMetrics struct {
	NopMetrics
	g    *gate
	once atomic.Bool
}

func (m *heldMetrics) OnEvent(FunctionSet, schedule.Transition) {
	if m.once.CompareAndSwap(false, true) {
		m.g.hold()
	}
}

// C1, C11. Readings held: Run, whose context ended, returns without
// waiting for it, and the metering is counted until Readings returns.
func TestRunDoesNotWaitForHeldReadings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		before := leakcheck.Take()
		f := newFakeDocs()
		f.location("POST /mup", "/mup/1")
		g := newGate()
		a := newBubbleAgent(t, f, Config{
			MirrorUsagePoint: &ieee20305.MirrorUsagePoint{},
			PostRate:         time.Millisecond,
			Readings: func(context.Context) ([]ieee20305.MirrorMeterReading, error) {
				g.hold()
				return nil, nil
			},
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		synctest.Wait()
		if g.entered.Load() != 1 {
			t.Fatalf("Readings was entered %d times, want 1", g.entered.Load())
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			t.Logf("Run = %v", err)
		default:
			close(g.open)
			t.Logf("Run = %v", <-done)
			t.Fatal("Run waits for Readings, which is held")
		}
		if n := a.AbandonedCallbacks(); n != 1 {
			t.Errorf("AbandonedCallbacks = %d while Readings is held after Run returned, want 1", n)
		}
		onlyHeld(t, before, "(*gate).hold", 1)
		posts := f.count("POST /mup/1")
		close(g.open)
		synctest.Wait()
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once Readings returned, want 0", n)
		}
		onlyHeld(t, before, "", 0)
		if n := f.count("POST /mup/1"); n != posts {
			t.Errorf("%d readings posted after Run returned, want none", n-posts)
		}
	})
}

// C11. The metering sleeps between posts as library code: Run, whose
// context ends while it sleeps, ends it, and leaves nothing running.
func TestRunEndsTheMeteringWhileItSleeps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		f.location("POST /mup", "/mup/1")
		var reads atomic.Int32
		a := newBubbleAgent(t, f, Config{
			MirrorUsagePoint: &ieee20305.MirrorUsagePoint{},
			PostRate:         time.Hour,
			Readings: func(context.Context) ([]ieee20305.MirrorMeterReading, error) {
				reads.Add(1)
				return nil, nil
			},
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		synctest.Wait()
		if n := reads.Load(); n != 1 {
			t.Fatalf("Readings called %d times before the first sleep, want 1", n)
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			t.Logf("Run = %v", err)
		default:
			t.Fatal("Run did not return once its context ended")
		}
		if n := a.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d with the metering asleep, want 0", n)
		}
		if n := reads.Load(); n != 1 {
			t.Errorf("Readings called %d times, want 1", n)
		}
	})
}

// C4. A handler that calls Close returns from it within closeDrainWait
// (Close waits that long at most for the handler to finish), and so does a
// handler that waits for a Close it started on another goroutine.
func TestCloseFromAHandlerDoesNotWaitForIt(t *testing.T) {
	for _, indirect := range []bool{false, true} {
		name := "direct"
		if indirect {
			name = "indirect"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFakeDocs()
				f.set("/derp/1/derc", derControls(derControl("B1", "")))
				var a *Agent
				returned := make(chan struct{})
				a = newBubbleAgent(t, f, Config{OnDERControl: func(context.Context, schedule.Transition) error {
					if indirect {
						done := make(chan struct{})
						go func() { a.Close(); close(done) }()
						<-done
					} else {
						a.Close()
					}
					close(returned)
					return nil
				}})
				if err := a.Start(context.Background()); err != nil {
					t.Fatal(err)
				}
				time.Sleep(closeDrainWait)
				synctest.Wait()
				select {
				case <-returned:
				default:
					t.Fatal("Close called from a handler did not return within closeDrainWait")
				}
				if n := a.AbandonedCallbacks(); n != 0 {
					t.Errorf("AbandonedCallbacks = %d once the handler returned, want 0", n)
				}
			})
		})
	}
}
