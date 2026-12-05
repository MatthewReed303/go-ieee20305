// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
	"github.com/otfabric/go-ieee20305/schedule"
)

// Policy 1.8 requirements 2 and 4 (C1, C4, C11): Close does not wait for
// code of the application on the server's goroutines (the notifier's
// workers, the event writer and the goroutine that tells EventMetrics), and
// counts it until it returns. The tests run in a testing/synctest bubble,
// with a Transport without a network; the bubble requires every goroutine
// to have ended when the test ends.

// heldCode holds application code, once armed, on its gate, on the
// goroutines on says.
type heldCode struct {
	armed   atomic.Bool
	entered atomic.Int32
	open    chan struct{}
	on      func(uint64) bool
}

func newHeldCode(on func(uint64) bool) *heldCode {
	return &heldCode{open: make(chan struct{}), on: on}
}

// hold holds the calling goroutine until the gate opens, once armed and on
// a goroutine of on; it reports whether it held.
func (h *heldCode) hold() bool {
	if !h.armed.Load() || (h.on != nil && !h.on(0)) {
		return false
	}
	if !h.armed.CompareAndSwap(true, false) {
		return false
	}
	h.entered.Add(1)
	<-h.open
	return true
}

// anyGoroutine holds on every goroutine.
func anyGoroutine(uint64) bool { return true }

// heldTransport answers every POST 201, after holding it (ignoring its
// context); with fail set it answers 503.
type heldTransport struct {
	h    *heldCode
	fail bool
}

func (tr heldTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	tr.h.hold()
	status := http.StatusCreated
	if tr.fail {
		status = http.StatusServiceUnavailable
	}
	return &http.Response{StatusCode: status, Body: http.NoBody, Request: r}, nil
}

type heldRetry struct{ h *heldCode }

func (r heldRetry) ShouldRetry(int, error) (bool, time.Duration) {
	r.h.hold()
	return false, 0
}

type heldNotificationMetrics struct {
	NopMetrics
	h *heldCode
}

func (m heldNotificationMetrics) OnNotification(string, time.Duration, error) { m.h.hold() }

type heldEventMetrics struct {
	NopMetrics
	h *heldCode
}

func (m heldEventMetrics) OnEventTransition(string, schedule.Status, schedule.Status) { m.h.hold() }

type heldStore struct {
	Store
	h      *heldCode
	method string
}

func (s heldStore) Get(ctx context.Context, href string) (*Node, error) {
	if s.method == "Get" {
		s.h.hold()
	}
	return s.Store.Get(ctx, href)
}

func (s heldStore) Put(ctx context.Context, n *Node) error {
	if s.method == "Put" {
		s.h.hold()
	}
	return s.Store.Put(ctx, n)
}

type heldLogger struct{ h *heldCode }

func (heldLogger) Debugf(string, ...any)   {}
func (heldLogger) Infof(string, ...any)    {}
func (l heldLogger) Warnf(string, ...any)  { l.h.hold() }
func (l heldLogger) Errorf(string, ...any) {}

// abandonCase is application code that a goroutine of the server runs:
// configure holds it on h; writer says whether the status write of an event
// runs it (else the delivery of a notification).
type abandonCase struct {
	name      string
	writer    bool
	configure func(cfg *Config, h *heldCode)
}

var abandonCases = []abandonCase{
	{"NotificationClient", false, func(cfg *Config, h *heldCode) {
		cfg.NotificationClient = &http.Client{Transport: heldTransport{h: h}}
	}},
	{"NotificationURIAllowedContext", false, func(cfg *Config, h *heldCode) {
		cfg.NotificationURIAllowed = nil
		cfg.NotificationURIAllowedContext = func(context.Context, *url.URL) bool {
			h.hold()
			return true
		}
	}},
	{"NotificationURIAllowed", false, func(cfg *Config, h *heldCode) {
		cfg.NotificationURIAllowed = func(*url.URL) bool {
			h.hold()
			return true
		}
	}},
	{"NotificationRetry", false, func(cfg *Config, h *heldCode) {
		cfg.NotificationClient = &http.Client{Transport: heldTransport{h: newHeldCode(nil), fail: true}}
		cfg.NotificationRetry = heldRetry{h}
	}},
	{"NotificationMetrics", false, func(cfg *Config, h *heldCode) {
		cfg.Metrics = heldNotificationMetrics{h: h}
	}},
	{"Hooks.Get", false, func(cfg *Config, h *heldCode) {
		cfg.Hooks = map[string]Hooks{"EndDevice": {Get: func(_ context.Context, r *Request) (any, error) {
			h.hold()
			return r.Node.Value, nil
		}}}
	}},
	{"Authorizer", false, func(cfg *Config, h *heldCode) {
		cfg.Authorizer = func(context.Context, *AuthorizationRequest) error {
			h.hold()
			return nil
		}
	}},
	{"Store", false, func(cfg *Config, h *heldCode) {
		h.on = onWorker
		cfg.Store = heldStore{Store: NewMemStore(nil), h: h, method: "Get"}
	}},
	{"Logger", false, func(cfg *Config, h *heldCode) {
		h.on = onWorker
		cfg.NotificationClient = &http.Client{Transport: heldTransport{h: newHeldCode(nil), fail: true}}
		cfg.NotificationRetry = ieee20305.ExponentialBackoff{Initial: time.Second, Max: time.Second, Attempts: -1}
		cfg.Logger = heldLogger{h}
	}},
	{"Store on the event writer", true, func(cfg *Config, h *heldCode) {
		h.on = onWriter
		cfg.Store = heldStore{Store: NewMemStore(nil), h: h, method: "Put"}
	}},
	{"EventMetrics", true, func(cfg *Config, h *heldCode) {
		cfg.Metrics = heldEventMetrics{h: h}
	}},
}

// abandonServer returns a server with c's application code, and the
// function that has a goroutine of the server run it.
func abandonServer(t *testing.T, c abandonCase, h *heldCode) (*Server, func()) {
	t.Helper()
	cfg := Config{
		NotificationClient:     &http.Client{Transport: heldTransport{h: newHeldCode(nil)}},
		NotificationURIAllowed: func(*url.URL) bool { return true },
		NotificationRetry:      failures(make(chan error, 64)),
	}
	c.configure(&cfg, h)
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if c.writer {
		// The writer runs the code as the event is created: code that
		// closes the server may close it before Create returns.
		return s, func() {
			if _, err := createActiveEvent(s, 1); err != nil && !errors.Is(err, ieee20305.ErrClosed) {
				t.Fatal(err)
			}
		}
	}
	ed, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: testLFDI})
	if err != nil {
		t.Fatal(err)
	}
	doc := &ieee20305.Subscription{NotificationURI: "https://listener.example/n", Limit: 1, Level: "+S1"}
	doc.SubscribedResource = ed
	if _, err := s.Admin().Create(ctx, ed+"/sub", doc, testLFDI.String()); err != nil {
		t.Fatal(err)
	}
	return s, func() {
		n, err := s.Admin().Get(ctx, ed)
		if err != nil {
			t.Fatal(err)
		}
		n.Value.(*ieee20305.EndDevice).ChangedTime++
		if err := s.Admin().Put(ctx, n); err != nil {
			t.Fatal(err)
		}
	}
}

// activeEvent creates a DERControl whose interval has begun, which the
// event writer makes Active, with an mRID of i, and returns its href.
func activeEvent(t *testing.T, s *Server, i int) string {
	t.Helper()
	href, err := createActiveEvent(s, i)
	if err != nil {
		t.Fatal(err)
	}
	return href
}

// createActiveEvent is activeEvent, returning its error.
func createActiveEvent(s *Server, i int) (string, error) {
	ctx := context.Background()
	a := s.Admin()
	if _, err := a.Get(ctx, "/derp"); err != nil {
		if err := a.Root(ctx, "DERProgramList", "/derp", &ieee20305.DERProgramList{}); err != nil {
			return "", err
		}
	}
	prog, err := a.Create(ctx, "/derp", &ieee20305.DERProgram{}, "")
	if err != nil {
		return "", err
	}
	c := &ieee20305.DERControl{}
	c.MRID = ieee20305.MRIDType{byte(i >> 8), byte(i)}
	c.Interval = ieee20305.DateTimeInterval{Start: ieee20305.TimeType(a.Now().Add(-time.Second).Unix()), Duration: 3600}
	return a.Create(ctx, prog+"/derc", c, "")
}

// C1, C11. Each piece of application code held on a goroutine of the
// server: Close returns within its drain (closeDrainWait), counts the
// goroutine (AbandonedCallbacks), and
// once the code returns the goroutine ends, and nothing is written.
func TestCloseAbandonsHeldApplicationCode(t *testing.T) {
	for _, c := range abandonCases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				before := leakcheck.Take()
				h := newHeldCode(anyGoroutine)
				s, run := abandonServer(t, c, h)
				h.armed.Store(true)
				run()
				synctest.Wait()
				if h.entered.Load() != 1 {
					t.Fatalf("%s was entered %d times, want 1", c.name, h.entered.Load())
				}
				if n := s.AbandonedCallbacks(); n != 0 {
					t.Errorf("AbandonedCallbacks = %d before Close, want 0", n)
				}
				closed := make(chan error, 1)
				go func() { closed <- s.Close() }()
				time.Sleep(closeDrainWait)
				synctest.Wait()
				select {
				case err := <-closed:
					if err != nil {
						t.Errorf("Close = %v", err)
					}
				default:
					close(h.open)
					t.Logf("Close = %v", <-closed)
					t.Fatalf("Close waits for %s, which is held", c.name)
				}
				if n := s.AbandonedCallbacks(); n != 1 {
					t.Errorf("AbandonedCallbacks = %d while %s is held after Close, want 1", n, c.name)
				}
				onlyHeld(t, before, "(*heldCode).hold", 1)
				close(h.open)
				synctest.Wait()
				if n := s.AbandonedCallbacks(); n != 0 {
					t.Errorf("AbandonedCallbacks = %d once %s returned, want 0", n, c.name)
				}
				onlyHeld(t, before, "", 0)
				if err := s.Admin().Put(context.Background(), &Node{Href: "/after", Resource: "Time", Value: &ieee20305.Time{}}); !errors.Is(err, ieee20305.ErrClosed) {
					t.Errorf("a change after Close: %v, want ErrClosed", err)
				}
			})
		})
	}
}

// C4. Application code on a goroutine of the server that calls Close,
// directly or from a goroutine it waits for: Close returns nil, waiting
// for the code that called it no longer than its drain (closeDrainWait).
func TestCloseFromApplicationCodeOfTheServer(t *testing.T) {
	for _, c := range abandonCases {
		for _, indirect := range []bool{false, true} {
			name := c.name + "/direct"
			if indirect {
				name = c.name + "/indirect"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newHeldCode(anyGoroutine)
					close(h.open) // the code does not wait: it closes the server
					s, run := abandonServer(t, c, h)
					closedFromCode := make(chan error, 1)
					h.on = closingOn(h.on, func() {
						if indirect {
							done := make(chan error, 1)
							go func() { done <- s.Close() }()
							closedFromCode <- <-done
						} else {
							closedFromCode <- s.Close()
						}
					})
					h.armed.Store(true)
					run()
					time.Sleep(closeDrainWait)
					synctest.Wait()
					select {
					case err := <-closedFromCode:
						if err != nil {
							t.Errorf("Close = %v", err)
						}
					default:
						t.Fatalf("Close called from %s did not return", c.name)
					}
					if n := s.AbandonedCallbacks(); n != 0 {
						t.Errorf("AbandonedCallbacks = %d once %s returned, want 0", n, c.name)
					}
				})
			})
		}
	}
}

// closingOn returns an on that is on's answer, and that calls closeFn the
// first time it allows the code to be held: the code closes the server.
func closingOn(on func(uint64) bool, closeFn func()) func(uint64) bool {
	var once atomic.Bool
	return func(id uint64) bool {
		if on != nil && !on(id) {
			return false
		}
		if once.CompareAndSwap(false, true) {
			closeFn()
		}
		return true
	}
}

// C2, C3. Application code may call the server it runs for: a hook on a
// request and on a notifier worker, NotificationMetrics on a worker and
// EventMetrics read and change the store through Admin and read Stats and
// AbandonedCallbacks. A failure would block on a mutex, which a synctest
// bubble does not see as blocked: real time, with a bounded wait for the
// failure only.
func TestApplicationCodeMayCallTheServer(t *testing.T) {
	ctx := context.Background()
	const within = 10 * time.Second
	for _, where := range []string{"Hooks.Get on a request", "Hooks.Get on a worker", "NotificationMetrics", "EventMetrics"} {
		t.Run(where, func(t *testing.T) {
			var s *Server
			called := make(chan error, 4)
			useServer := func() {
				_, err := s.Admin().Get(ctx, "/dcap")
				if err == nil {
					err = s.Admin().Put(ctx, &Node{Href: "/reentrant", Resource: "Time", Value: &ieee20305.Time{}})
				}
				_ = s.Stats()
				_ = s.AbandonedCallbacks()
				called <- err
			}
			var once atomic.Bool
			first := func(onWorkerOnly bool) bool {
				if onWorkerOnly && !onWorker(0) {
					return false
				}
				return once.CompareAndSwap(false, true)
			}
			cfg := Config{
				NotificationClient:     &http.Client{Transport: heldTransport{h: newHeldCode(nil)}},
				NotificationURIAllowed: func(*url.URL) bool { return true },
			}
			switch where {
			case "Hooks.Get on a request", "Hooks.Get on a worker":
				worker := where == "Hooks.Get on a worker"
				cfg.Hooks = map[string]Hooks{"EndDevice": {Get: func(_ context.Context, r *Request) (any, error) {
					if first(worker) {
						useServer()
					}
					return r.Node.Value, nil
				}}}
			case "NotificationMetrics":
				cfg.Metrics = callingMetrics{f: func() {
					if first(false) {
						useServer()
					}
				}}
			case "EventMetrics":
				cfg.Metrics = callingMetrics{events: true, f: func() {
					if first(false) {
						useServer()
					}
				}}
			}
			var err error
			s, err = New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			ed, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: testLFDI})
			if err != nil {
				t.Fatal(err)
			}
			switch where {
			case "Hooks.Get on a request":
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ed, nil)
				if _, err := s.hooks["EndDevice"].Get(ctx, &Request{Request: req, Principal: devicePrincipal(), Node: &Node{Href: ed}}); err != nil {
					t.Fatal(err)
				}
			case "EventMetrics":
				activeEvent(t, s, 1)
			default:
				doc := &ieee20305.Subscription{NotificationURI: "https://listener.example/n", Limit: 1, Level: "+S1"}
				doc.SubscribedResource = ed
				if _, err := s.Admin().Create(ctx, ed+"/sub", doc, testLFDI.String()); err != nil {
					t.Fatal(err)
				}
				n, err := s.Admin().Get(ctx, ed)
				if err != nil {
					t.Fatal(err)
				}
				n.Value.(*ieee20305.EndDevice).ChangedTime++
				if err := s.Admin().Put(ctx, n); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case err := <-called:
				if err != nil {
					t.Errorf("the server, called from %s: %v", where, err)
				}
			case <-time.After(within):
				t.Fatalf("%s calling the server did not return within %v", where, within)
			}
		})
	}
}

// callingMetrics calls f from OnNotification, or from OnEventTransition
// when events is set.
type callingMetrics struct {
	NopMetrics
	events bool
	f      func()
}

func (m callingMetrics) OnNotification(string, time.Duration, error) {
	if !m.events {
		m.f()
	}
}

func (m callingMetrics) OnEventTransition(string, schedule.Status, schedule.Status) {
	if m.events {
		m.f()
	}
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
