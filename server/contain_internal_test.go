// SPDX-License-Identifier: MIT

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	examples "github.com/otfabric/go-ieee20305/internal/examples/ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// containWait bounds each wait of these tests for a step of the server's
// own goroutines: a step that does not come fails the test, it is not
// retried.
const containWait = 10 * time.Second

// trip panics once, when it is armed and runs on a goroutine on says: the
// application's code that fails on one goroutine of the server only.
type trip struct {
	armed atomic.Bool
	on    atomic.Pointer[func(id uint64) bool]
}

func (p *trip) arm(on func(id uint64) bool) {
	p.on.Store(&on)
	p.armed.Store(true)
}

func (p *trip) check() {
	on := p.on.Load()
	if on != nil && (*on)(0) && p.armed.CompareAndSwap(true, false) {
		panic(errors.New("application code failed"))
	}
}

// containLog is a Logger that passes on its Error entries.
type containLog struct{ errs chan string }

func (containLog) Debugf(string, ...any) {}
func (containLog) Infof(string, ...any)  {}
func (containLog) Warnf(string, ...any)  {}
func (l containLog) Errorf(format string, args ...any) {
	select {
	case l.errs <- fmt.Sprintf(format, args...):
	default:
	}
}

// containMetrics passes on the outcome of each notification and the
// transitions of events.
type containMetrics struct {
	NopMetrics
	notified chan error
}

func (m containMetrics) OnNotification(_ string, _ time.Duration, err error) { m.notified <- err }

// trippingStore is a Store whose Get and Put trip.
type trippingStore struct {
	Store
	p       *trip
	written chan string // the hrefs Put on a goroutine p is armed for
}

func (s *trippingStore) Get(ctx context.Context, href string) (*Node, error) {
	s.p.check()
	return s.Store.Get(ctx, href)
}

func (s *trippingStore) Put(ctx context.Context, n *Node) error {
	s.p.check()
	if err := s.Store.Put(ctx, n); err != nil {
		return err
	}
	if on := s.p.on.Load(); on != nil && (*on)(0) && s.written != nil {
		s.written <- n.Href
	}
	return nil
}

type trippingCodec struct {
	ieee20305.Codec
	p *trip
}

func (c trippingCodec) Marshal(v any) ([]byte, error) {
	c.p.check()
	return c.Codec.Marshal(v)
}

type trippingRetry struct{ p *trip }

func (r trippingRetry) ShouldRetry(int, error) (bool, time.Duration) {
	r.p.check()
	return false, 0
}

type trippingTransport struct {
	http.RoundTripper
	p *trip
}

func (t trippingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.p.check()
	return t.RoundTripper.RoundTrip(r)
}

// receive returns the next value of ch, and fails the test after
// containWait.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(containWait):
		t.Fatalf("no %s within %v", what, containWait)
		panic("unreachable")
	}
}

// C10: code of the application that panics on a notifier worker (a Get
// hook, the Store, the Profile's codec, NotificationRetry, the
// NotificationClient's Transport) ends that attempt only. The failure is
// logged with its stack, counted and reported as a notification that
// failed; the subscription stays, the next change is notified, and the
// worker leaves no goroutine (TestMain).
func TestNotifierContainsApplicationPanics(t *testing.T) {
	for _, where := range []string{"hook", "store", "codec", "retry", "transport"} {
		t.Run(where, func(t *testing.T) {
			p := &trip{}
			var failing atomic.Bool
			got := make(chan string, 8)
			snk := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if failing.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				got <- string(body)
				w.WriteHeader(http.StatusCreated)
			}))
			defer snk.Close()
			client := snk.Client()
			log := containLog{errs: make(chan string, 16)}
			m := containMetrics{notified: make(chan error, 8)}
			cfg := Config{Logger: log, Metrics: m, NotificationClient: client,
				NotificationURIAllowed: func(*url.URL) bool { return true },
				NotificationRetry:      ieee20305.ExponentialBackoff{Initial: time.Millisecond, Attempts: 1, NoJitter: true}}
			switch where {
			case "hook":
				cfg.Hooks = map[string]Hooks{"EndDevice": {Get: func(_ context.Context, r *Request) (any, error) {
					p.check()
					return r.Node.Value, nil
				}}}
			case "store":
				cfg.Store = &trippingStore{Store: NewMemStore(nil), p: p}
			case "codec":
				prof := StandardProfile()
				std := prof.Codec
				prof.Codec = func(e ieee20305.Edition) ieee20305.Codec { return trippingCodec{std(e), p} }
				cfg.Profile = prof
			case "retry":
				cfg.NotificationRetry = trippingRetry{p}
			case "transport":
				c := *client
				c.Transport = trippingTransport{client.Transport, p}
				cfg.NotificationClient = &c
			}
			s, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			ctx := context.Background()
			a := s.Admin()
			ed, err := a.ProvisionDevice(ctx, DeviceSpec{LFDI: testLFDI})
			if err != nil {
				t.Fatal(err)
			}
			doc := &ieee20305.Subscription{NotificationURI: snk.URL + "/n", Limit: 1, Level: "+S1"}
			doc.SubscribedResource = ed
			sub, err := a.Create(ctx, ed+"/sub", doc, testLFDI.String())
			if err != nil {
				t.Fatal(err)
			}
			change := func(changed ieee20305.TimeType) {
				t.Helper()
				n, err := a.Get(ctx, ed)
				if err != nil {
					t.Fatal(err)
				}
				n.Value.(*ieee20305.EndDevice).ChangedTime = changed
				if err := a.Put(ctx, n); err != nil {
					t.Fatal(err)
				}
			}

			// The failing attempt.
			failing.Store(where == "retry")
			p.arm(onWorker)
			change(1)
			var ce *callback.Error
			if err := receive(t, m.notified, "failed notification"); !errors.As(err, &ce) {
				t.Fatalf("the failed attempt reported %v", err)
			}
			if entry := receive(t, log.errs, "Error entry"); !strings.Contains(entry, "did not return normally: application code failed") ||
				!strings.Contains(entry, "(*trip).check") {
				t.Errorf("logged %q", entry)
			}
			if n := s.notifier.failed.Load(); n != 1 {
				t.Errorf("counted %d failures", n)
			}
			if p.armed.Load() {
				t.Fatal("the application's code was not called on the worker")
			}

			// The subscription stays, and the next change is notified.
			failing.Store(false)
			if _, err := a.Get(ctx, sub); err != nil {
				t.Fatalf("the subscription is gone: %v", err)
			}
			change(2)
			if err := receive(t, m.notified, "notification"); err != nil {
				t.Fatalf("the next notification: %v", err)
			}
			if body := receive(t, got, "delivered notification"); !strings.Contains(body, "<changedTime>2</changedTime>") {
				t.Errorf("notified %s", body)
			}
		})
	}
}

// C10, Goexit: code of the application that calls runtime.Goexit on a
// worker is counted and reported as a notification that failed; a change
// that came during the attempt is notified at once.
func TestNotifierGoexitDuringChange(t *testing.T) {
	got := make(chan string, 8)
	snk := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got <- string(body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer snk.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	m := containMetrics{notified: make(chan error, 8)}
	cfg := Config{Logger: containLog{errs: make(chan string, 16)}, Metrics: m, NotificationClient: snk.Client(),
		NotificationURIAllowed: func(*url.URL) bool { return true }}
	var s *Server
	cfg.Hooks = map[string]Hooks{"EndDevice": {Get: func(_ context.Context, r *Request) (any, error) {
		if onWorker(0) && calls.Add(1) == 1 {
			close(entered)
			<-release
			runtime.Goexit()
		}
		return r.Node.Value, nil
	}}}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	a := s.Admin()
	ed, err := a.ProvisionDevice(ctx, DeviceSpec{LFDI: testLFDI})
	if err != nil {
		t.Fatal(err)
	}
	doc := &ieee20305.Subscription{NotificationURI: snk.URL + "/n", Limit: 1, Level: "+S1"}
	doc.SubscribedResource = ed
	if _, err := a.Create(ctx, ed+"/sub", doc, testLFDI.String()); err != nil {
		t.Fatal(err)
	}
	change := func(changed ieee20305.TimeType) {
		t.Helper()
		n, err := a.Get(ctx, ed)
		if err != nil {
			t.Fatal(err)
		}
		n.Value.(*ieee20305.EndDevice).ChangedTime = changed
		if err := a.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
	}
	change(1)
	receive(t, entered, "hook call on the worker")
	change(2) // during the attempt
	close(release)
	if err := receive(t, m.notified, "failed notification"); err == nil {
		t.Fatal("the attempt that ended its goroutine reported no failure")
	}
	if err := receive(t, m.notified, "notification"); err != nil {
		t.Fatalf("the change during the attempt: %v", err)
	}
	if body := receive(t, got, "delivered notification"); !strings.Contains(body, "<changedTime>2</changedTime>") {
		t.Errorf("notified %s", body)
	}
	if n := s.notifier.failed.Load(); n != 1 {
		t.Errorf("counted %d failures", n)
	}
}

// C10: code of the application that panics on the event-status writer
// (the Store) is stopped there, logged and counted, and the writer goes on
// with the next transition; that status is left unwritten. The Profile is
// not called on the writer: EventMetrics is told of a transition, with the
// element name of its event, after the write, on a goroutine of its own
// (TestEventObserverContainsApplicationCode).
func TestEventWriterContainsApplicationPanics(t *testing.T) {
	for _, where := range []string{"store"} {
		t.Run(where, func(t *testing.T) {
			p := &trip{}
			st := &trippingStore{Store: NewMemStore(nil), p: p, written: make(chan string, 8)}
			log := containLog{errs: make(chan string, 16)}
			cfg := Config{Store: st, Logger: log, Metrics: NopMetrics{}}
			s, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			ctx := context.Background()
			a := s.Admin()
			if err := a.Root(ctx, "DERProgramList", "/derp", &ieee20305.DERProgramList{}); err != nil {
				t.Fatal(err)
			}
			prog, err := a.Create(ctx, "/derp", examples.DERProgram(0), "")
			if err != nil {
				t.Fatal(err)
			}
			p.arm(onWriter)
			event := func(mrid byte) string {
				t.Helper()
				c := examples.DERControl(0)
				c.MRID = ieee20305.MRIDType{mrid}
				c.Interval = ieee20305.DateTimeInterval{Start: ieee20305.TimeType(time.Now().Add(-time.Second).Unix()), Duration: 3600}
				c.EventStatus = ieee20305.EventStatus{}
				c.RandomizeStart, c.RandomizeDuration = nil, nil
				href, err := a.Create(ctx, prog+"/derc", c, "")
				if err != nil {
					t.Fatal(err)
				}
				return href
			}
			first := event(1)
			if entry := receive(t, log.errs, "Error entry"); !strings.Contains(entry, "the status write of event "+first+" did not return normally") {
				t.Errorf("logged %q", entry)
			}
			if n := s.events.failed.Load(); n != 1 {
				t.Errorf("counted %d failures", n)
			}
			// The writer goes on.
			second := event(2)
			if href := receive(t, st.written, "status write"); href != second {
				t.Errorf("wrote %s, want %s", href, second)
			}
			n, err := a.Get(ctx, second)
			if err != nil || n.Value.(*ieee20305.DERControl).EventStatus.CurrentStatus != ieee20305.UInt8(schedule.Active) {
				t.Errorf("the next event: %v", err)
			}
		})
	}
}

// onWorker and onWriter report whether the calling goroutine is a worker of
// the notifier, or the writer of the status of events: whether its stack
// holds their function. The id is not used.
func onWorker(uint64) bool { return onStack("server.(*notifier).work") }

func onWriter(uint64) bool { return onStack("server.(*events).writeOne") }

func onStack(fn string) bool {
	buf := make([]byte, 1<<16)
	return bytes.Contains(buf[:runtime.Stack(buf, false)], []byte(fn))
}
