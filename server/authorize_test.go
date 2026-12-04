// SPDX-License-Identifier: MIT

package server_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	examples "github.com/otfabric/go-ieee20305/internal/examples/ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
	"github.com/otfabric/go-ieee20305/security"
	"github.com/otfabric/go-ieee20305/server"
)

// recorder keeps the facts a server reports.
type recorder struct {
	mu        sync.Mutex
	decisions []server.AuthorizationDecision
	reports   []server.RequestReport
}

func (r *recorder) decision(d server.AuthorizationDecision) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.decisions = append(r.decisions, d)
}

func (r *recorder) report(rep server.RequestReport) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reports = append(r.reports, rep)
}

func (r *recorder) lastReport(t *testing.T) server.RequestReport {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.reports) == 0 {
		t.Fatal("no RequestReport")
	}
	return r.reports[len(r.reports)-1]
}

func (r *recorder) lastDecision(t *testing.T) server.AuthorizationDecision {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.decisions) == 0 {
		t.Fatal("no AuthorizationDecision")
	}
	return r.decisions[len(r.decisions)-1]
}

// snapshot returns every node of the store of h, encoded, by href.
func snapshot(t *testing.T, h *harness) map[string]string {
	t.Helper()
	ctx := context.Background()
	hrefs, err := h.srv.Store().Hrefs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, href := range hrefs {
		n, err := h.srv.Store().Get(ctx, href)
		if err != nil {
			t.Fatal(err)
		}
		var doc []byte
		if n.Value != nil {
			if doc, err = ieee20305.Marshal(n.Value); err != nil {
				doc = []byte(fmt.Sprintf("%#v", n.Value))
			}
		}
		out[href] = fmt.Sprintf("%s|%s|%s|%s|%v", n.Resource, n.Owner, n.Parent, doc, n.Modified.UnixNano())
	}
	return out
}

func sameSnapshot(t *testing.T, before, after map[string]string) {
	t.Helper()
	var changed []string
	for k, v := range before {
		if after[k] != v {
			changed = append(changed, k)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			changed = append(changed, k+" (new)")
		}
	}
	sort.Strings(changed)
	if len(changed) > 0 {
		t.Errorf("the store changed: %v", changed)
	}
}

// requestBody returns a valid document of the element name, for a request
// of edition e, adjusted as the conformance test does.
func requestBody(t *testing.T, name string, e ieee20305.Edition) []byte {
	t.Helper()
	v := examples.Element(name, 1)
	if v == nil {
		t.Fatalf("no example of %s", name)
	}
	if sub, ok := v.(*ieee20305.Subscription); ok {
		sub.SubscribedResource, sub.NotificationURI, sub.Encoding = "/edev", "https://127.0.0.1:1/ntfy", 0
	}
	if m, ok := v.(*ieee20305.MirrorUsagePoint); ok {
		m.DeviceLFDI = make(ieee20305.HexBinary160, 20)
	}
	if r, ok := v.(*ieee20305.Response); ok {
		r.EndDeviceLFDI = make(ieee20305.HexBinary160, 20)
	}
	if ed, ok := v.(*ieee20305.EndDevice); ok {
		l := security.LFDI{0x2a, byte(e)}
		lfdi := ieee20305.HexBinary160(l[:])
		ed.LFDI, ed.SFDI = &lfdi, ieee20305.SFDIType(l.SFDI())
	}
	out, err := ieee20305.MarshalEdition(v, e)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// An Authorizer that refuses everything: every request of every method to
// every resource of the WADL, by an operator who may do everything, the
// built-in function sets included (registration, subscriptions, Responses,
// mirrors, flow reservations), changes nothing, calls no hook, no
// FlowPolicy and no OnResponse, and each request the server would handle
// is asked once and answered 403.
func TestAuthorizer_RefuseAllSweep(t *testing.T) {
	for _, edition := range []ieee20305.Edition{ieee20305.Edition2023, ieee20305.Edition2018} {
		t.Run(edition.String(), func(t *testing.T) {
			var asked, effects atomic.Int64
			rec := &recorder{}
			hooks := map[string]server.Hooks{}
			for _, spec := range ieee20305.Resources {
				hooks[spec.ID] = server.Hooks{
					Get:    func(context.Context, *server.Request) (any, error) { effects.Add(1); return nil, errors.New("hook") },
					Create: func(context.Context, *server.Request) (string, error) { effects.Add(1); return "", errors.New("hook") },
					Update: func(context.Context, *server.Request) error { effects.Add(1); return errors.New("hook") },
					Delete: func(context.Context, *server.Request) error { effects.Add(1); return errors.New("hook") },
				}
			}
			cfg := server.Config{DefaultEdition: edition, InBandRegistration: true,
				Authorizer: func(context.Context, *server.AuthorizationRequest) error {
					asked.Add(1)
					return errors.New("refused by the sweep")
				},
				OnAuthorization: rec.decision, OnRequestDone: rec.report,
				OnResponse: func(context.Context, string, any) { effects.Add(1) },
				FlowPolicy: func(context.Context, string, *ieee20305.FlowReservationRequest) (*ieee20305.FlowReservationResponse, error) {
					effects.Add(1)
					return nil, nil
				},
			}
			h := newHarness(t, cfg, "dev")
			seedAll(t, h, h.lfdi("dev"))
			op, err := security.ParseLFDI(h.lfdi("dev"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.srv.Admin().ProvisionDevice(context.Background(), server.DeviceSpec{LFDI: op, Role: server.RoleOperator, Edition: edition}); err != nil {
				t.Fatal(err)
			}
			// The hooks of the sweep replace the built-in ones: test both.
			for _, withHooks := range []bool{false, true} {
				hh := h
				if withHooks {
					c := cfg
					c.Hooks = hooks
					hh = newHarness(t, c, "dev")
					seedAll(t, hh, hh.lfdi("dev"))
					if _, err := hh.srv.Admin().ProvisionDevice(context.Background(), server.DeviceSpec{LFDI: op, Role: server.RoleOperator, Edition: edition}); err != nil {
						t.Fatal(err)
					}
				}
				before := snapshot(t, hh)
				asked.Store(0)
				rec.mu.Lock()
				rec.reports, rec.decisions = nil, nil
				rec.mu.Unlock()
				requests := 0
				for _, spec := range distinct() {
					p := samplePath(spec.SamplePath)
					for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPost, http.MethodDelete} {
						var body []byte
						for _, m := range spec.Methods {
							if m.Method == method && m.Request != "" {
								body = requestBody(t, m.Request, edition)
							}
						}
						if body == nil && (method == http.MethodPut || method == http.MethodPost) {
							body = requestBody(t, "DeviceCapability", edition)
						}
						status, _, _ := hh.do(t, "dev", method, p, body)
						requests++
						if status < 400 {
							t.Errorf("%s %s: %d", method, p, status)
						}
					}
				}
				sameSnapshot(t, before, snapshot(t, hh))
				if n := effects.Load(); n != 0 {
					t.Errorf("%d hooks, FlowPolicies or OnResponses ran", n)
				}
				rec.mu.Lock()
				refused := 0
				for _, rep := range rec.reports {
					switch rep.Outcome {
					case server.OutcomeRefused:
						refused++
						if rep.Status != http.StatusForbidden {
							t.Errorf("%s %s refused with %d", rep.Method, rep.Path, rep.Status)
						}
					case server.OutcomeNotFound, server.OutcomeMethodNotAllowed, server.OutcomeInvalid:
					default:
						t.Errorf("%s %s: %v %d", rep.Method, rep.Path, rep.Outcome, rep.Status)
					}
				}
				if len(rec.reports) != requests || int64(refused) != asked.Load() || len(rec.decisions) != refused {
					t.Errorf("%d requests, %d reports, %d refused, asked %d times, %d decisions", requests, len(rec.reports), refused, asked.Load(), len(rec.decisions))
				}
				if refused < 100 {
					t.Errorf("only %d requests reached the Authorizer", refused)
				}
				t.Logf("hooks %v: %d requests, %d refused by the Authorizer, %d answered by the server's own checks", withHooks, requests, refused, requests-refused)
				rec.mu.Unlock()
			}
		})
	}
}

// The error of an Authorizer selects the answer; the request has no
// effect; the decision and the report carry the same ID.
func TestAuthorizer_Refusals(t *testing.T) {
	var answer error
	var mu sync.Mutex
	rec := &recorder{}
	h := newHarness(t, server.Config{
		Authorizer: func(_ context.Context, r *server.AuthorizationRequest) error {
			mu.Lock()
			defer mu.Unlock()
			if r.Method == http.MethodGet {
				return nil
			}
			return answer
		},
		OnAuthorization: rec.decision, OnRequestDone: rec.report,
	}, "dev")
	ctx := context.Background()
	ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
	if err != nil {
		t.Fatal(err)
	}
	before, err := h.srv.Admin().Get(ctx, ed+"/dstat")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		err    error
		status int
	}{
		{errors.New("no"), http.StatusForbidden},
		{ieee20305.ErrForbidden, http.StatusForbidden},
		{fmt.Errorf("hidden: %w", ieee20305.ErrNotFound), http.StatusNotFound},
		{ieee20305.ErrUnauthorized, http.StatusUnauthorized},
		{ieee20305.ErrInvalid, http.StatusBadRequest},
		{ieee20305.ErrBadRequest, http.StatusBadRequest},
		{ieee20305.ErrConflict, http.StatusConflict},
		{ieee20305.ErrUnavailable, http.StatusServiceUnavailable},
		{ieee20305.ErrServer, http.StatusInternalServerError},
		{&server.HTTPError{Status: http.StatusTeapot}, http.StatusTeapot},
		{&server.HTTPError{Status: http.StatusOK}, http.StatusForbidden},
		{&server.HTTPError{}, http.StatusForbidden},
	} {
		mu.Lock()
		answer = c.err
		mu.Unlock()
		status, _, body := h.do(t, "dev", http.MethodPut, ed+"/dstat", marshal(t, examples.DeviceStatus(1)))
		if status != c.status {
			t.Errorf("%v: %d, want %d", c.err, status, c.status)
		}
		if bytes.Contains(body, []byte(c.err.Error())) && c.err.Error() != "" {
			t.Errorf("%v: the error text was sent: %s", c.err, body)
		}
		d, rep := rec.lastDecision(t), rec.lastReport(t)
		if d.Outcome != server.DecisionRefused || d.Status != c.status || !errors.Is(d.Err, c.err) || d.ID == 0 || d.ID != rep.ID {
			t.Errorf("%v: decision %+v, report ID %d", c.err, d, rep.ID)
		}
		if rep.Outcome != server.OutcomeRefused || rep.Status != c.status || !rep.Identified || rep.LFDI != h.id("dev") || rep.Resource != "DeviceStatus" {
			t.Errorf("%v: report %+v", c.err, rep)
		}
		if d.LFDI != h.id("dev") || d.Method != http.MethodPut || d.Href != ed+"/dstat" || d.Resource != "DeviceStatus" {
			t.Errorf("%v: decision %+v", c.err, d)
		}
	}
	after, err := h.srv.Admin().Get(ctx, ed+"/dstat")
	if err != nil || !after.Modified.Equal(before.Modified) {
		t.Errorf("a refused PUT changed the DeviceStatus: %v", err)
	}
	// Allowed: decided, then handled.
	if status, _, _ := h.do(t, "dev", http.MethodGet, ed, nil); status != http.StatusOK {
		t.Errorf("GET: %d", status)
	}
	if d := rec.lastDecision(t); d.Outcome != server.DecisionAllowed || d.Status != 0 || d.Err != nil {
		t.Errorf("allowed: %+v", d)
	}
}

// An Authorizer that allows widens nothing: a device still changes only
// its own resources. It is not asked about what the server refuses first.
func TestAuthorizer_Supplemental(t *testing.T) {
	var asked atomic.Int64
	h := newHarness(t, server.Config{Authorizer: func(context.Context, *server.AuthorizationRequest) error {
		asked.Add(1)
		return nil
	}}, "a", "b")
	ctx := context.Background()
	edA, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("a")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("b")}); err != nil {
		t.Fatal(err)
	}
	if status, _, _ := h.do(t, "b", http.MethodPut, edA+"/dstat", marshal(t, examples.DeviceStatus(1))); status != http.StatusNotFound {
		t.Errorf("a PUT of another device's DeviceStatus: %d", status)
	}
	if status, _, _ := h.do(t, "b", http.MethodDelete, "/dcap", nil); status != http.StatusMethodNotAllowed {
		t.Errorf("DELETE /dcap: %d", status)
	}
	if status, _, _ := h.do(t, "", http.MethodGet, "/dcap", nil); status != http.StatusForbidden {
		t.Errorf("without a certificate: %d", status)
	}
	if status, _, _ := h.do(t, "b", http.MethodPut, edA, []byte("<nope")); status != http.StatusNotFound {
		t.Errorf("an invalid PUT of another device's EndDevice: %d", status)
	}
	if n := asked.Load(); n != 0 {
		t.Errorf("the Authorizer was asked %d times about requests the server refuses itself", n)
	}
}

// What an Authorizer gets is a description: changing it changes nothing.
func TestAuthorizer_RequestIsACopy(t *testing.T) {
	h := newHarness(t, server.Config{Authorizer: func(_ context.Context, r *server.AuthorizationRequest) error {
		if ds, ok := r.Doc.(*ieee20305.DeviceStatus); ok {
			ds.ChangedTime = 42
		}
		r.Href, r.Principal.Role, r.Owner = "/dcap", server.RoleOperator, ""
		return nil
	}}, "dev")
	ctx := context.Background()
	ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
	if err != nil {
		t.Fatal(err)
	}
	ds := examples.DeviceStatus(1)
	ds.ChangedTime = 7
	if status, _, _ := h.do(t, "dev", http.MethodPut, ed+"/dstat", marshal(t, ds)); status != http.StatusNoContent {
		t.Fatalf("PUT: %d", status)
	}
	n, err := h.srv.Admin().Get(ctx, ed+"/dstat")
	if err != nil || n.Value.(*ieee20305.DeviceStatus).ChangedTime != 7 || n.Owner != h.lfdi("dev") {
		t.Errorf("the stored DeviceStatus is what the Authorizer changed: %v", err)
	}
	if _, err := h.srv.Admin().Get(ctx, "/dcap"); err != nil {
		t.Error(err)
	}
}

// An Authorizer that panics, or ends its goroutine, refuses: no effect,
// the connection is released, the next request is served, and the facts
// say what happened.
func TestAuthorizer_PanicAndGoexit(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			rec := &recorder{}
			var fail atomic.Bool
			fail.Store(true)
			m := &statusMetrics{}
			h := newHarness(t, server.Config{Metrics: m, OnAuthorization: rec.decision, OnRequestDone: rec.report,
				Authorizer: func(context.Context, *server.AuthorizationRequest) error {
					if fail.Load() {
						if mode == "panic" {
							panic("the authorizer failed")
						}
						runtime.Goexit()
					}
					return nil
				}}, "dev")
			h.http.Config.ErrorLog = quietLog
			ctx := context.Background()
			ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
			if err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, h)
			req, _ := http.NewRequest(http.MethodPut, h.http.URL+ed+"/dstat", bytes.NewReader(marshal(t, examples.DeviceStatus(1))))
			req.Header.Set("X-Test-Device", "dev")
			req.Header.Set("Content-Type", server.MediaType)
			resp, err := http.DefaultClient.Do(req)
			switch mode {
			case "panic":
				if err != nil || resp.StatusCode != http.StatusInternalServerError {
					t.Errorf("PUT: %v %v", resp, err)
				}
			case "goexit":
				if err == nil {
					t.Errorf("PUT answered %d", resp.StatusCode)
				}
			}
			if resp != nil {
				_ = resp.Body.Close()
			}
			sameSnapshot(t, before, snapshot(t, h))
			waitFor(t, func() bool { rec.mu.Lock(); defer rec.mu.Unlock(); return len(rec.reports) == 1 })
			if d := rec.lastDecision(t); d.Outcome != server.DecisionFailed || d.Err == nil {
				t.Errorf("decision %+v", d)
			}
			rep := rec.lastReport(t)
			want := server.OutcomeRefused
			wantStatus := http.StatusInternalServerError
			if mode == "goexit" {
				want, wantStatus = server.OutcomeNotAnswered, 0
			}
			if rep.Outcome != want || rep.Status != wantStatus {
				t.Errorf("report %v %d, want %v %d", rep.Outcome, rep.Status, want, wantStatus)
			}
			if got := m.statuses(); len(got) != 1 || got[0] != wantStatus {
				t.Errorf("Metrics.OnResponse statuses %v, want [%d]", got, wantStatus)
			}
			fail.Store(false)
			if status, _, _ := h.do(t, "dev", http.MethodGet, ed, nil); status != http.StatusOK {
				t.Errorf("the next request: %d", status)
			}
		})
	}
}

// A decision that allows after Close, or after the request ended, refuses:
// the request has no effect.
func TestAuthorizer_LateDecision(t *testing.T) {
	for _, end := range []string{"close", "client leaves"} {
		t.Run(end, func(t *testing.T) {
			rec := &recorder{}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			h := newHarness(t, server.Config{OnAuthorization: rec.decision, OnRequestDone: rec.report,
				Authorizer: func(ctx context.Context, r *server.AuthorizationRequest) error {
					if r.Method != http.MethodPut {
						return nil
					}
					once.Do(func() { close(entered) })
					if end == "client leaves" {
						<-ctx.Done()
					} else {
						<-release
					}
					return nil
				}}, "dev")
			ctx := context.Background()
			ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
			if err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, h)
			rctx, cancel := context.WithCancel(ctx)
			defer cancel()
			req, _ := http.NewRequestWithContext(rctx, http.MethodPut, h.http.URL+ed+"/dstat", bytes.NewReader(marshal(t, examples.DeviceStatus(1))))
			req.Header.Set("X-Test-Device", "dev")
			req.Header.Set("Content-Type", server.MediaType)
			done := make(chan *http.Response, 1)
			go func() {
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					done <- nil
					return
				}
				_ = resp.Body.Close()
				done <- resp
			}()
			<-entered
			// While it blocks, nothing is granted.
			sameSnapshot(t, before, snapshot(t, h))
			if end == "close" {
				_ = h.srv.Close()
				close(release)
				if resp := <-done; resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
					t.Errorf("PUT allowed after Close: %v", resp)
				}
			} else {
				cancel()
				<-done
			}
			waitFor(t, func() bool { rec.mu.Lock(); defer rec.mu.Unlock(); return len(rec.reports) == 1 })
			d := rec.lastDecision(t)
			if d.Outcome != server.DecisionEnded || !errors.Is(d.Err, server.ErrDecisionEnded) || d.Status != http.StatusServiceUnavailable {
				t.Errorf("decision %+v", d)
			}
			if rep := rec.lastReport(t); rep.Outcome != server.OutcomeDecisionEnded || rep.Status != http.StatusServiceUnavailable || !errors.Is(rep.Err, server.ErrDecisionEnded) {
				t.Errorf("report %+v", rep)
			}
			sameSnapshot(t, before, snapshot(t, h))
		})
	}
}

// A decision that blocks holds its request alone: others are served.
func TestAuthorizer_BlockingHoldsItsRequest(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	h := newHarness(t, server.Config{Authorizer: func(ctx context.Context, r *server.AuthorizationRequest) error {
		if r.Href == "/tm" {
			close(entered)
			<-release
		}
		return nil
	}}, "dev")
	done := make(chan int, 1)
	go func() {
		status, _, _ := h.do(t, "dev", http.MethodGet, "/tm", nil)
		done <- status
	}()
	<-entered
	if status, _, _ := h.do(t, "dev", http.MethodGet, "/dcap", nil); status != http.StatusOK {
		t.Errorf("another request while a decision blocks: %d", status)
	}
	select {
	case status := <-done:
		t.Fatalf("answered %d before the decision", status)
	default:
	}
	close(release)
	if status := <-done; status != http.StatusOK {
		t.Errorf("after the decision: %d", status)
	}
}

// An observation of decisions without a decision point is a configuration
// error, not one that never reports.
func TestOnAuthorizationNeedsAuthorizer(t *testing.T) {
	if _, err := server.New(server.Config{OnAuthorization: func(server.AuthorizationDecision) {}}); !errors.Is(err, ieee20305.ErrConfiguration) {
		t.Errorf("New: %v", err)
	}
}

// The notifications of a subscription are decided as reads of their
// resource by the subscription's owner: a refusal cancels the
// subscription, and the cancellation carries no resource.
func TestAuthorizer_Notifications(t *testing.T) {
	snk := newSink(t, http.StatusCreated)
	rec := &recorder{}
	var refuse atomic.Bool
	cfg := notifyConfig(snk)
	cfg.OnAuthorization = rec.decision
	cfg.Authorizer = func(ctx context.Context, r *server.AuthorizationRequest) error {
		if r.Subscription != "" && refuse.Load() {
			return errors.New("the device may no longer read it")
		}
		return nil
	}
	h := newHarness(t, cfg, "dev")
	ctx := context.Background()
	ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
	if err != nil {
		t.Fatal(err)
	}
	status, hdr, _ := h.do(t, "dev", http.MethodPost, ed+"/sub", marshal(t, subscription(ed+"/fsa", snk.URL+"/n")))
	if status != http.StatusCreated {
		t.Fatalf("POST: %d", status)
	}
	sub := hdr.Get("Location")
	if _, err := h.srv.Admin().AssignFSA(ctx, h.id("dev"), examples.FunctionSetAssignments(0)); err != nil {
		t.Fatal(err)
	}
	// A Create changes the list's node and its members: the worker may
	// take the first change before the second comes, and notify twice.
	waitFor(t, func() bool { return len(snk.received()) >= 1 })
	refuse.Store(true)
	if _, err := h.srv.Admin().AssignFSA(ctx, h.id("dev"), examples.FunctionSetAssignments(1)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, gone(h, sub))
	got := snk.received()
	last := got[len(got)-1]
	n, err := ieee20305.Decode([]byte(last))
	note, ok := n.(*ieee20305.Notification)
	if err != nil || !ok || note.Status != server.NotificationCancelled || note.Resource != nil {
		t.Errorf("the notification after a refusal: %v %s", err, last)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	var refused *server.AuthorizationDecision
	for i, d := range rec.decisions {
		if d.Subscription == sub && d.Outcome == server.DecisionRefused {
			refused = &rec.decisions[i]
		}
	}
	if refused == nil || refused.ID != 0 || refused.Method != http.MethodGet || refused.Href != ed+"/fsa" || refused.LFDI != h.id("dev") || refused.Status != 0 {
		t.Errorf("no decision of the refused notification: %+v", rec.decisions)
	}
}

// statusMetrics keeps the statuses of OnResponse.
type statusMetrics struct {
	server.NopMetrics
	mu  sync.Mutex
	got []int
}

func (m *statusMetrics) OnResponse(_, _ string, status int, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.got = append(m.got, status)
}

func (m *statusMetrics) statuses() []int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]int(nil), m.got...)
}

// A request whose hook panics or ends its goroutine is answered by no one:
// Metrics.OnResponse says status 0, not 200, and the report says it was
// not answered.
func TestStatusOfAbnormalHandling(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			m := &statusMetrics{}
			rec := &recorder{}
			h := newHarness(t, server.Config{Metrics: m, OnRequestDone: rec.report, Hooks: map[string]server.Hooks{
				"Time": {Get: func(context.Context, *server.Request) (any, error) {
					if mode == "panic" {
						panic("the hook failed")
					}
					runtime.Goexit()
					return nil, nil
				}},
			}}, "dev")
			h.http.Config.ErrorLog = quietLog
			req, _ := http.NewRequest(http.MethodGet, h.http.URL+"/tm", nil)
			req.Header.Set("X-Test-Device", "dev")
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_ = resp.Body.Close()
				t.Errorf("answered %d", resp.StatusCode)
			}
			waitFor(t, func() bool { return len(m.statuses()) == 1 })
			if got := m.statuses(); got[0] != 0 {
				t.Errorf("OnResponse status %d, want 0", got[0])
			}
			if rep := rec.lastReport(t); rep.Outcome != server.OutcomeNotAnswered || rep.Status != 0 || rep.Resource != "Time" {
				t.Errorf("report %+v", rep)
			}
		})
	}
}

// The facts of the requests of a server, each with the key of its request
// and the outcome of its answer; a report that panics changes nothing.
func TestRequestReports(t *testing.T) {
	rec := &recorder{}
	var panicking atomic.Bool
	cfg := server.Config{MaxRequestBytes: 64, MaxDeviceResources: 1, NotificationClient: &http.Client{},
		OnRequestDone: func(r server.RequestReport) {
			rec.report(r)
			if panicking.Load() {
				panic("the observer failed")
			}
		}}
	h := newHarness(t, cfg, "dev")
	ctx := context.Background()
	ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		device, method, path string
		body                 []byte
		status               int
		outcome              server.RequestOutcome
	}{
		{"dev", http.MethodGet, "/dcap", nil, http.StatusOK, server.OutcomeAnswered},
		{"", http.MethodGet, "/dcap", nil, http.StatusForbidden, server.OutcomeNoCertificate},
		{"dev", http.MethodGet, "/nope", nil, http.StatusNotFound, server.OutcomeNotFound},
		{"dev", http.MethodDelete, "/dcap", nil, http.StatusMethodNotAllowed, server.OutcomeMethodNotAllowed},
		{"dev", http.MethodPut, ed + "/dstat", []byte("<x"), http.StatusBadRequest, server.OutcomeInvalid},
		{"dev", http.MethodPut, ed + "/dstat", bytes.Repeat([]byte(" "), 100), http.StatusRequestEntityTooLarge, server.OutcomeTooLarge},
		{"dev", http.MethodPost, ed + "/lel", marshal(t, examples.LogEvent(1)), http.StatusRequestEntityTooLarge, server.OutcomeTooLarge},
	} {
		status, _, _ := h.do(t, c.device, c.method, c.path, c.body)
		rep := rec.lastReport(t)
		if status != c.status || rep.Status != c.status || rep.Outcome != c.outcome {
			t.Errorf("%s %s: %d, report %d %v, want %d %v", c.method, c.path, status, rep.Status, rep.Outcome, c.status, c.outcome)
		}
		if rep.Identified != (c.device != "") || (rep.Identified && rep.LFDI != h.id("dev")) || rep.Method != c.method || rep.Path != c.path || rep.RemoteAddr == "" {
			t.Errorf("%s %s: report %+v", c.method, c.path, rep)
		}
		if (rep.Status >= 400) != (rep.Err != nil) {
			t.Errorf("%s %s: Err %v", c.method, c.path, rep.Err)
		}
	}
	// Limits and the notification guard, with a server of large bodies.
	rec2 := &recorder{}
	h2 := newHarness(t, server.Config{MaxDeviceResources: 1, NotificationClient: &http.Client{}, OnRequestDone: rec2.report}, "dev")
	ed2, err := h2.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h2.id("dev")})
	if err != nil {
		t.Fatal(err)
	}
	if status, _, _ := h2.do(t, "dev", http.MethodPost, ed2+"/lel", marshal(t, examples.LogEvent(1))); status != http.StatusForbidden {
		t.Errorf("POST beyond MaxDeviceResources: %d", status)
	}
	if rep := rec2.lastReport(t); rep.Outcome != server.OutcomeResourceLimit || rep.Resource != "LogEventList" {
		t.Errorf("resource limit: %+v", rep)
	}
	rec3 := &recorder{}
	h3 := newHarness(t, server.Config{NotificationClient: &http.Client{}, OnRequestDone: rec3.report}, "dev")
	ed3, err := h3.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h3.id("dev")})
	if err != nil {
		t.Fatal(err)
	}
	if status, _, _ := h3.do(t, "dev", http.MethodPost, ed3+"/sub", marshal(t, subscription(ed3, "https://169.254.169.254/n"))); status != http.StatusForbidden {
		t.Errorf("a subscription to a link-local address: %d", status)
	}
	if rep := rec3.lastReport(t); rep.Outcome != server.OutcomeNotificationURI {
		t.Errorf("notification URI: %+v", rep)
	}
	if st := h3.srv.Stats(); st.RefusedNotificationURIs != 1 {
		t.Errorf("Stats %+v", st)
	}
	// A report that panics leaves the answer as it is.
	panicking.Store(true)
	if status, _, _ := h.do(t, "dev", http.MethodGet, "/tm", nil); status != http.StatusOK {
		t.Errorf("with a panicking report: %d", status)
	}
	// Closed.
	panicking.Store(false)
	_ = h.srv.Close()
	if status, _, _ := h.do(t, "dev", http.MethodGet, "/tm", nil); status != http.StatusServiceUnavailable {
		t.Errorf("after Close: %d", status)
	}
	if rep := rec.lastReport(t); rep.Outcome != server.OutcomeClosed || rep.Identified {
		t.Errorf("closed: %+v", rep)
	}
	// IDs number the requests.
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for i, rep := range rec.reports {
		if rep.ID != uint64(i+1) {
			t.Errorf("report %d has ID %d", i, rep.ID)
		}
	}
	for o := server.OutcomeAnswered; o <= server.OutcomeNotAnswered+1; o++ {
		if o.String() == "" {
			t.Errorf("%d has no name", o)
		}
	}
	for o := server.DecisionAllowed; o <= server.DecisionEnded+1; o++ {
		if o.String() == "" {
			t.Errorf("%d has no name", o)
		}
	}
}

// A Config.OnResponse that panics changes nothing: the Response is stored
// once and the device gets its 201.
func TestOnResponsePanics(t *testing.T) {
	var calls atomic.Int64
	h := newHarness(t, server.Config{OnResponse: func(context.Context, string, any) {
		calls.Add(1)
		panic("the observer failed")
	}}, "dev")
	ctx := context.Background()
	if _, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")}); err != nil {
		t.Fatal(err)
	}
	if err := h.srv.Admin().Root(ctx, "ResponseSetList", "/rsps", &ieee20305.ResponseSetList{}); err != nil {
		t.Fatal(err)
	}
	set, err := h.srv.Admin().Create(ctx, "/rsps", examples.ResponseSet(0), "")
	if err != nil {
		t.Fatal(err)
	}
	r := examples.DERControlResponse(1)
	lfdi := h.id("dev")
	r.EndDeviceLFDI = lfdi[:]
	for range 2 {
		if status, _, _ := h.do(t, "dev", http.MethodPost, set+"/rsp", marshal(t, r)); status != http.StatusCreated {
			t.Errorf("POST: %d", status)
		}
	}
	if members, err := h.srv.Admin().Members(ctx, set+"/rsp"); err != nil || len(members) != 1 || calls.Load() != 1 {
		t.Errorf("%d Responses stored, %d calls: %v", len(members), calls.Load(), err)
	}
}

// goexitEvents is EventMetrics that ends its goroutine on its first call.
type goexitEvents struct {
	server.NopMetrics
	calls atomic.Int64
}

func (m *goexitEvents) OnEventTransition(string, schedule.Status, schedule.Status) {
	if m.calls.Add(1) == 1 {
		runtime.Goexit()
	}
}

// EventMetrics that ends its goroutine stops neither the write of that
// event's status nor of the others, and is told of the next transition.
func TestEventMetricsGoexit(t *testing.T) {
	m := &goexitEvents{}
	h := newHarness(t, server.Config{Metrics: m}, "dev")
	ctx := context.Background()
	a := h.srv.Admin()
	if err := a.Root(ctx, "DERProgramList", "/derp", &ieee20305.DERProgramList{}); err != nil {
		t.Fatal(err)
	}
	prog, err := a.Create(ctx, "/derp", examples.DERProgram(0), "")
	if err != nil {
		t.Fatal(err)
	}
	var ctls []string
	for i := range 2 {
		c := examples.DERControl(0)
		c.MRID = ieee20305.MRIDType{byte(i + 1)}
		c.Interval = ieee20305.DateTimeInterval{Start: ieee20305.TimeType(time.Now().Add(-time.Second).Unix()), Duration: 3600}
		c.EventStatus = ieee20305.EventStatus{}
		c.RandomizeStart, c.RandomizeDuration = nil, nil
		href, err := a.Create(ctx, prog+"/derc", c, "")
		if err != nil {
			t.Fatal(err)
		}
		ctls = append(ctls, href)
	}
	for _, c := range ctls {
		waitFor(t, func() bool {
			n, err := a.Get(ctx, c)
			return err == nil && n.Value.(*ieee20305.DERControl).EventStatus.CurrentStatus == ieee20305.UInt8(schedule.Active)
		})
	}
	// EventMetrics is told after the write, on a goroutine of its own,
	// which goes on after the Goexit.
	waitFor(t, func() bool { return m.calls.Load() >= 2 })
}

// A NotificationURIAllowed that panics on the notifier's goroutine
// refuses, and the process goes on; one that ends the goroutine leaves the
// subscription to be notified at its next change.
func TestNotificationURIAllowedFails(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			snk := newSink(t, http.StatusCreated)
			var checks atomic.Int64
			h := newHarness(t, withGuard(notifyConfig(snk), mode, &checks), "dev")
			ctx := context.Background()
			ed, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id("dev")})
			if err != nil {
				t.Fatal(err)
			}
			status, hdr, _ := h.do(t, "dev", http.MethodPost, ed+"/sub", marshal(t, subscription(ed+"/fsa", snk.URL+"/n")))
			if status != http.StatusCreated {
				t.Fatalf("POST: %d", status)
			}
			sub := hdr.Get("Location")
			if _, err := h.srv.Admin().AssignFSA(ctx, h.id("dev"), examples.FunctionSetAssignments(0)); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "panic":
				waitFor(t, gone(h, sub))
				if len(snk.received()) != 0 || h.srv.Stats().RefusedNotificationURIs == 0 {
					t.Errorf("received %d, stats %+v", len(snk.received()), h.srv.Stats())
				}
			case "goexit":
				waitFor(t, func() bool { return checks.Load() >= 2 })
				if _, err := h.srv.Admin().AssignFSA(ctx, h.id("dev"), examples.FunctionSetAssignments(1)); err != nil {
					t.Fatal(err)
				}
				waitFor(t, func() bool { return len(snk.received()) >= 1 })
			}
		})
	}
}

// withGuard is cfg with a NotificationURIAllowed that fails, as mode says,
// at its second call: the first delivery of a notification (the first is
// the POST of the subscription).
func withGuard(cfg server.Config, mode string, checks *atomic.Int64) server.Config {
	cfg.NotificationURIAllowed = func(*url.URL) bool {
		if checks.Add(1) == 2 {
			if mode == "panic" {
				panic("the guard failed")
			}
			runtime.Goexit()
		}
		return true
	}
	return cfg
}

// quietLog drops the log of net/http: the handlers of these tests fail on
// purpose.
var quietLog = log.New(io.Discard, "", 0)

// MetricsExtensions says which optional interfaces of Metrics the server
// found: a wrapper that embeds the interface hides them.
func TestServerMetricsExtensions(t *testing.T) {
	type wrapper struct{ server.Metrics }
	for _, c := range []struct {
		m    server.Metrics
		want server.MetricsExtensions
	}{
		{nil, server.MetricsExtensions{}},
		{server.NopMetrics{}, server.MetricsExtensions{Notification: true, Event: true}},
		{wrapper{server.NopMetrics{}}, server.MetricsExtensions{}},
		{&goexitEvents{}, server.MetricsExtensions{Notification: true, Event: true}},
	} {
		s, err := server.New(server.Config{Metrics: c.m})
		if err != nil {
			t.Fatal(err)
		}
		if got := s.MetricsExtensions(); got != c.want {
			t.Errorf("%T: %+v, want %+v", c.m, got, c.want)
		}
		_ = s.Close()
	}
	for o := server.OutcomeAnswered; o <= server.OutcomeNotAnswered+1; o++ {
		if o.String() == "" {
			t.Errorf("%d has no name", o)
		}
	}
	for o := server.DecisionAllowed; o <= server.DecisionEnded+1; o++ {
		if o.String() == "" {
			t.Errorf("%d has no name", o)
		}
	}
}
