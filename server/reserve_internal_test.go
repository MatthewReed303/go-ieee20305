// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
	"github.com/otfabric/go-ieee20305/security"
)

// hookStore is a Store that runs before (instead of the call, when it
// returns an error) and after (once the call succeeded: a store that
// commits and then fails) each change and read, once set.
type hookStore struct {
	Store

	mu     sync.Mutex
	before func(ctx context.Context, op, href string) error
	after  func(ctx context.Context, op, href string) error
}

func (f *hookStore) set(before, after func(ctx context.Context, op, href string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.before, f.after = before, after
}

// call runs the hooks around do.
func (f *hookStore) call(ctx context.Context, op, href string, do func() error) error {
	f.mu.Lock()
	before, after := f.before, f.after
	f.mu.Unlock()
	if before != nil {
		if err := before(ctx, op, href); err != nil {
			return err
		}
	}
	if err := do(); err != nil {
		return err
	}
	if after != nil {
		return after(ctx, op, href)
	}
	return nil
}

func (f *hookStore) Get(ctx context.Context, href string) (n *Node, err error) {
	err = f.call(ctx, "Get", href, func() error {
		n, err = f.Store.Get(ctx, href)
		return err
	})
	return n, err
}

func (f *hookStore) Put(ctx context.Context, n *Node) error {
	return f.call(ctx, "Put", n.Href, func() error { return f.Store.Put(ctx, n) })
}

func (f *hookStore) Delete(ctx context.Context, href string) error {
	return f.call(ctx, "Delete", href, func() error { return f.Store.Delete(ctx, href) })
}

func (f *hookStore) AddMember(ctx context.Context, list, member string) error {
	return f.call(ctx, "AddMember", member, func() error { return f.Store.AddMember(ctx, list, member) })
}

func (f *hookStore) Hrefs(ctx context.Context) (hrefs []string, err error) {
	err = f.call(ctx, "Hrefs", "", func() error {
		hrefs, err = f.Store.Hrefs(ctx)
		return err
	})
	return hrefs, err
}

// on returns a hook that runs do for the op of hrefs with prefix.
func on(op, prefix string, do func(ctx context.Context) error) func(context.Context, string, string) error {
	return func(ctx context.Context, o, href string) error {
		if o == op && strings.HasPrefix(href, prefix) {
			return do(ctx)
		}
		return nil
	}
}

func fail(context.Context) error { return errFault }

// gate holds the code of the application that calls wait until opened.
type gate struct {
	entered, open chan struct{}
	once          sync.Once
}

func newGate() *gate { return &gate{entered: make(chan struct{}), open: make(chan struct{})} }

func (g *gate) wait(context.Context) error {
	g.once.Do(func() { close(g.entered) })
	<-g.open
	return nil
}

// returnsWithin fails t when f does not return within 10 s.
func returnsWithin(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// reservationServer returns a server on a hookStore with in-band
// registration.
func reservationServer(t *testing.T, cfg Config) (*Server, *hookStore) {
	t.Helper()
	f := &hookStore{Store: NewMemStore(nil)}
	cfg.Store, cfg.InBandRegistration = f, true
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, f
}

// postOwn has the device l post its own EndDevice, as a POST to /edev does.
func postOwn(ctx context.Context, s *Server, l security.LFDI) (string, error) {
	list, err := s.store.Get(ctx, EndDeviceListHref)
	if err != nil {
		return "", err
	}
	return s.createEndDevice(ctx, &Request{Principal: itself(l), Node: list, Doc: endDeviceOf(l)})
}

// endDevicesOf returns the hrefs of the EndDevices of l in the store.
func endDevicesOf(t *testing.T, s *Server, l security.LFDI) []string {
	t.Helper()
	ctx := context.Background()
	hrefs, err := s.base().Hrefs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var eds []string
	for _, h := range hrefs {
		if n, err := s.base().Get(ctx, h); err == nil && n.Resource == "EndDevice" && n.Owner == l.String() {
			eds = append(eds, h)
		}
	}
	return eds
}

// busy reports whether err is the refusal of a change that waited for
// another of its domain until its context ended.
func busy(err error) bool {
	return errors.Is(err, ieee20305.ErrUnavailable) && errors.Is(err, context.DeadlineExceeded) &&
		asHTTPError(err).Status == http.StatusServiceUnavailable
}

var devA, devB = security.LFDI{0x22}, security.LFDI{0x33}

// C1: a Store that holds the change of one device holds no other device:
// another registers, is provisioned and removed, and a change of the held
// device waits within its context and is refused, 503.
func TestAHeldStoreHoldsOneDevice(t *testing.T) {
	s, f := reservationServer(t, Config{})
	g := newGate()
	f.set(on("Put", recordPrefix+devA.String(), g.wait), nil)
	held := make(chan error, 1)
	go func() {
		_, err := s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: devA})
		held <- err
	}()
	<-g.entered
	returnsWithin(t, "the changes of another device while one is held", func() {
		ctx := context.Background()
		if _, err := postOwn(ctx, s, devB); err != nil {
			t.Errorf("device B registers: %v", err)
		}
		other := security.LFDI{0x44}
		if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: other, Register: true, PIN: 7}); err != nil {
			t.Errorf("another device is provisioned: %v", err)
		}
		if err := s.Admin().RemoveDevice(ctx, other); err != nil {
			t.Errorf("another device is removed: %v", err)
		}
		short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		if _, err := postOwn(short, s, devA); !busy(err) {
			t.Errorf("the held device registers: %v", err)
		}
	})
	close(g.open)
	if err := <-held; err != nil {
		t.Fatal(err)
	}
}

// C5, C6: conflicting changes of a held device, again and again, each fail
// at the end of its context; none leaves a goroutine or a waiter behind.
func TestConflictingChangesWaitWithinTheirContexts(t *testing.T) {
	s, f := reservationServer(t, Config{})
	g := newGate()
	f.set(on("Put", recordPrefix+devA.String(), g.wait), nil)
	held := make(chan error, 1)
	go func() {
		_, err := s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: devA})
		held <- err
	}()
	<-g.entered
	before := runtime.NumGoroutine()
	for round := range 3 {
		returnsWithin(t, "conflicting changes of a held device", func() {
			var wg sync.WaitGroup
			for i := range 30 {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
					defer cancel()
					var err error
					switch i % 3 {
					case 0:
						_, err = s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devA})
					case 1:
						err = s.Admin().RemoveDevice(ctx, devA)
					default:
						_, err = postOwn(ctx, s, devA)
					}
					if !busy(err) {
						t.Errorf("round %d, change %d: %v", round, i, err)
					}
				})
			}
			wg.Wait()
		})
		deadline := time.Now().Add(time.Second)
		for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if n := runtime.NumGoroutine(); n > before {
			t.Errorf("round %d: %d goroutines, %d before", round, n, before)
		}
		s.res.mu.Lock()
		users := s.res.keys[rkey{classRegistration, devA.String()}].users
		s.res.mu.Unlock()
		if users != 1 {
			t.Errorf("round %d: the held device has %d users, want its holder alone", round, users)
		}
	}
	close(g.open)
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	if len(s.res.keys) != 0 {
		t.Errorf("reservations left: %v", s.res.keys)
	}
}

// C2, C3: a Store that calls Admin, with the context it was given, for the
// change it is storing, or for one before it in the order of reservations,
// is refused at once with ErrConflict; one after it proceeds.
func TestAStoreThatCallsAdminWithItsContext(t *testing.T) {
	s, f := reservationServer(t, Config{})
	var mu sync.Mutex
	got := map[string]error{}
	call := func(name string, do func(ctx context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			if _, ok := got[name]; !ok {
				got[name] = errors.New("running")
				err := do(ctx)
				got[name] = err
			}
			return nil
		}
	}
	before, after := security.LFDI{0x11}, security.LFDI{0x44}
	f.set(func(ctx context.Context, op, href string) error {
		if op != "Put" || href != recordPrefix+devA.String() {
			return nil
		}
		_ = call("same device", func(ctx context.Context) error {
			_, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devA})
			return err
		})(ctx)
		_ = call("device before", func(ctx context.Context) error { return s.Admin().RemoveDevice(ctx, before) })(ctx)
		return call("device after", func(ctx context.Context) error { return s.Admin().RemoveDevice(ctx, after) })(ctx)
	}, nil)
	returnsWithin(t, "a registration whose Store calls Admin", func() {
		if _, err := s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: devA}); err != nil {
			t.Errorf("the registration: %v", err)
		}
	})
	for _, name := range []string{"same device", "device before"} {
		if err := got[name]; !errors.Is(err, ieee20305.ErrConflict) || asHTTPError(err).Status != http.StatusConflict {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := got["device after"]; err != nil {
		t.Errorf("device after: %v", err)
	}

	// The write of a node whose Store writes it again with Admin.
	if err := s.Admin().Root(context.Background(), "DERProgramList", "/derp", s.newList("DERProgramList")); err != nil {
		t.Fatal(err)
	}
	f.set(on("Put", "/derp", call("same node", func(ctx context.Context) error {
		return s.Admin().Put(ctx, &Node{Href: "/derp", Resource: "DERProgramList", Value: s.newList("DERProgramList")})
	})), nil)
	returnsWithin(t, "a write whose Store writes the node again", func() {
		if err := s.Admin().Put(context.Background(), &Node{Href: "/derp", Resource: "DERProgramList", Value: s.newList("DERProgramList")}); err != nil {
			t.Errorf("the write: %v", err)
		}
	})
	if err := got["same node"]; !errors.Is(err, ieee20305.ErrConflict) {
		t.Errorf("same node: %v", err)
	}
}

// C9: a registration whose store committed the EndDevice and then failed,
// and could not delete it, leaves the device uncertain: the next change of
// the device reads it back first, and the device keeps that one EndDevice.
// While reading it back fails, its changes are refused, 503.
func TestARegistrationThatDidNotFinish(t *testing.T) {
	ctx := context.Background()
	s, f := reservationServer(t, Config{})
	f.set(on("Delete", EndDeviceListHref+"/", fail), on("AddMember", EndDeviceListHref+"/", fail))
	if _, err := postOwn(ctx, s, devA); !errors.Is(err, errFault) || !errors.Is(err, errUnfinished) {
		t.Fatalf("the registration: %v", err)
	}
	key := rkey{classRegistration, devA.String()}
	if !s.res.isUncertain(key) || s.device(devA.String()).EndDevice != "" {
		t.Fatalf("after the failure: uncertain %v, %+v", s.res.isUncertain(key), s.device(devA.String()))
	}
	stored := endDevicesOf(t, s, devA)
	if len(stored) != 1 {
		t.Fatalf("the store holds %v", stored)
	}
	// Reading it back fails: refused, and still uncertain.
	for _, hook := range []func(context.Context, string, string) error{
		on("Hrefs", "", fail), on("Get", recordPrefix, fail), on("Get", stored[0], fail),
	} {
		f.set(hook, nil)
		_, err := postOwn(ctx, s, devA)
		if !errors.Is(err, ieee20305.ErrUnavailable) || !errors.Is(err, errFault) || asHTTPError(err).Status != http.StatusServiceUnavailable {
			t.Fatalf("a change of the uncertain device: %v", err)
		}
		if !s.res.isUncertain(key) {
			t.Fatal("no longer uncertain")
		}
	}
	f.set(nil, nil)
	href, err := postOwn(ctx, s, devA)
	if err != nil || href != stored[0] {
		t.Fatalf("the device registers again: %q, %v; the store held %v", href, err, stored)
	}
	if eds := endDevicesOf(t, s, devA); len(eds) != 1 || s.res.isUncertain(key) {
		t.Fatalf("after reconciling: %v, uncertain %v", eds, s.res.isUncertain(key))
	}
	if d := s.device(devA.String()); d.EndDevice != href || d.Unrecorded {
		t.Fatalf("the device after reconciling: %+v", d)
	}
}

// C9: a registration whose store committed the EndDevice and then failed is
// undone when it can be: the device is not uncertain, and registers again.
func TestARegistrationThatFailedIsUndone(t *testing.T) {
	ctx := context.Background()
	s, f := reservationServer(t, Config{})
	f.set(nil, on("AddMember", EndDeviceListHref+"/", fail))
	if _, err := postOwn(ctx, s, devA); !errors.Is(err, errFault) || errors.Is(err, errUnfinished) {
		t.Fatalf("the registration: %v", err)
	}
	if eds := endDevicesOf(t, s, devA); len(eds) != 0 || s.res.isUncertain(rkey{classRegistration, devA.String()}) {
		t.Fatalf("after the failure: %v", eds)
	}
	if _, err := s.base().Get(ctx, recordPrefix+devA.String()); !errors.Is(err, ErrNoNode) {
		t.Fatalf("the record: %v", err)
	}
	f.set(nil, nil)
	if _, err := postOwn(ctx, s, devA); err != nil || len(endDevicesOf(t, s, devA)) != 1 {
		t.Fatalf("the device registers again: %v", err)
	}
}

// C9: reading back a device after a removal or a deletion that did not
// finish: a record without its EndDevice goes, an operator's provisioning
// stays, and an EndDevice without its record is the device's, unrecorded.
func TestReconcilingADevice(t *testing.T) {
	ctx := context.Background()
	s, f := reservationServer(t, Config{})
	key := rkey{classRegistration, devA.String()}
	ed, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devA})
	if err != nil {
		t.Fatal(err)
	}
	// A device deletes its EndDevice, the operator's to keep, and the
	// store fails to delete its record.
	node, err := s.store.Get(ctx, ed)
	if err != nil {
		t.Fatal(err)
	}
	f.set(on("Delete", recordPrefix, fail), nil)
	if err := s.deleteEndDevice(ctx, &Request{Principal: itself(devA), Node: node}); !errors.Is(err, errFault) || !s.res.isUncertain(key) {
		t.Fatalf("the deletion: %v", err)
	}
	// Reading back fails to delete the record too.
	if err := s.Admin().Register(ctx, devA, 1); !errors.Is(err, ieee20305.ErrUnavailable) {
		t.Fatalf("a change while the record cannot be deleted: %v", err)
	}
	f.set(nil, nil)
	if err := s.Admin().Register(ctx, devA, 1); !errors.Is(err, ieee20305.ErrInvalid) {
		t.Fatalf("a Registration of a device without an EndDevice: %v", err)
	}
	if d, ok := s.knownDevice(devA.String()); !ok || !d.Provisioned || d.EndDevice != "" {
		t.Fatalf("the provisioned device after reconciling: %+v, %v", d, ok)
	}
	if _, err := s.base().Get(ctx, recordPrefix+devA.String()); !errors.Is(err, ErrNoNode) {
		t.Fatalf("the record without an EndDevice: %v", err)
	}

	// A device the operator assigned to an aggregator.
	agg := security.LFDI{0x55}
	if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devA, ManagedBy: agg}); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.devices[devA.String()] = deviceInfo{EndDevice: s.devices[devA.String()].EndDevice}
	s.mu.Unlock()
	s.res.mu.Lock()
	s.res.uncertain[key] = struct{}{}
	s.res.mu.Unlock()
	if err := s.Admin().Register(ctx, devA, 1); err != nil {
		t.Fatal(err)
	}
	if d := s.device(devA.String()); !d.Provisioned || d.ManagedBy != agg.String() {
		t.Fatalf("the assigned device after reconciling: %+v", d)
	}

	// A device the server forgot, whose EndDevice the store kept without
	// its record.
	if ed, err = postOwn(ctx, s, devB); err != nil {
		t.Fatal(err)
	}
	if err := s.base().Delete(ctx, recordPrefix+devB.String()); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.forgetDeviceLocked(devB.String())
	s.mu.Unlock()
	s.res.mu.Lock()
	s.res.uncertain[rkey{classRegistration, devB.String()}] = struct{}{}
	s.res.mu.Unlock()
	if err := s.Admin().Register(ctx, devB, 2); err != nil {
		t.Fatal(err)
	}
	if d := s.device(devB.String()); d.EndDevice != ed || !d.Unrecorded {
		t.Fatalf("the device after reconciling: %+v", d)
	}

	// A removal that did not finish: the record goes, and the device the
	// server forgot stays forgotten.
	other := security.LFDI{0x44}
	if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: other}); err != nil {
		t.Fatal(err)
	}
	f.set(nil, on("Delete", EndDeviceListHref+"/", fail))
	if err := s.Admin().RemoveDevice(ctx, other); !errors.Is(err, errFault) {
		t.Fatalf("the removal: %v", err)
	}
	f.set(nil, nil)
	if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: other}); err != nil {
		t.Fatal(err)
	}
	if eds := endDevicesOf(t, s, other); len(eds) != 1 {
		t.Fatalf("the device provisioned again: %v", eds)
	}
}

// C10: a Store that panics, or ends the goroutine, after it committed the
// EndDevice leaves no reservation held, and the device uncertain: it
// registers again with that EndDevice.
func TestAStoreThatDoesNotReturnNormally(t *testing.T) {
	for _, c := range []struct {
		name string
		end  func()
	}{
		{"panic", func() { panic("store") }},
		{"Goexit", runtime.Goexit},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			s, f := reservationServer(t, Config{})
			f.set(nil, on("AddMember", EndDeviceListHref+"/", func(context.Context) error {
				c.end()
				return nil
			}))
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer func() { _ = recover() }()
				_, _ = postOwn(ctx, s, devA)
			}()
			<-done
			f.set(nil, nil)
			stored := endDevicesOf(t, s, devA)
			returnsWithin(t, "the registration after the failure", func() {
				href, err := postOwn(ctx, s, devA)
				if err != nil || len(stored) != 1 || href != stored[0] {
					t.Errorf("the device registers again: %q, %v; the store held %v", href, err, stored)
				}
			})
		})
	}
}

// C11: Close while a Store holds a registration returns; a change of that
// device waits within its context; the held registration then fails and
// leaves the server knowing nothing of the device.
func TestCloseWhileAStoreHoldsARegistration(t *testing.T) {
	s, f := reservationServer(t, Config{})
	g := newGate()
	f.set(on("Put", recordPrefix+devA.String(), g.wait), nil)
	held := make(chan error, 1)
	go func() {
		_, err := postOwn(context.Background(), s, devA)
		held <- err
	}()
	<-g.entered
	returnsWithin(t, "Close", func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	returnsWithin(t, "a change of the held device after Close", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := s.Admin().RemoveDevice(ctx, devA); !busy(err) {
			t.Errorf("the change: %v", err)
		}
	})
	close(g.open)
	if err := <-held; !errors.Is(err, ieee20305.ErrClosed) {
		t.Fatalf("the held registration: %v", err)
	}
	if _, ok := s.knownDevice(devA.String()); ok || len(endDevicesOf(t, s, devA)) != 0 {
		t.Fatal("the held registration registered the device after Close")
	}
}

// An aggregator that registers devices at once registers no more than
// Config.MaxManagedDevices: the registrations in progress count.
func TestRegistrationsInProgressCount(t *testing.T) {
	f := &hookStore{Store: NewMemStore(nil)}
	h := newOwnerHarness(t, Config{Store: f, MaxManagedDevices: 1})
	defer func() { _ = h.s.Close() }()
	g := newGate()
	f.set(on("Put", recordPrefix+madeUp(0).String(), g.wait), nil)
	held := make(chan int, 1)
	go func() { held <- h.post(t, madeUp(0)) }()
	<-g.entered
	returnsWithin(t, "a second registration", func() {
		if code := h.post(t, madeUp(1)); code != http.StatusForbidden {
			t.Errorf("a second registration while the first is in progress: %d", code)
		}
	})
	close(g.open)
	if code := <-held; code != http.StatusCreated {
		t.Fatalf("the first registration: %d", code)
	}
	if len(h.s.registering) != 0 {
		t.Fatalf("registrations in progress left: %v", h.s.registering)
	}
}

// The deletion of an EndDevice whose device changed while it waited for
// the device takes the devices it has then.
func TestDeletionOfAnEndDeviceWhoseDeviceWent(t *testing.T) {
	ctx := context.Background()
	s, f := reservationServer(t, Config{})
	ed, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devA})
	if err != nil {
		t.Fatal(err)
	}
	node, err := s.store.Get(ctx, ed)
	if err != nil {
		t.Fatal(err)
	}
	// The removal reads the device back first, and is held there.
	g := newGate()
	f.set(on("Get", recordPrefix+devA.String(), g.wait), nil)
	s.res.mu.Lock()
	s.res.uncertain = map[rkey]struct{}{{classRegistration, devA.String()}: {}}
	s.res.mu.Unlock()
	removed := make(chan error, 1)
	go func() { removed <- s.Admin().RemoveDevice(ctx, devA) }()
	<-g.entered
	deleted := make(chan error, 1)
	go func() {
		deleted <- s.deleteEndDevice(ctx, &Request{Principal: Principal{Role: RoleOperator}, Node: node})
	}()
	// The deletion waits for the device; the removal then finishes.
	for !waiting(s, rkey{classRegistration, devA.String()}) {
		runtime.Gosched()
	}
	close(g.open)
	if err := <-removed; err != nil {
		t.Fatal(err)
	}
	if err := <-deleted; !errors.Is(err, ErrNoNode) {
		t.Fatalf("the deletion of the EndDevice the removal deleted: %v", err)
	}
}

// waiting reports whether a change waits for key.
func waiting(s *Server, key rkey) bool {
	s.res.mu.Lock()
	defer s.res.mu.Unlock()
	return s.res.keys[key] != nil && s.res.keys[key].users > 1
}

// A registration that reads no EndDeviceList, which the store then has,
// does not create it again; one that finds none creates it.
func TestTheEndDeviceListIsCreatedOnce(t *testing.T) {
	ctx := context.Background()
	s, f := reservationServer(t, Config{})
	var once sync.Once
	var puts int
	f.set(func(_ context.Context, op, href string) error {
		switch {
		case op == "Get" && href == EndDeviceListHref:
			var stale error
			once.Do(func() { stale = ErrNoNode })
			return stale
		case op == "Put" && href == EndDeviceListHref:
			puts++
		}
		return nil
	}, nil)
	if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devA}); err != nil || puts != 0 {
		t.Fatalf("a registration after a stale read: %v, %d Puts of the list", err, puts)
	}
	if err := s.base().Delete(ctx, EndDeviceListHref); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: devB}); err != nil || puts != 1 {
		t.Fatalf("a registration without a list: %v, %d Puts of the list", err, puts)
	}
	f.set(on("Put", EndDeviceListHref, fail), nil)
	if err := s.base().Delete(ctx, EndDeviceListHref); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: security.LFDI{0x44}}); !errors.Is(err, errFault) {
		t.Fatalf("a registration whose list cannot be created: %v", err)
	}
}

// The order of reservations: by class, then by name; a hold of no key
// holds nothing.
func TestReservationOrder(t *testing.T) {
	keys := []rkey{{classNode, "/a"}, {classRegistration, "B"}, {classBudget, "A"}, {classRegistration, "A"}, {classList, "/z"}, {classMirror, "A"}}
	slices.SortFunc(keys, compareKeys)
	want := []rkey{{classRegistration, "A"}, {classRegistration, "B"}, {classList, "/z"}, {classMirror, "A"}, {classBudget, "A"}, {classNode, "/a"}}
	if !slices.Equal(keys, want) {
		t.Fatalf("order %v", keys)
	}
	var r reservations
	ctx, h, err := r.reserve(context.Background())
	if _, held := lastHeld(ctx); err != nil || held {
		t.Fatalf("a hold of no key: %v", err)
	}
	h.begin()
	h.release()
	if len(r.uncertain) != 0 {
		t.Fatalf("uncertain: %v", r.uncertain)
	}
	if got := (rkey{classMirror, "A"}).String(); got != "the mirrors of device A" {
		t.Errorf("String %q", got)
	}
}

// Each change waits for its domain within its context: one held, the
// change is refused at the end of its context, 503.
func TestEveryChangeWaitsWithinItsContext(t *testing.T) {
	ctx := context.Background()
	s, _ := reservationServer(t, Config{})
	mustRoot(t, s, "MirrorUsagePointList", "/mup", &ieee20305.MirrorUsagePointList{})
	ed, err := postOwn(ctx, s, testLFDI)
	if err != nil {
		t.Fatal(err)
	}
	if err := postMirror(s); err != nil {
		t.Fatal(err)
	}
	lel, err := s.store.Get(ctx, ed+"/lel")
	if err != nil {
		t.Fatal(err)
	}
	mups, err := s.store.Get(ctx, "/mup")
	if err != nil {
		t.Fatal(err)
	}
	mup, err := s.store.Get(ctx, "/mup/1")
	if err != nil {
		t.Fatal(err)
	}
	edNode, err := s.store.Get(ctx, ed)
	if err != nil {
		t.Fatal(err)
	}
	device, budget := devicePrincipal(), rkey{classBudget, testLFDI.String()}
	for _, c := range []struct {
		name string
		key  rkey
		op   func(ctx context.Context) error
	}{
		{"a creation counted against a budget", budget, func(ctx context.Context) error {
			_, err := s.createDefault(ctx, &Request{Principal: device, Node: lel, Doc: &ieee20305.LogEvent{}})
			return err
		}},
		{"a part counted against a budget", budget, func(ctx context.Context) error {
			return s.putPart(ctx, &Node{Href: ed + "/x", Resource: "DeviceStatus", Owner: testLFDI.String()}, true)
		}},
		{"a request that fits a budget", budget, func(ctx context.Context) error {
			return s.fits(ctx, &Request{Principal: device}, testLFDI.String(), 1)
		}},
		{"an aggregator's registration", rkey{classBudget, devB.String()}, func(ctx context.Context) error {
			_, err := s.newEndDevice(ctx, devA, nil, devB.String())
			return err
		}},
		{"the creation of the EndDeviceList", rkey{classList, EndDeviceListHref}, func(ctx context.Context) error {
			if err := s.base().Delete(ctx, EndDeviceListHref); err != nil {
				return err
			}
			return s.ensureEndDeviceList(ctx)
		}},
		{"the deletion of an EndDevice", rkey{classRegistration, testLFDI.String()}, func(ctx context.Context) error {
			return s.deleteEndDevice(ctx, &Request{Principal: device, Node: edNode})
		}},
		{"a Response", rkey{classList, "/rsps/1/rsp of device " + testLFDI.String()}, func(ctx context.Context) error {
			_, _, err := s.storeResponse(ctx, &Request{Principal: device, Node: &Node{Href: "/rsps/1/rsp"}}, &ieee20305.Response{}, testLFDI.String(), new(later))
			return err
		}},
		{"a mirror", rkey{classMirror, testLFDI.String()}, func(ctx context.Context) error {
			_, err := s.createMirror(ctx, &Request{Principal: device, Node: mups, Doc: mirror()})
			return err
		}},
		{"the readings of a mirror", rkey{classMirror, testLFDI.String()}, func(ctx context.Context) error {
			_, err := s.postMirrorReadings(ctx, &Request{Principal: device, Node: mup, Doc: fullMirrorReading()})
			return err
		}},
		{"the status of an event", rkey{classNode, "/e"}, func(ctx context.Context) error {
			return s.events.setStatus(ctx, "/e", schedule.Active, time.Now())
		}},
		{"the cancellation of an event", rkey{classNode, "/e"}, func(ctx context.Context) error {
			return s.Admin().CancelEvent(ctx, "/e", false)
		}},
	} {
		_, h, err := s.res.reserve(ctx, c.key)
		if err != nil {
			t.Fatal(err)
		}
		returnsWithin(t, c.name, func() {
			short, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
			defer cancel()
			if err := c.op(short); !busy(err) {
				t.Errorf("%s while its domain is held: %v", c.name, err)
			}
		})
		h.release()
	}
}

// C5 and C6. A reservation is waited for reservationWait at most, whatever
// the context of the work: a domain that stays held refuses its changes,
// 503, and leaves no waiter behind.
func TestAReservationWaitIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r reservations
		key := rkey{classNode, "/e"}
		_, h, err := r.reserve(context.Background(), key)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, _, err := r.reserve(context.Background(), key)
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("the wait ended before reservationWait: %v", err)
		default:
		}
		time.Sleep(reservationWait)
		synctest.Wait()
		err = <-done
		if !errors.Is(err, ieee20305.ErrUnavailable) || !errors.Is(err, errReservationWait) {
			t.Errorf("after reservationWait: %v, want ErrUnavailable", err)
		}
		h.release()
		r.mu.Lock()
		left := len(r.keys)
		r.mu.Unlock()
		if left != 0 {
			t.Errorf("%d reservations left", left)
		}
	})
}

// The resources of the devices of no record are refused before their
// budget is reserved: a device of no record waits for no other.
func TestAnUnrecordedDeviceWaitsForNoOne(t *testing.T) {
	s, _ := reservationServer(t, Config{})
	ctx := context.Background()
	owner := security.LFDI{0x55}.String()
	s.mu.Lock()
	s.setDeviceLocked(owner, deviceInfo{Unrecorded: true})
	s.mu.Unlock()
	_, h, err := s.res.reserve(ctx, rkey{classBudget, unrecordedBudget})
	if err != nil {
		t.Fatal(err)
	}
	defer h.release()
	returnsWithin(t, "the resources of a device of no record", func() {
		forbidden := func(err error) bool {
			return errors.Is(err, errResourceLimit) && asHTTPError(err).Status == http.StatusForbidden
		}
		if err := s.putPart(ctx, &Node{Href: "/x/rt", Resource: "ReadingType", Value: &ieee20305.ReadingType{}, Owner: owner}, true); !forbidden(err) {
			t.Errorf("a part: %v, want 403", err)
		}
		if _, err := s.createItem(ctx, &Node{Href: "/x/rl", Resource: "ReadingList"}, &ieee20305.Reading{}, owner, true); !forbidden(err) {
			t.Errorf("an item: %v, want 403", err)
		}
		r := &Request{Principal: Principal{Role: RoleDevice}}
		if err := s.fits(ctx, r, owner, 1); !forbidden(err) {
			t.Errorf("fits: %v, want 403", err)
		}
		if err := s.room(ctx, unrecordedBudget, 1); !forbidden(err) {
			t.Errorf("room: %v, want 403", err)
		}
	})
}
