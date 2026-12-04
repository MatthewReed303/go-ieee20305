// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

// A device whose EndDevice the server finds without its record, as in a
// store of v0.10.0, creates nothing until the operator provisions it or it
// posts its EndDevice itself; such devices share one share of the
// notification workers. A record without an EndDevice is deleted. No
// client reads a record.
func TestDeviceWithoutARecord(t *testing.T) {
	ctx := context.Background()
	store := NewMemStore(nil)
	h := newOwnerHarness(t, Config{Store: store})
	legacy, kept, own, stray := madeUp(0), madeUp(1), security.LFDI{0x0D}, madeUp(9)
	for _, l := range []security.LFDI{legacy, kept} {
		if code := h.post(t, l); code != http.StatusCreated {
			t.Fatalf("registration of %s: %d", l, code)
		}
	}
	h.provision(t, own)
	for _, l := range []security.LFDI{legacy, own} {
		if err := store.Delete(ctx, recordPrefix+l.String()); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Put(ctx, recordOf(stray.String(), deviceInfo{ManagedBy: h.agg.String()})); err != nil {
		t.Fatal(err)
	}
	h = h.restart(t, Config{Store: store})
	defer func() { _ = h.s.Close() }()

	if _, err := store.Get(ctx, recordPrefix+stray.String()); !errors.Is(err, ErrNoNode) {
		t.Fatalf("the record without an EndDevice: %v", err)
	}
	for _, l := range []security.LFDI{legacy, own} {
		if b := h.s.budgetOf(l.String()); b != unrecordedBudget || h.s.notifier.shareKey(l.String()) != unrecordedBudget {
			t.Fatalf("device %s without a record has the budget %q", l, b)
		}
		if err := h.logEvent(t, itself(l), l); !refusedForResources(err) {
			t.Fatalf("a post of device %s without a record: %v", l, err)
		}
	}
	if b := h.s.budgetOf(kept.String()); b != h.agg.String() {
		t.Fatalf("a device the aggregator registered has the budget %q after the restart", b)
	}

	// The device posts its EndDevice itself.
	list, err := store.Get(ctx, EndDeviceListHref)
	if err != nil {
		t.Fatal(err)
	}
	href, err := h.s.createEndDevice(ctx, &Request{Principal: itself(own), Node: list, Doc: endDeviceOf(own)})
	if err != nil || href != h.eds[own] {
		t.Fatalf("the device posts its EndDevice: %q, %v", href, err)
	}
	if err := h.logEvent(t, itself(own), own); err != nil {
		t.Fatalf("a post of the device after it posted its EndDevice: %v", err)
	}
	// The operator assigns the other to the aggregator.
	if _, err := h.s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: legacy, ManagedBy: h.agg}); err != nil {
		t.Fatal(err)
	}
	if err := h.logEvent(t, h.aggregator(), legacy); err != nil {
		t.Fatalf("a post of the aggregator for the device the operator assigned it: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, recordPrefix+kept.String(), nil)
	req.Header.Set("X-Test-Peer", "agg")
	rec := httptest.NewRecorder()
	h.s.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET of a record: %d", rec.Code)
	}
}

// endDeviceOf returns the EndDevice a device l posts.
func endDeviceOf(l security.LFDI) *ieee20305.EndDevice {
	lfdi := ieee20305.HexBinary160(l[:])
	ed := &ieee20305.EndDevice{}
	ed.SFDI, ed.LFDI, ed.ChangedTime = ieee20305.SFDIType(l.SFDI()), &lfdi, 1
	return ed
}

// recordFaults is a Store that fails the Puts and Deletes of hrefs with a
// prefix, once set.
type recordFaults struct {
	Store

	mu       sync.Mutex
	put, del string // the prefix; "": none
}

func (f *recordFaults) set(put, del string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.put, f.del = put, del
}

func (f *recordFaults) fails(prefix *string, href string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *prefix != "" && strings.HasPrefix(href, *prefix)
}

func (f *recordFaults) Put(ctx context.Context, n *Node) error {
	if f.fails(&f.put, n.Href) {
		return errFault
	}
	return f.Store.Put(ctx, n)
}

func (f *recordFaults) Delete(ctx context.Context, href string) error {
	if f.fails(&f.del, href) {
		return errFault
	}
	return f.Store.Delete(ctx, href)
}

// A store that fails to keep or delete the record of a device fails the
// registration, provisioning or removal of the device, and the start of a
// server that has a record to delete.
func TestRecordFaults(t *testing.T) {
	ctx := context.Background()
	f := &recordFaults{Store: NewMemStore(nil)}
	h := newOwnerHarness(t, Config{Store: f})
	defer func() { _ = h.s.Close() }()

	f.set(recordPrefix, "")
	if code := h.post(t, madeUp(0)); code != http.StatusInternalServerError {
		t.Fatalf("a registration whose record fails: %d", code)
	}
	if _, err := h.s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: madeUp(1)}); !errors.Is(err, errFault) {
		t.Fatalf("a provisioning whose record fails: %v", err)
	}
	f.set("", "")
	if code := h.post(t, madeUp(2)); code != http.StatusCreated {
		t.Fatalf("registration: %d", code)
	}
	f.set("", recordPrefix)
	if err := h.s.Admin().RemoveDevice(ctx, madeUp(2)); !errors.Is(err, errFault) {
		t.Fatalf("a removal whose record fails: %v", err)
	}
	// The EndDevice fails after its record: the record is deleted, or
	// left for the next start when that fails too.
	f.set(EndDeviceListHref+"/", "")
	if code := h.post(t, madeUp(3)); code != http.StatusInternalServerError {
		t.Fatalf("a registration whose EndDevice fails: %d", code)
	}
	if _, err := f.Get(ctx, recordPrefix+madeUp(3).String()); !errors.Is(err, ErrNoNode) {
		t.Fatalf("the record of a failed registration: %v", err)
	}
	f.set(EndDeviceListHref+"/", recordPrefix)
	if code := h.post(t, madeUp(4)); code != http.StatusInternalServerError {
		t.Fatalf("a registration whose EndDevice and record fail: %d", code)
	}
	f.set("", "")
	if _, err := f.Get(ctx, recordPrefix+madeUp(4).String()); err != nil {
		t.Fatalf("the record left by a failed registration: %v", err)
	}
	f.set("", recordPrefix)
	_ = h.s.Close()
	if _, err := New(Config{Store: f}); !errors.Is(err, errFault) {
		t.Fatalf("a start that fails to delete a record: %v", err)
	}
}

// A device without its record that posts its EndDevice, with a store that
// fails to keep the record, is refused; the operator deleting an EndDevice
// deletes its record, and fails with a store that fails to.
func TestRecordFaultsOfAKnownDevice(t *testing.T) {
	ctx := context.Background()
	f := &recordFaults{Store: NewMemStore(nil)}
	h := newOwnerHarness(t, Config{Store: f})
	own := security.LFDI{0x0D}
	h.provision(t, own)
	if err := f.Delete(ctx, recordPrefix+own.String()); err != nil {
		t.Fatal(err)
	}
	h = h.restart(t, Config{Store: f})
	defer func() { _ = h.s.Close() }()
	list, err := f.Get(ctx, EndDeviceListHref)
	if err != nil {
		t.Fatal(err)
	}
	f.set(recordPrefix, "")
	if _, err := h.s.createEndDevice(ctx, &Request{Principal: itself(own), Node: list, Doc: endDeviceOf(own)}); !errors.Is(err, errFault) {
		t.Fatalf("the device posts its EndDevice with a store that fails: %v", err)
	}
	f.set("", "")

	operator := Principal{Role: RoleOperator}
	for _, c := range []struct {
		l   security.LFDI
		del string
	}{{madeUp(5), ""}, {madeUp(6), recordPrefix}, {madeUp(7), EndDeviceListHref + "/"}} {
		if code := h.post(t, c.l); code != http.StatusCreated {
			t.Fatalf("registration of %s: %d", c.l, code)
		}
		node, err := f.Get(ctx, h.eds[c.l])
		if err != nil {
			t.Fatal(err)
		}
		f.set("", c.del)
		err = h.s.deleteEndDevice(ctx, &Request{Principal: operator, Node: node})
		f.set("", "")
		if (c.del == "") != (err == nil) {
			t.Fatalf("the operator deletes the EndDevice of %s (failing %q): %v", c.l, c.del, err)
		}
		if _, gerr := f.Get(ctx, recordPrefix+c.l.String()); c.del == "" && !errors.Is(gerr, ErrNoNode) {
			t.Fatalf("the record of a deleted EndDevice: %v", gerr)
		}
	}
}

// countFaults is a Store that counts the nodes of an owner, and fails to.
type countFaults struct{ Store }

func (countFaults) CountOwned(context.Context, string) (int, error) { return 0, errFault }

// A registration whose aggregator's resources the store fails to count
// fails.
func TestRegistrationWithACountThatFails(t *testing.T) {
	h := newOwnerHarness(t, Config{Store: countFaults{NewMemStore(nil)}})
	defer func() { _ = h.s.Close() }()
	if code := h.post(t, madeUp(0)); code != http.StatusInternalServerError {
		t.Fatalf("a registration whose count fails: %d", code)
	}
}
