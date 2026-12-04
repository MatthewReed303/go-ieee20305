// SPDX-License-Identifier: MIT

package server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	ieee20305 "github.com/otfabric/go-ieee20305"
	examples "github.com/otfabric/go-ieee20305/internal/examples/ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

// post has the aggregator of h post an EndDevice for l, an LFDI the server
// was not given, and returns the status of the answer.
func (h *ownerHarness) post(t *testing.T, l security.LFDI) int {
	t.Helper()
	lfdi := ieee20305.HexBinary160(l[:])
	ed := &ieee20305.EndDevice{}
	ed.SFDI, ed.LFDI, ed.ChangedTime = ieee20305.SFDIType(l.SFDI()), &lfdi, 1
	body, err := ieee20305.Marshal(ed)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, EndDeviceListHref, bytes.NewReader(body))
	req.Header.Set("Content-Type", MediaType)
	req.Header.Set("X-Test-Peer", "agg")
	rec := httptest.NewRecorder()
	h.s.ServeHTTP(rec, req)
	if rec.Code == http.StatusCreated {
		h.eds[l] = rec.Header().Get("Location")
	}
	return rec.Code
}

// countOwned returns the number of nodes of the device l in the store of h.
func (h *ownerHarness) countOwned(t *testing.T, l security.LFDI) int {
	t.Helper()
	n, err := h.s.base().(OwnerCounter).CountOwned(context.Background(), l.String())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// logEvent has p post a LogEvent to the LogEventList of the device l.
func (h *ownerHarness) logEvent(t *testing.T, p Principal, l security.LFDI) error {
	t.Helper()
	list, err := h.s.store.Get(context.Background(), h.eds[l]+"/lel")
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.s.createDefault(context.Background(), &Request{Principal: p, Node: list, Doc: examples.LogEvent(0)})
	return err
}

// madeUp returns the i-th of many LFDIs an aggregator makes up.
func madeUp(i int) security.LFDI { return security.LFDI{0xA1, byte(i >> 8), byte(i)} }

// refusedForResources reports whether err is the refusal of a request for
// Config.MaxDeviceResources or Config.MaxManagedDevices.
func refusedForResources(err error) bool {
	he := asHTTPError(err)
	return err != nil && he.Status == http.StatusForbidden && errors.Is(err, errResourceLimit)
}

// An aggregator that registers EndDevices for LFDIs it makes up registers
// at most 1000 of them by default: the next is refused with 403, as a
// request beyond Config.MaxDeviceResources is, and counted.
func TestRegistrationsOfAnAggregatorCapped(t *testing.T) {
	h := newOwnerHarness(t, Config{})
	defer func() { _ = h.s.Close() }()
	for i := range 1000 {
		if code := h.post(t, madeUp(i)); code != http.StatusCreated {
			t.Fatalf("registration %d: %d", i+1, code)
		}
	}
	if code := h.post(t, madeUp(1000)); code != http.StatusForbidden {
		t.Fatalf("registration 1001: %d, want 403", code)
	}
	if n := h.s.Stats().RefusedResources; n != 1 {
		t.Fatalf("%d refused, want 1", n)
	}
}

// An aggregator and the EndDevices it registers have one budget of
// Config.MaxDeviceResources together: with room for the aggregator's own
// EndDevice and four more, each with the server's record of who manages
// it, the fifth it registers is refused.
func TestRegistrationsOfAnAggregatorWithinItsBudget(t *testing.T) {
	probe := newOwnerHarness(t, Config{})
	k := probe.countOwned(t, probe.agg) // an EndDevice with its parts
	_ = probe.s.Close()
	h := newOwnerHarness(t, Config{MaxDeviceResources: k + 4*(k+1)})
	defer func() { _ = h.s.Close() }()
	for i := range 4 {
		if code := h.post(t, madeUp(i)); code != http.StatusCreated {
			t.Fatalf("registration %d: %d", i+1, code)
		}
	}
	if code := h.post(t, madeUp(4)); code != http.StatusForbidden {
		t.Fatalf("registration 5, beyond the budget: %d, want 403", code)
	}
	if h.countOwned(t, madeUp(4)) != 0 {
		t.Fatal("the refused registration left resources")
	}
}

// The resources the devices of an aggregator own count against one budget:
// once one of them used it up, another is refused too; a device no
// aggregator manages keeps a budget of its own.
func TestDevicesOfAnAggregatorShareItsBudget(t *testing.T) {
	probe := newOwnerHarness(t, Config{})
	k := probe.countOwned(t, probe.agg)
	_ = probe.s.Close()
	h := newOwnerHarness(t, Config{MaxDeviceResources: 5*k + 10})
	defer func() { _ = h.s.Close() }()
	one, two, own := madeUp(0), madeUp(1), security.LFDI{0x0D}
	for _, l := range []security.LFDI{one, two} {
		if code := h.post(t, l); code != http.StatusCreated {
			t.Fatalf("registration of %s: %d", l, code)
		}
	}
	h.provision(t, own)
	agg := Principal{LFDI: h.agg, SFDI: h.agg.SFDI(), Edition: ieee20305.Edition2023, Role: RoleAggregator}
	posted := 0
	for {
		err := h.logEvent(t, agg, one)
		if refusedForResources(err) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if posted++; posted > 5*k+10 {
			t.Fatal("the aggregator's posts for one device were never refused")
		}
	}
	if err := h.logEvent(t, agg, two); !refusedForResources(err) {
		t.Fatalf("a post for another device of the aggregator, its budget used up: %v", err)
	}
	dev := Principal{LFDI: own, SFDI: own.SFDI(), Edition: ieee20305.Edition2023}
	for i := range posted + 1 {
		if err := h.logEvent(t, dev, own); err != nil {
			t.Fatalf("post %d of a device of its own: %v", i+1, err)
		}
	}
}
