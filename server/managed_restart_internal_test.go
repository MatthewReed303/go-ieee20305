// SPDX-License-Identifier: MIT

package server

import (
	"maps"
	"net/http"
	"testing"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

// restart returns a harness of a new server with cfg, whose Store is that
// of h, as after a restart with a persistent store: the operator
// provisions the aggregator again, as it does at each start.
func (h *ownerHarness) restart(t *testing.T, cfg Config) *ownerHarness {
	t.Helper()
	_ = h.s.Close()
	h2 := newOwnerHarnessOf(t, cfg, h.aggCert)
	maps.Copy(h2.eds, h.eds)
	return h2
}

// aggregator is the principal of the aggregator of h.
func (h *ownerHarness) aggregator() Principal {
	return Principal{LFDI: h.agg, SFDI: h.agg.SFDI(), Edition: ieee20305.Edition2023, Role: RoleAggregator}
}

// itself is the principal of the device l.
func itself(l security.LFDI) Principal {
	return Principal{LFDI: l, SFDI: l.SFDI(), Edition: ieee20305.Edition2023}
}

// The devices an aggregator registered stay its own after a restart with a
// persistent store: it still acts for them, they still count against its
// cap of registrations, and it registers no 1001st.
func TestRegistrationsOfAnAggregatorAfterARestart(t *testing.T) {
	store := NewMemStore(nil)
	h := newOwnerHarness(t, Config{Store: store})
	for i := range 1000 {
		if code := h.post(t, madeUp(i)); code != http.StatusCreated {
			t.Fatalf("registration %d: %d", i+1, code)
		}
	}
	h = h.restart(t, Config{Store: store})
	defer func() { _ = h.s.Close() }()
	if err := h.logEvent(t, h.aggregator(), madeUp(0)); err != nil {
		t.Fatalf("the aggregator posts for a device it registered, after the restart: %v", err)
	}
	if code := h.post(t, madeUp(1000)); code != http.StatusForbidden {
		t.Fatalf("registration 1001 after the restart: %d, want 403", code)
	}
}

// After a restart, the devices an aggregator registered still share its
// budget: once one used it up, another is refused too.
func TestDevicesOfAnAggregatorShareItsBudgetAfterARestart(t *testing.T) {
	probe := newOwnerHarness(t, Config{})
	k := probe.countOwned(t, probe.agg)
	_ = probe.s.Close()
	cfg := Config{Store: NewMemStore(nil), MaxDeviceResources: k + 2*(k+1) + 10}
	h := newOwnerHarness(t, cfg)
	for i := range 2 {
		if code := h.post(t, madeUp(i)); code != http.StatusCreated {
			t.Fatalf("registration %d: %d", i+1, code)
		}
	}
	h = h.restart(t, cfg)
	defer func() { _ = h.s.Close() }()
	for posted := 0; ; posted++ {
		err := h.logEvent(t, h.aggregator(), madeUp(0))
		if refusedForResources(err) {
			break
		}
		if err != nil || posted > 10 {
			t.Fatalf("post %d: %v", posted+1, err)
		}
	}
	if err := h.logEvent(t, h.aggregator(), madeUp(1)); !refusedForResources(err) {
		t.Fatalf("a post for another device of the aggregator, its budget used up: %v", err)
	}
}
