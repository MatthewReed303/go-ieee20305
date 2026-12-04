// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"net/http"
	"testing"

	"github.com/otfabric/go-ieee20305/security"
)

// Config.MaxManagedDevices sets the cap of the devices an aggregator
// registers that the server was not given; those the operator assigned it
// do not count, a device the operator removes frees its place, and a
// negative cap is none.
func TestMaxManagedDevices(t *testing.T) {
	ctx := context.Background()
	h := newOwnerHarness(t, Config{MaxManagedDevices: 2})
	defer func() { _ = h.s.Close() }()
	for i := range 2 {
		if code := h.post(t, madeUp(i)); code != http.StatusCreated {
			t.Fatalf("registration %d: %d", i+1, code)
		}
	}
	if code := h.post(t, madeUp(2)); code != http.StatusForbidden {
		t.Fatalf("registration 3 with a cap of 2: %d, want 403", code)
	}
	assigned := security.LFDI{0xB0}
	if _, err := h.s.Admin().ProvisionDevice(ctx, DeviceSpec{LFDI: assigned, ManagedBy: h.agg}); err != nil {
		t.Fatal(err)
	}
	if code := h.post(t, assigned); code != http.StatusCreated {
		t.Fatalf("registration of a device the operator assigned, at the cap: %d", code)
	}
	if err := h.s.Admin().RemoveDevice(ctx, madeUp(0)); err != nil {
		t.Fatal(err)
	}
	if code := h.post(t, madeUp(2)); code != http.StatusCreated {
		t.Fatalf("registration after the operator removed one: %d", code)
	}

	none := newOwnerHarness(t, Config{MaxManagedDevices: -1})
	defer func() { _ = none.s.Close() }()
	for i := range 3 {
		if code := none.post(t, madeUp(i)); code != http.StatusCreated {
			t.Fatalf("registration %d without a cap: %d", i+1, code)
		}
	}
}
