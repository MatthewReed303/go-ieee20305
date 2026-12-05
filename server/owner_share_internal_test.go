// SPDX-License-Identifier: MIT

package server

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

// ownerHarness is a server with the default 16 notification workers and
// an aggregator, whose requests carry the header X-Test-Peer: agg.
type ownerHarness struct {
	*shareHarness
	agg     security.LFDI
	aggCert *x509.Certificate
}

func newOwnerHarness(t *testing.T, cfg Config) *ownerHarness {
	t.Helper()
	ca, key, err := security.TestCA("owner share test CA")
	if err != nil {
		t.Fatal(err)
	}
	aggCert, _, err := security.TestDeviceCert(ca, key, "aggregator")
	if err != nil {
		t.Fatal(err)
	}
	return newOwnerHarnessOf(t, cfg, aggCert)
}

// newOwnerHarnessOf is newOwnerHarness with the aggregator of aggCert.
func newOwnerHarnessOf(t *testing.T, cfg Config, aggCert *x509.Certificate) *ownerHarness {
	t.Helper()
	ls := &listeners{release: make(chan struct{}), held: make(chan string, 64), got: make(chan string, 64)}
	cfg.NotificationClient = &http.Client{Transport: ls}
	cfg.NotificationURIAllowed = func(*url.URL) bool { return true }
	// The aggregator registers devices the server was not given.
	cfg.AggregatorFirstClaim = true
	cfg.PeerCertificates = func(r *http.Request) ([]*x509.Certificate, error) {
		if r.Header.Get("X-Test-Peer") == "agg" {
			return []*x509.Certificate{aggCert}, nil
		}
		return nil, nil
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h := &ownerHarness{shareHarness: &shareHarness{s: s, ls: ls, eds: map[security.LFDI]string{}}, agg: security.CertificateLFDI(aggCert), aggCert: aggCert}
	if _, err := s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: h.agg, Role: RoleAggregator}); err != nil {
		t.Fatal(err)
	}
	return h
}

// register has the aggregator register an EndDevice for l, an LFDI the
// server was not given, as Config.AggregatorFirstClaim lets it.
func (h *ownerHarness) register(t *testing.T, l security.LFDI) {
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
	if rec.Code != http.StatusCreated {
		t.Fatalf("the aggregator registers %s: %d %s", l, rec.Code, rec.Body)
	}
	h.eds[l] = rec.Header().Get("Location")
}

// provision gives the server a device of its own, which no aggregator
// manages.
func (h *ownerHarness) provision(t *testing.T, l security.LFDI) {
	t.Helper()
	ed, err := h.s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: l})
	if err != nil {
		t.Fatal(err)
	}
	h.eds[l] = ed
}

// heldBy counts the deliveries in progress (at held.example) by the tag of
// their URL, and empties h.ls.held.
func (h *ownerHarness) heldBy() map[string]int {
	out := map[string]int{}
	for {
		select {
		case u := <-h.ls.held:
			tag, _, _ := strings.Cut(strings.TrimPrefix(u, "https://held.example/"), "/")
			out[tag]++
		default:
			return out
		}
	}
}

// subscribeTagged makes n subscriptions of the device l to its EndDevice,
// notified at held.example under tag.
func (h *ownerHarness) subscribeTagged(t *testing.T, l security.LFDI, n int, tag string) {
	t.Helper()
	h.subscribe(t, l, n, "held.example/"+tag)
}

// invented returns the i-th LFDI an aggregator makes up.
func invented(i int) security.LFDI { return security.LFDI{0xA0, byte(i + 1)} }

// C5: an aggregator that registers EndDevices for 8 LFDIs it makes up, with
// subscriptions whose listeners do not answer, holds its share of the
// workers, 2 of 16, for itself and all of them together: a device of the
// server's own is notified at once.
func TestNotificationShareOfAnAggregator(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newOwnerHarness(t, Config{NotificationRetry: make(failures, 64)})
		defer func() { _ = h.s.Close() }()
		for i := range 8 {
			h.register(t, invented(i))
			h.subscribeTagged(t, invented(i), 2, "agg")
		}
		own := security.LFDI{0x0D}
		h.provision(t, own)
		h.subscribe(t, own, 1, "device.example")
		for i := range 8 {
			h.change(t, invented(i))
		}
		synctest.Wait()
		if held := h.heldBy(); held["agg"] != 2 {
			t.Fatalf("the aggregator's devices hold %d workers, want its share, 2", held["agg"])
		}
		h.change(t, own)
		synctest.Wait()
		if n := len(h.ls.got); n != 1 {
			t.Fatalf("the server's own device: %d notifications, want 1", n)
		}
		close(h.ls.release)
	})
}

// C5: it takes 8 owners to hold every worker: 8 devices no aggregator
// manages, each with more held subscriptions than its share, hold 2
// workers each, the 16; a ninth device waits.
func TestNotificationEightOwnersFillTheWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newOwnerHarness(t, Config{NotificationRetry: make(failures, 64)})
		defer func() { _ = h.s.Close() }()
		for i := range 9 {
			l := security.LFDI{0xC0, byte(i + 1)}
			h.provision(t, l)
			h.subscribeTagged(t, l, 4, fmt.Sprintf("d%d", i))
		}
		for i := range 8 {
			h.change(t, security.LFDI{0xC0, byte(i + 1)})
		}
		synctest.Wait()
		held := h.heldBy()
		for i := range 8 {
			if n := held[fmt.Sprintf("d%d", i)]; n != 2 {
				t.Errorf("device %d holds %d workers, want 2 (%v)", i, n, held)
			}
		}
		h.change(t, security.LFDI{0xC0, 9})
		synctest.Wait()
		if more := h.heldBy(); len(more) != 0 {
			t.Errorf("a ninth device got a worker with all 16 held: %v", more)
		}
		close(h.ls.release)
	})
}
