// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

var thirdLFDI = security.LFDI{0x77, 0x88, 0x99}

// markUnrecorded makes the devices of lfdis devices the server has no
// record of, as after a restart over a store of v0.10.0.
func markUnrecorded(s *Server, lfdis ...security.LFDI) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range lfdis {
		d := s.devices[l.String()]
		d.Unrecorded = true
		s.setDeviceLocked(l.String(), d)
	}
}

// C3, C5. Devices the server has no record of are sent no notifications,
// counted (Stats.WithheldNotifications), until the operator provisions
// them: no attempt is made, so a listener of theirs that never answers
// holds nothing, and the notifications of another device go out at once.
// A cancellation withheld so deletes its subscription. Before v0.17.0
// their notifications were attempted, and those of every device with no
// record waited for one such listener.
func TestNoNotificationsToADeviceWithNoRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newShareHarness(t, make(failures, 64), testLFDI, otherLFDI, thirdLFDI)
		defer func() { close(h.ls.release); _ = h.s.Close(); synctest.Wait() }()
		markUnrecorded(h.s, testLFDI, otherLFDI)
		h.subscribe(t, testLFDI, 1, "held.example")
		h.subscribe(t, otherLFDI, 1, "device.example")
		h.subscribe(t, thirdLFDI, 1, "device.example")
		start := time.Now()
		h.change(t, testLFDI)
		h.change(t, otherLFDI)
		h.change(t, thirdLFDI)
		synctest.Wait()
		if n, m := len(h.ls.held), len(h.ls.got); n != 0 || m != 1 || time.Since(start) != 0 {
			t.Fatalf("after %v: %d deliveries held and %d made, want none held and the one of the recorded device", time.Since(start), n, m)
		}
		<-h.ls.got
		if n := h.s.Stats().WithheldNotifications; n != 2 {
			t.Errorf("WithheldNotifications = %d, want 2", n)
		}
		// Provisioned, a device is notified again.
		if _, err := h.s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: otherLFDI}); err != nil {
			t.Fatal(err)
		}
		h.change(t, otherLFDI)
		synctest.Wait()
		if n := len(h.ls.got); n != 1 {
			t.Errorf("%d notifications of the provisioned device, want 1", n)
		} else {
			<-h.ls.got
		}
		// A cancellation withheld deletes its subscription.
		ctx := context.Background()
		a := h.s.Admin()
		if err := a.Root(ctx, "Time", "/tm2", &ieee20305.Time{}); err != nil {
			t.Fatal(err)
		}
		doc := &ieee20305.Subscription{NotificationURI: "https://held.example/tm", Limit: 1, Level: "+S1"}
		doc.SubscribedResource = "/tm2"
		sub, err := a.Create(ctx, h.eds[testLFDI]+"/sub", doc, testLFDI.String())
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Delete(ctx, "/tm2"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := a.Get(ctx, sub); !errors.Is(err, ErrNoNode) {
			t.Errorf("the subscription whose cancellation was withheld: %v, want ErrNoNode", err)
		}
		if n := len(h.ls.held) + len(h.ls.got); n != 0 {
			t.Errorf("%d notifications to a device with no record", n)
		}
		if n := h.s.Stats().WithheldNotifications; n != 3 {
			t.Errorf("WithheldNotifications = %d, want 3", n)
		}
	})
}
