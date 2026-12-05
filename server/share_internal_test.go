// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

// listeners is the Transport of a NotificationClient for the listeners of
// devices, without a network: a POST to a host "held.example" waits until
// release is closed or its context ends; any other is answered 201.
type listeners struct {
	release chan struct{}
	held    chan string // the URLs of the POSTs that wait
	got     chan string // the URLs of the POSTs answered 201
}

func (l *listeners) RoundTrip(r *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, r.Body)
	_ = r.Body.Close()
	if r.URL.Host == "held.example" {
		l.held <- r.URL.String()
		select {
		case <-l.release:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	} else {
		l.got <- r.URL.String()
	}
	return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
}

// failures is a NotificationRetry that passes on each failed attempt and
// retries none.
type failures chan error

func (f failures) ShouldRetry(_ int, err error) (bool, time.Duration) {
	f <- err
	return false, 0
}

// shareHarness is a server whose NotificationWorkers is 4, so that an
// owner has one slot, with a device of each LFDI.
type shareHarness struct {
	s   *Server
	ls  *listeners
	eds map[security.LFDI]string
}

func newShareHarness(t *testing.T, retry ieee20305.RetryPolicy, lfdis ...security.LFDI) *shareHarness {
	t.Helper()
	ls := &listeners{release: make(chan struct{}), held: make(chan string, 16), got: make(chan string, 16)}
	s, err := New(Config{NotificationClient: &http.Client{Transport: ls}, NotificationWorkers: 4,
		NotificationURIAllowed: func(*url.URL) bool { return true }, NotificationRetry: retry})
	if err != nil {
		t.Fatal(err)
	}
	h := &shareHarness{s: s, ls: ls, eds: map[security.LFDI]string{}}
	for _, l := range lfdis {
		ed, err := s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: l})
		if err != nil {
			t.Fatal(err)
		}
		h.eds[l] = ed
	}
	return h
}

// subscribe makes n subscriptions of the device to its EndDevice, notified
// at host.
func (h *shareHarness) subscribe(t *testing.T, l security.LFDI, n int, host string) {
	t.Helper()
	ed := h.eds[l]
	for i := range n {
		doc := &ieee20305.Subscription{NotificationURI: fmt.Sprintf("https://%s/n%d", host, i), Limit: 1, Level: "+S1"}
		doc.SubscribedResource = ed
		if _, err := h.s.Admin().Create(context.Background(), ed+"/sub", doc, l.String()); err != nil {
			t.Fatal(err)
		}
	}
}

// change changes the EndDevice of the device, which notifies its
// subscriptions.
func (h *shareHarness) change(t *testing.T, l security.LFDI) {
	t.Helper()
	ctx := context.Background()
	n, err := h.s.Admin().Get(ctx, h.eds[l])
	if err != nil {
		t.Fatal(err)
	}
	n.Value.(*ieee20305.EndDevice).ChangedTime++
	if err := h.s.Admin().Put(ctx, n); err != nil {
		t.Fatal(err)
	}
}

var otherLFDI = security.LFDI{0x44, 0x55, 0x66}

// C5: the deliveries of one device whose listener does not answer hold one
// slot, its share, however many subscriptions it has: another device is
// notified at once. Its other attempts fail when their wait for a slot
// ends, with an error that matches ErrUnavailable, and are counted.
func TestNotificationShareOfOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		retried := make(failures, 16)
		h := newShareHarness(t, retried, testLFDI, otherLFDI)
		defer func() { _ = h.s.Close() }()
		h.subscribe(t, testLFDI, 4, "held.example")
		h.subscribe(t, otherLFDI, 1, "device.example")
		start := time.Now()
		h.change(t, testLFDI)
		synctest.Wait()
		if n := len(h.ls.held); n != 1 {
			t.Fatalf("%d deliveries of one device in progress, want its share, 1", n)
		}
		h.change(t, otherLFDI)
		synctest.Wait()
		if n := len(h.ls.got); n != 1 || time.Since(start) != 0 {
			t.Fatalf("the other device: %d notifications after %v", n, time.Since(start))
		}
		// The waiting attempts of the first device fail after the wait.
		for range 3 {
			if err := <-retried; !errors.Is(err, ieee20305.ErrUnavailable) || !errors.Is(err, errNoSlot) {
				t.Errorf("a waiting attempt failed with %v", err)
			}
		}
		if d := time.Since(start); d != h.s.notifier.slotWait {
			t.Errorf("the waiting attempts failed after %v, want %v", d, h.s.notifier.slotWait)
		}
		if st := h.s.Stats(); st.NotificationSlotTimeouts != 3 {
			t.Errorf("stats %+v", st)
		}
		close(h.ls.release)
		synctest.Wait()
		h.s.notifier.sharesMu.Lock()
		left := len(h.s.notifier.shares)
		h.s.notifier.sharesMu.Unlock()
		if left != 0 {
			t.Errorf("%d owners hold or wait for slots after the deliveries", left)
		}
	})
}

// C5: when every slot of the server is busy, an attempt fails once its
// wait ends; Close ends the deliveries in progress, and an attempt that
// waits for a slot of the server, at once.
func TestNotificationSlotWaitBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		retried := make(failures, 16)
		lfdis := []security.LFDI{{1}, {2}, {3}, {4}, {5}, {6}}
		h := newShareHarness(t, retried, lfdis...)
		defer func() { _ = h.s.Close() }()
		for _, l := range lfdis[:4] {
			h.subscribe(t, l, 1, "held.example")
			h.change(t, l)
		}
		synctest.Wait()
		if n := len(h.ls.held); n != 4 {
			t.Fatalf("%d deliveries in progress, want 4", n)
		}
		start := time.Now()
		h.subscribe(t, lfdis[4], 1, "device.example")
		h.change(t, lfdis[4])
		if err := <-retried; !errors.Is(err, errNoSlot) || time.Since(start) != h.s.notifier.slotWait {
			t.Errorf("after %v: %v", time.Since(start), err)
		}
		h.subscribe(t, lfdis[5], 1, "device.example")
		h.change(t, lfdis[5])
		synctest.Wait()
		start = time.Now()
		_ = h.s.Close()
		if d := time.Since(start); d > closeDrainWait {
			t.Errorf("Close took %v, more than its drain", d)
		}
		if n := len(h.ls.got); n != 0 {
			t.Errorf("delivered %d", n)
		}
		if st := h.s.Stats(); st.NotificationSlotTimeouts != 1 {
			t.Errorf("stats %+v", st)
		}
	})
}

// C7, C11: a slot taken once Close has ended the notifier's context, as
// when a delivery that Close ended gives its slot back before the context
// of the attempt waiting for it has ended, starts nothing: the slots are
// given back and the attempt fails with the notifier's error.
func TestAcquireAfterClose(t *testing.T) {
	h := newShareHarness(t, ieee20305.NoRetry())
	_ = h.s.Close()
	release, err := h.s.notifier.acquire(context.Background(), "owner")
	if !errors.Is(err, context.Canceled) || release != nil {
		t.Fatalf("acquire after Close = %v", err)
	}
	if n := len(h.s.notifier.sem); n != 0 {
		t.Errorf("%d slots of the server held, want 0", n)
	}
	h.s.notifier.sharesMu.Lock()
	left := len(h.s.notifier.shares)
	h.s.notifier.sharesMu.Unlock()
	if left != 0 {
		t.Errorf("%d owners hold a share, want 0", left)
	}
}

// C11: an attempt that waits for a slot of its owner's share ends with
// its subscription: Close ends it at once, with the delivery that holds the
// share, and nothing is counted as a slot timeout.
func TestNotificationShareWaitEndsWithClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newShareHarness(t, ieee20305.NoRetry(), testLFDI)
		h.subscribe(t, testLFDI, 2, "held.example")
		h.change(t, testLFDI)
		synctest.Wait()
		if n := len(h.ls.held); n != 1 {
			t.Fatalf("%d deliveries in progress, want 1", n)
		}
		start := time.Now()
		_ = h.s.Close()
		if d := time.Since(start); d > closeDrainWait {
			t.Errorf("Close took %v, more than its drain", d)
		}
		if st := h.s.Stats(); st.NotificationSlotTimeouts != 0 {
			t.Errorf("stats %+v", st)
		}
	})
}

// C6: the slots of an owner come back when its deliveries end: the next
// change of the device is delivered, and no owner is left holding one.
func TestNotificationShareReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newShareHarness(t, ieee20305.NoRetry(), testLFDI)
		defer func() { _ = h.s.Close() }()
		h.subscribe(t, testLFDI, 3, "device.example")
		for round := 1; round <= 2; round++ {
			h.change(t, testLFDI)
			synctest.Wait()
			if n := len(h.ls.got); n != 3*round {
				t.Fatalf("round %d: %d notifications", round, n)
			}
		}
		h.s.notifier.sharesMu.Lock()
		left := len(h.s.notifier.shares)
		h.s.notifier.sharesMu.Unlock()
		if left != 0 {
			t.Errorf("%d owners hold or wait for slots after the deliveries", left)
		}
	})
}

// slowReceivers is the Transport of receivers that ignore the context of
// their request: a POST to "held.example" waits until open is closed,
// whatever its context; it records the time left to the request's
// deadline when it arrives. Any other is answered 201 and recorded.
type slowReceivers struct {
	open chan struct{}
	left chan time.Duration
	got  chan string
}

func (l *slowReceivers) RoundTrip(r *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, r.Body)
	_ = r.Body.Close()
	if r.URL.Host == "held.example" {
		d, ok := r.Context().Deadline()
		if !ok {
			d = time.Time{}
		}
		l.left <- time.Until(d)
		<-l.open
	} else {
		l.got <- r.URL.String()
	}
	return &http.Response{StatusCode: http.StatusCreated, Body: http.NoBody, Request: r}, nil
}

// C11, C5: receivers that hold every slot of the server and ignore the
// context of their requests do not extend Close. Each attempt has the
// notifier's timeout of one attempt as its deadline; Close returns at once,
// counts the held attempts as abandoned, and the attempt that waited for a
// slot posts nothing, during Close or after it, even once the held ones
// return and give their slots back.
func TestCloseWithSlowReceiversHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rcv := &slowReceivers{open: make(chan struct{}), left: make(chan time.Duration, 8), got: make(chan string, 8)}
		s, err := New(Config{NotificationClient: &http.Client{Transport: rcv}, NotificationWorkers: 4,
			NotificationURIAllowed: func(*url.URL) bool { return true }, NotificationRetry: ieee20305.NoRetry()})
		if err != nil {
			t.Fatal(err)
		}
		h := &shareHarness{s: s, eds: map[security.LFDI]string{}}
		lfdis := []security.LFDI{{1}, {2}, {3}, {4}, {5}}
		for _, l := range lfdis {
			ed, err := s.Admin().ProvisionDevice(context.Background(), DeviceSpec{LFDI: l})
			if err != nil {
				t.Fatal(err)
			}
			h.eds[l] = ed
		}
		for _, l := range lfdis[:4] {
			h.subscribe(t, l, 1, "held.example")
			h.change(t, l)
		}
		synctest.Wait()
		if n := len(rcv.left); n != 4 {
			t.Fatalf("%d attempts held, want 4", n)
		}
		for range 4 {
			if d := <-rcv.left; d != s.notifier.timeout {
				t.Errorf("an attempt's deadline is %v away, want the timeout of one attempt, %v", d, s.notifier.timeout)
			}
		}
		h.subscribe(t, lfdis[4], 1, "device.example")
		h.change(t, lfdis[4])
		synctest.Wait() // it waits for a slot of the server
		start := time.Now()
		if err := s.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		if d := time.Since(start); d > closeDrainWait {
			t.Errorf("Close took %v with the receivers held, more than its drain", d)
		}
		synctest.Wait()
		if n := s.AbandonedCallbacks(); n != 4 {
			t.Errorf("AbandonedCallbacks = %d with the receivers held after Close, want 4", n)
		}
		close(rcv.open)
		synctest.Wait()
		if n := len(rcv.got); n != 0 {
			t.Errorf("%d notifications posted after Close", n)
		}
		if n := s.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once the receivers returned, want 0", n)
		}
	})
}
