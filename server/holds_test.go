// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	examples "github.com/otfabric/go-ieee20305/internal/examples/ieee20305"
	"github.com/otfabric/go-ieee20305/server"
)

// gateStore holds the first Put under an armed prefix until it is opened,
// and counts the calls of Hrefs and Members. It is no OwnerCounter: the
// server counts the resources of a device by reading the store.
type gateStore struct {
	server.Store
	hrefs, members atomic.Int64
	mu             sync.Mutex
	prefix         string
	entered, open  chan struct{}
}

func (g *gateStore) arm(prefix string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.prefix, g.entered, g.open = prefix, make(chan struct{}), make(chan struct{})
}

func (g *gateStore) Put(ctx context.Context, n *server.Node) error {
	g.mu.Lock()
	held := g.prefix != "" && strings.HasPrefix(n.Href, g.prefix)
	entered, open := g.entered, g.open
	if held {
		g.prefix = ""
	}
	g.mu.Unlock()
	if held {
		close(entered)
		<-open
	}
	return g.Store.Put(ctx, n)
}

func (g *gateStore) Hrefs(ctx context.Context) ([]string, error) {
	g.hrefs.Add(1)
	return g.Store.Hrefs(ctx)
}

func (g *gateStore) Members(ctx context.Context, list string) ([]*server.Node, error) {
	g.members.Add(1)
	return g.Store.Members(ctx, list)
}

// deviceMirror is a MirrorUsagePoint of the device name, with one
// MirrorMeterReading of readings Readings in one set.
func deviceMirror(h *harness, name string, id byte, readings int) *ieee20305.MirrorUsagePoint {
	m := &ieee20305.MirrorUsagePoint{}
	l := h.id(name)
	m.DeviceLFDI = l[:]
	m.MRID = mrid(id, 0)
	m.RoleFlags = []byte{0, 1}
	m.Status = 1
	if readings == 0 {
		return m
	}
	set := ieee20305.MirrorReadingSet{}
	set.MRID = mrid(id, 1)
	set.TimePeriod = ieee20305.DateTimeInterval{Duration: 1, Start: 1}
	for i := range readings {
		v := ieee20305.Int48(i)
		set.Reading = append(set.Reading, ieee20305.Reading{ReadingBase: ieee20305.ReadingBase{Value: &v}})
	}
	mmr := ieee20305.MirrorMeterReading{}
	mmr.MRID = mrid(id, 2)
	mmr.MirrorReadingSet = []ieee20305.MirrorReadingSet{set}
	m.MirrorMeterReading = []ieee20305.MirrorMeterReading{mmr}
	return m
}

// deviceResponse is a Response of the device name to the subject subj.
func deviceResponse(t *testing.T, h *harness, name string, subj byte) []byte {
	r := examples.DERControlResponse(1)
	l := h.id(name)
	r.EndDeviceLFDI = l[:]
	r.Subject = []byte{subj}
	return marshal(t, r)
}

// holdsHarness is a mirrorHarness with the devices c and d as well, and a
// ResponseSet; it returns the href of its ResponseList.
func holdsHarness(t *testing.T, g *gateStore) (*harness, string) {
	t.Helper()
	h := newHarness(t, server.Config{Store: g}, "a", "b", "c", "d")
	ctx := context.Background()
	ad := h.srv.Admin()
	for _, n := range []string{"a", "b", "c", "d"} {
		if _, err := ad.ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id(n)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ad.Root(ctx, "MirrorUsagePointList", "/mup", &ieee20305.MirrorUsagePointList{}); err != nil {
		t.Fatal(err)
	}
	if err := ad.Root(ctx, "ResponseSetList", "/rsps", &ieee20305.ResponseSetList{}); err != nil {
		t.Fatal(err)
	}
	set, err := ad.Create(ctx, "/rsps", examples.ResponseSet(0), "")
	if err != nil {
		t.Fatal(err)
	}
	return h, set + "/rsp"
}

// C1. A Store held in the POST of one device, of a mirror or of a
// Response, holds the posts of no other device to the same list.
func TestAHeldPostHoldsNoOtherDevice(t *testing.T) {
	for _, c := range []struct {
		name string
		post func(t *testing.T, h *harness, rsp, device string, id byte) int
		held func(rsp string) string
	}{
		{"mirror", func(t *testing.T, h *harness, _, device string, id byte) int {
			st, _, _ := h.do(t, device, http.MethodPost, "/mup", marshal(t, deviceMirror(h, device, id, 0)))
			return st
		}, func(string) string { return "/mup/" }},
		{"Response", func(t *testing.T, h *harness, rsp, device string, id byte) int {
			st, _, _ := h.do(t, device, http.MethodPost, rsp, deviceResponse(t, h, device, id))
			return st
		}, func(rsp string) string { return rsp + "/" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := &gateStore{Store: server.NewMemStore(nil)}
			h, rsp := holdsHarness(t, g)
			g.arm(c.held(rsp))
			held := make(chan int, 1)
			go func() { held <- c.post(t, h, rsp, "a", 1) }()
			select {
			case <-g.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("the post of device a did not reach the Store")
			}
			others := make(chan int, 3)
			for i, d := range []string{"b", "c", "d"} {
				go func() { others <- c.post(t, h, rsp, d, byte(10+i)) }()
			}
			for range 3 {
				select {
				case st := <-others:
					if st != http.StatusCreated {
						t.Errorf("another device's post: %d, want 201", st)
					}
				case <-time.After(10 * time.Second):
					t.Error("another device's post waits for the Store held in device a's")
					close(g.open)
					<-held
					return
				}
			}
			close(g.open)
			if st := <-held; st != http.StatusCreated {
				t.Errorf("device a's post: %d, want 201", st)
			}
		})
	}
}

// A post of mirror readings counts the resources of its device once,
// whatever the number of items it creates: with a Store that is no
// OwnerCounter, each count reads the store.
func TestAMirrorPostCountsResourcesOnce(t *testing.T) {
	g := &gateStore{Store: server.NewMemStore(nil)}
	h, _ := holdsHarness(t, g)
	for _, k := range []int{1, 200} {
		g.hrefs.Store(0)
		if st, _, data := h.do(t, "a", http.MethodPost, "/mup", marshal(t, deviceMirror(h, "a", byte(k), k))); st != http.StatusCreated {
			t.Fatalf("%d readings: %d %s", k, st, data)
		}
		if n := g.hrefs.Load(); n != 1 {
			t.Errorf("a post of %d readings read the store %d times to count the resources, want 1", k, n)
		}
	}
}

// A client's post of mirror readings is bounded: beyond 4096 items, or
// Config.MaxListItems when greater, it is refused with 413 and stores
// nothing; an operator's is not bounded.
func TestAMirrorPostIsBounded(t *testing.T) {
	h := mirrorHarness(t, server.Config{})
	if st, _, data := h.do(t, "a", http.MethodPost, "/mup", marshal(t, deviceMirror(h, "a", 1, 4096))); st != http.StatusRequestEntityTooLarge {
		t.Errorf("a post of 4096 readings and their set: %d %s, want 413", st, data)
	}
	if st, _, _ := h.do(t, "a", http.MethodGet, "/mup", nil); st != http.StatusOK {
		t.Fatalf("GET /mup: %d", st)
	}
	if n := h.owned(t, "/mup", "a"); n != 0 {
		t.Errorf("the refused post stored %d mirrors", n)
	}
	if st, _, data := h.do(t, "a", http.MethodPost, "/mup", marshal(t, deviceMirror(h, "a", 1, 4092))); st != http.StatusCreated {
		t.Errorf("a post of 4096 items: %d %s, want 201", st, data)
	}
	mup := h.postMirror(t, "a", mrid(9, 9))
	list := &ieee20305.MirrorMeterReadingList{MirrorMeterReading: deviceMirror(h, "a", 2, 4096).MirrorMeterReading}
	if st, _, data := h.do(t, "a", http.MethodPost, mup, marshal(t, list)); st != http.StatusRequestEntityTooLarge {
		t.Errorf("a MirrorMeterReadingList of 4096 readings and their set: %d %s, want 413", st, data)
	}
	one := &deviceMirror(h, "a", 3, 4096).MirrorMeterReading[0]
	if st, _, data := h.do(t, "a", http.MethodPost, mup, marshal(t, one)); st != http.StatusRequestEntityTooLarge {
		t.Errorf("a MirrorMeterReading of 4096 readings and their set: %d %s, want 413", st, data)
	}
	big := mirrorHarness(t, server.Config{MaxListItems: 5000})
	if st, _, data := big.do(t, "a", http.MethodPost, "/mup", marshal(t, deviceMirror(big, "a", 1, 4096))); st != http.StatusCreated {
		t.Errorf("with MaxListItems 5000, a post of 4096 readings: %d %s, want 201", st, data)
	}
	if st, _, data := h.do(t, "op", http.MethodPost, "/mup", marshal(t, deviceMirror(h, "b", 4, 4096))); st != http.StatusCreated {
		t.Errorf("an operator's post of 4096 readings: %d %s, want 201", st, data)
	}
}

// Matching a change against the list subscriptions reads no store: a post
// reads the store as often with 50 subscriptions to its list as with none.
func TestMatchingAChangeReadsNoStore(t *testing.T) {
	var members []int64
	for _, subs := range []int{0, 50} {
		g := &gateStore{Store: server.NewMemStore(nil)}
		// No NotificationClient: no notification is sent, which would read
		// the list; the subscriptions, which the operator makes, are
		// matched all the same.
		h := newHarness(t, server.Config{Store: g, NotificationURIAllowed: allowAll}, "a", "c")
		ctx := context.Background()
		ad := h.srv.Admin()
		var edc string
		for _, n := range []string{"a", "c"} {
			ed, err := ad.ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id(n)})
			if err != nil {
				t.Fatal(err)
			}
			if n == "c" {
				edc = ed
			}
		}
		if err := ad.Root(ctx, "MirrorUsagePointList", "/mup", &ieee20305.MirrorUsagePointList{}); err != nil {
			t.Fatal(err)
		}
		for i := range subs {
			sub := &ieee20305.Subscription{NotificationURI: fmt.Sprintf("https://c.example/n%d", i), Limit: 1, Level: "+S1"}
			sub.SubscribedResource = "/mup"
			if _, err := ad.Create(ctx, edc+"/sub", sub, h.lfdi("c")); err != nil {
				t.Fatalf("subscription %d: %v", i, err)
			}
		}
		g.members.Store(0)
		if st, _, data := h.do(t, "a", http.MethodPost, "/mup", marshal(t, deviceMirror(h, "a", 1, 20))); st != http.StatusCreated {
			t.Fatalf("%d subscriptions: post: %d %s", subs, st, data)
		}
		members = append(members, g.members.Load())
	}
	if members[1] != members[0] {
		t.Errorf("a post read the members of lists %d times with 50 list subscriptions, %d times with none", members[1], members[0])
	}
}

// countingGate is a gateStore that is an OwnerCounter, as the default
// MemStore is, and holds the n-th Put after armN.
type countingGate struct {
	*gateStore
	puts atomic.Int64
	nth  atomic.Int64
}

func (c *countingGate) CountOwned(ctx context.Context, owner string) (int, error) {
	return c.gateStore.Store.(server.OwnerCounter).CountOwned(ctx, owner)
}

func (c *countingGate) armN(n int64) {
	c.arm("")
	c.puts.Store(0)
	c.nth.Store(n)
}

func (c *countingGate) Put(ctx context.Context, n *server.Node) error {
	if k := c.nth.Load(); k > 0 && c.puts.Add(1) == k {
		close(c.entered)
		<-c.open
	}
	return c.gateStore.Put(ctx, n)
}

// C1. The default MemStore (an OwnerCounter): while one device's long post
// of mirror readings is halfway through, another device's post of a
// mirror does not wait for it.
func TestALongMirrorPostHoldsNoOtherDevice(t *testing.T) {
	g := &countingGate{gateStore: &gateStore{Store: server.NewMemStore(nil)}}
	h := newHarness(t, server.Config{Store: g}, "a", "b")
	ctx := context.Background()
	for _, n := range []string{"a", "b"} {
		if _, err := h.srv.Admin().ProvisionDevice(ctx, server.DeviceSpec{LFDI: h.id(n)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.srv.Admin().Root(ctx, "MirrorUsagePointList", "/mup", &ieee20305.MirrorUsagePointList{}); err != nil {
		t.Fatal(err)
	}
	body := marshal(t, deviceMirror(h, "a", 1, 4000))
	g.armN(2000) // halfway through the readings of a
	held := make(chan int, 1)
	go func() {
		st, _, _ := h.do(t, "a", http.MethodPost, "/mup", body)
		held <- st
	}()
	select {
	case <-g.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("the long post did not reach its 2000th Put")
	}
	other := make(chan int, 1)
	go func() {
		st, _, _ := h.do(t, "b", http.MethodPost, "/mup", marshal(t, deviceMirror(h, "b", 2, 0)))
		other <- st
	}()
	waited := false
	select {
	case st := <-other:
		if st != http.StatusCreated {
			t.Errorf("device b's post: %d, want 201", st)
		}
	case <-time.After(10 * time.Second):
		t.Error("device b's post waits for device a's long post")
		waited = true
	}
	close(g.open)
	if st := <-held; st != http.StatusCreated {
		t.Errorf("device a's post: %d, want 201", st)
	}
	if waited {
		<-other
	}
}
