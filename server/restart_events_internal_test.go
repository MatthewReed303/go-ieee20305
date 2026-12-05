// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// A server started over the store of another schedules the events in it:
// an event that started while no server ran becomes Active, a cancelled
// one stays cancelled, and one that ended longer than EventRetention ago
// is left out. Before v0.17.0 it scheduled none of them, and each kept the
// status the last server wrote until it changed.
func TestEventsOfTheStoreAreScheduledAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := NewMemStore(nil)
		s1, err := New(Config{Store: st, EventRetention: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		a := s1.Admin()
		if err := a.Root(ctx, "DERProgramList", "/derp", &ieee20305.DERProgramList{}); err != nil {
			t.Fatal(err)
		}
		prog, err := a.Create(ctx, "/derp", &ieee20305.DERProgram{}, "")
		if err != nil {
			t.Fatal(err)
		}
		create := func(mrid byte, start time.Duration, dur uint32) string {
			c := &ieee20305.DERControl{}
			c.MRID = ieee20305.MRIDType{mrid}
			c.Interval = ieee20305.DateTimeInterval{Start: ieee20305.TimeType(time.Now().Add(start).Unix()), Duration: ieee20305.UInt32(dur)}
			href, err := a.Create(ctx, prog+"/derc", c, "")
			if err != nil {
				t.Fatal(err)
			}
			return href
		}
		later := create(1, 10*time.Second, 3600)
		cancelled := create(2, 10*time.Second, 3600)
		old := create(3, -3*time.Hour, 60)
		if err := a.CancelEvent(ctx, cancelled, false); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		_ = s1.Close()
		synctest.Wait()
		s2, err := New(Config{Store: st, EventRetention: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s2.Close(); synctest.Wait() }()
		known := map[string]bool{}
		for _, ev := range s2.events.sched.Events() {
			known[ev.MRID] = true
		}
		if !known[later] || !known[cancelled] || known[old] {
			t.Errorf("the scheduler of the new server knows %v; want %s and %s, not %s (ended 3h ago)", known, later, cancelled, old)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if !active(t, s2, later) {
			t.Errorf("after 1m: %s, started 50s ago, is not Active on the server started over the same store", later)
		}
		n, err := s2.Admin().Get(ctx, cancelled)
		if err != nil {
			t.Fatal(err)
		}
		if got := n.Value.(*ieee20305.DERControl).EventStatus.CurrentStatus; got != ieee20305.UInt8(schedule.Cancelled) {
			t.Errorf("the cancelled event has status %d after the restart", got)
		}
	})
}

// hrefsFailingStore fails Hrefs.
type hrefsFailingStore struct{ Store }

var errHrefs = errors.New("hrefs failed")

func (hrefsFailingStore) Hrefs(context.Context) ([]string, error) { return nil, errHrefs }

// A store that cannot list its hrefs fails New.
func TestNewFailsWhenTheEventsCannotBeLoaded(t *testing.T) {
	if _, err := New(Config{Store: hrefsFailingStore{NewMemStore(nil)}}); !errors.Is(err, errHrefs) {
		t.Fatalf("New = %v, want the error of Hrefs", err)
	}
}
