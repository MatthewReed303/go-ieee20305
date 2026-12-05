// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// onEventTimer reports whether the caller is the timer of the scheduler
// of the events, which serves every device.
func onEventTimer() bool { return onStack("schedule.(*Scheduler).fire") }

// timerHeldClock is a schedule.Clock of the application: the time of the
// bubble, whose Now blocks until open closes when the scheduler's timer
// calls it, and whose AfterFunc is counted.
type timerHeldClock struct {
	open   chan struct{}
	onTime atomic.Int32
	after  atomic.Int32
}

func (c *timerHeldClock) Now() time.Time {
	if onEventTimer() {
		c.onTime.Add(1)
		<-c.open
	}
	return time.Now()
}

func (c *timerHeldClock) AfterFunc(d time.Duration, f func()) schedule.Stopper {
	c.after.Add(1)
	return time.AfterFunc(d, f)
}

// C1. Config.Clock, or EventClock, is code of the application: the timer
// of the events, which serves every device, never calls it. A reading that
// would block there holds no event. Before v0.17.0 the timer read the
// clock, and an event that started 59m40s ago stayed Scheduled while the
// reading of another's start was held.
func TestEventTimerRunsNoApplicationClock(t *testing.T) {
	for _, which := range []string{"Clock", "EventClock"} {
		t.Run(which, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &timerHeldClock{open: make(chan struct{})}
				cfg := Config{Clock: c.Now}
				if which == "EventClock" {
					cfg = Config{EventClock: c}
				}
				s, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { close(c.open); _ = s.Close(); synctest.Wait() }()
				ctx := context.Background()
				a := s.Admin()
				if err := a.Root(ctx, "DERProgramList", "/derp", &ieee20305.DERProgramList{}); err != nil {
					t.Fatal(err)
				}
				prog, err := a.Create(ctx, "/derp", &ieee20305.DERProgram{}, "")
				if err != nil {
					t.Fatal(err)
				}
				create := func(i int, in time.Duration) string {
					d := &ieee20305.DERControl{}
					d.MRID = ieee20305.MRIDType{byte(i)}
					d.Interval = ieee20305.DateTimeInterval{Start: ieee20305.TimeType(time.Now().Add(in).Unix()), Duration: 3600}
					href, err := a.Create(ctx, prog+"/derc", d, "")
					if err != nil {
						t.Fatal(err)
					}
					return href
				}
				first := create(1, 10*time.Second)
				second := create(2, 20*time.Second)
				time.Sleep(time.Hour)
				synctest.Wait()
				if !active(t, s, first) || !active(t, s, second) {
					t.Errorf("events that started 59m50s and 59m40s ago: Active %v, %v (the clock was called %d times on the timer of the events)",
						active(t, s, first), active(t, s, second), c.onTime.Load())
				}
				if n := c.onTime.Load(); n != 0 {
					t.Errorf("the timer of the events called the clock %d times", n)
				}
				if n := c.after.Load(); n != 0 {
					t.Errorf("EventClock.AfterFunc called %d times", n)
				}
			})
		})
	}
}

// The time of the events follows Config.Clock as the requests read it: a
// clock an hour ahead makes an event that starts in half an hour by the
// operating system's clock Active at once.
func TestEventTimeFollowsTheClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New(Config{Clock: func() time.Time { return time.Now().Add(time.Hour) }})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close(); synctest.Wait() }()
		ctx := context.Background()
		a := s.Admin()
		if err := a.Root(ctx, "DERProgramList", "/derp", &ieee20305.DERProgramList{}); err != nil {
			t.Fatal(err)
		}
		prog, err := a.Create(ctx, "/derp", &ieee20305.DERProgram{}, "")
		if err != nil {
			t.Fatal(err)
		}
		d := &ieee20305.DERControl{}
		d.MRID = ieee20305.MRIDType{1}
		d.Interval = ieee20305.DateTimeInterval{Start: ieee20305.TimeType(time.Now().Add(30 * time.Minute).Unix()), Duration: 3600}
		href, err := a.Create(ctx, prog+"/derc", d, "")
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if !active(t, s, href) {
			t.Error("an event that started half an hour ago by Config.Clock is not Active")
		}
	})
}
