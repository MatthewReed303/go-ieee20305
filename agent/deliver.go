// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"slices"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/lane"
)

// observeQueue bounds the log records and Metrics.OnPoll and OnResponse
// calls that wait for the agent's observation goroutine; beyond it they are dropped and
// counted (DroppedObservations).
const observeQueue = 64

// pollCallbackWait bounds how long a poll waits for OnAssignments, OnFile
// or OnDefaultDERControl, which run on the agent's delivery goroutine. A
// call that has not returned by then goes on there; the poll goes on
// without its result (a later error is logged), and the polls that come
// while it runs do not wait for it: they leave the latest value for it.
var pollCallbackWait = 10 * time.Second

// newLanes starts the agent's two lanes: the observation lane runs its
// Logger and Metrics.OnPoll and OnResponse, the delivery lane OnAssignments, OnFile and
// OnDefaultDERControl. Neither Run's loop nor a function set's goroutine
// runs them.
func (a *Agent) newLanes(inner ieee20305.Logger) {
	start := func() lane.Worker { return a.goroutines.Start() }
	a.obs = lane.New(lane.Options{Size: observeQueue, Start: start, OnGoexit: func() {
		inner.Errorf("the Logger, Metrics.OnPoll or Metrics.OnResponse did not return normally (runtime.Goexit): its record is lost")
	}})
	// One call of each kind at most is queued or running (await).
	a.deliveries = lane.New(lane.Options{Size: 3, Start: start})
}

// closeLanes stops the lanes: each runs what it has queued, as code of the
// application that Close does not wait for, and ends.
func (a *Agent) closeLanes() {
	a.obs.Close()
	a.deliveries.Close()
	if a.clockReads != nil {
		a.clockReads.Close()
	}
}

// readClock has Config.Clock read on its own lane, which the caller does
// not wait for: the time of the events follows it (eventTime). A reading
// queued already makes this one needless.
func (a *Agent) readClock() {
	if a.clockReads == nil {
		return
	}
	a.clockReads.Do(func() {
		defer callback.Rescue(a.log, "Config.Clock")
		a.eventTime.Set(a.cfg.Clock.Now())
	})
}

// DroppedObservations returns the log records and Metrics.OnPoll and
// OnResponse (since v0.17.0) calls
// the agent dropped because observeQueue (64) of them already waited for
// the Logger or the Metrics, or because the agent was closed (since
// v0.17.0). Since v0.15.0.
func (a *Agent) DroppedObservations() uint64 { return a.obs.Dropped() }

// onPoll reports a poll to Metrics.OnPoll on the observation lane.
func (a *Agent) onPoll(d time.Duration, err error) {
	a.obs.Do(func() { a.cfg.Metrics.OnPoll(d, err) })
}

// delivery is one kind of call of the delivery lane. Its fields are
// guarded by Agent.mu.
type delivery struct {
	name string
	// busy: a call is queued or running; again: a poll left a newer value
	// for it, which it delivers once it returns.
	busy, again bool
	// waiter is the poll that waits for the result of the call, if any.
	waiter chan error
}

// await has run, the call of d with the latest value, on the delivery
// lane, and waits for its error for pollCallbackWait at most, within ctx.
// When a call of d is running, await leaves the latest value to it and
// returns nil at once.
func (a *Agent) await(ctx context.Context, d *delivery, run func() error) error {
	res := make(chan error, 1)
	a.mu.Lock()
	if d.busy {
		d.again = true
		a.mu.Unlock()
		return nil
	}
	d.busy, d.waiter = true, res
	a.mu.Unlock()
	if !a.deliveries.Do(func() { a.deliver(d, run) }) {
		a.mu.Lock()
		d.busy, d.waiter = false, nil
		a.mu.Unlock()
		return errClosed
	}
	t := time.NewTimer(pollCallbackWait)
	defer t.Stop()
	var err error
	select {
	case err = <-res:
		return err
	case <-ctx.Done():
		err = ctx.Err()
	case <-t.C:
		a.log.Warnf("%s has not returned after %v: the poll goes on without it", d.name, pollCallbackWait)
	}
	a.mu.Lock()
	if d.waiter == res {
		d.waiter = nil
	}
	a.mu.Unlock()
	select {
	case got := <-res: // it returned meanwhile
		return got
	default:
		return err
	}
}

// deliver runs the call of d on the delivery lane, again while the polls
// leave newer values, and hands its first error to the poll that waits,
// or logs it when none does. A call that ends the goroutine
// (runtime.Goexit) is answered as an error.
func (a *Agent) deliver(d *delivery, run func() error) {
	returned := false
	report := func(err error) {
		a.mu.Lock()
		w := d.waiter
		d.waiter = nil
		a.mu.Unlock()
		switch {
		case w != nil:
			w <- err
		case err != nil:
			a.log.Warnf("%s: %v", d.name, err)
		}
	}
	defer func() {
		if !returned {
			report(&callback.Error{Callback: d.name, Value: "runtime.Goexit"})
			a.mu.Lock()
			d.busy, d.again = false, false
			a.mu.Unlock()
		}
	}()
	for {
		report(run())
		a.mu.Lock()
		again := d.again
		d.again = false
		if !again {
			d.busy = false
		}
		a.mu.Unlock()
		if !again {
			returned = true
			return
		}
	}
}

// deliverAssignments has OnAssignments called with the latest assignments
// (await).
func (a *Agent) deliverAssignments(ctx context.Context, fsas []*ieee20305.FunctionSetAssignments) error {
	a.mu.Lock()
	a.nextAssignments = fsas
	a.mu.Unlock()
	return a.await(ctx, &a.assignments, func() error {
		a.mu.Lock()
		fsas := a.nextAssignments
		a.mu.Unlock()
		return a.call("Config.OnAssignments", func() error { return a.cfg.OnAssignments(a.ctx, fsas) })
	})
}

// deliverDefault has OnDefaultDERControl called with the latest
// DefaultDERControl (await).
func (a *Agent) deliverDefault(ctx context.Context, d any) error {
	a.mu.Lock()
	a.nextDefault = d
	a.mu.Unlock()
	return a.await(ctx, &a.defaults, func() error {
		a.mu.Lock()
		d := a.nextDefault
		a.mu.Unlock()
		return a.call("Config.OnDefaultDERControl", func() error { return a.cfg.OnDefaultDERControl(a.ctx, d) })
	})
}

// deliverFiles has OnFile called with the Files queued (await), one at a
// time, in the order of their keys, until one fails: that one and those
// after it are offered again.
func (a *Agent) deliverFiles(ctx context.Context) error {
	return a.await(ctx, &a.fileCalls, func() error {
		for {
			a.mu.Lock()
			keys := make([]string, 0, len(a.nextFiles))
			for k := range a.nextFiles {
				keys = append(keys, k)
			}
			if len(keys) == 0 {
				a.mu.Unlock()
				return nil
			}
			key := slices.Min(keys)
			f := a.nextFiles[key]
			a.mu.Unlock()
			err := a.call("Config.OnFile", func() error { return a.cfg.OnFile(a.ctx, f) })
			a.mu.Lock()
			if a.nextFiles[key] == f {
				delete(a.nextFiles, key)
				if err == nil {
					a.files[key] = true
				}
			}
			a.mu.Unlock()
			if err != nil {
				return err
			}
		}
	})
}
