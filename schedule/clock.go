// SPDX-License-Identifier: MIT

package schedule

import "time"

// Clock is the time source of a Scheduler. Tests replace SystemClock with a
// clock they advance themselves.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// AfterFunc calls f in its own goroutine once d has elapsed, unless
	// the returned Stopper is stopped first. The Scheduler only asks for
	// d > 0. A test clock may call f from the goroutine that advances it.
	AfterFunc(d time.Duration, f func()) Stopper
}

// The Scheduler calls Now, AfterFunc and Stop with no lock of its own
// held, on the goroutine of the method that needs them (or of the timer
// that fires). A Clock that blocks holds up only that call: the other
// methods and Close go on. A Clock may call the Scheduler. Close calls no
// method of a Clock: it stops only a timer of the operating system (a
// *time.Timer), and a timer of another Clock that fires after Close does
// nothing. Before v0.15.0 the Scheduler called them with its lock held.

// Stopper cancels a pending call of Clock.AfterFunc.
type Stopper interface {
	// Stop prevents the call if it has not happened yet, and reports
	// whether it did so.
	Stop() bool
}

// SystemClock is the Clock of the operating system: time.Now and
// time.AfterFunc.
var SystemClock Clock = systemClock{}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) AfterFunc(d time.Duration, f func()) Stopper { return time.AfterFunc(d, f) }
