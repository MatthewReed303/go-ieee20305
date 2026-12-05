// SPDX-License-Identifier: MIT

// Package clocks keeps the time of a schedule.Scheduler that library
// goroutines drive (its timer, a poll loop) without calling a clock of the
// application on them: the operating system's clock, corrected by the
// offset of the last reading of the application's clock, which is taken
// where code of the application may run.
package clocks

import (
	"sync/atomic"
	"time"

	"github.com/otfabric/go-ieee20305/schedule"
)

// Offset is a schedule.Clock: the time of the operating system plus the
// offset Set last gave it, and timers of the operating system. Its zero
// value is the clock of the operating system. It runs no code of the
// application.
type Offset struct {
	off atomic.Int64 // nanoseconds
}

// Now returns the time of the operating system, corrected by the offset.
func (o *Offset) Now() time.Time { return time.Now().Add(time.Duration(o.off.Load())) }

// AfterFunc calls f in its own goroutine after d (time.AfterFunc).
func (o *Offset) AfterFunc(d time.Duration, f func()) schedule.Stopper {
	return time.AfterFunc(d, f)
}

// Set makes t, a reading of another clock taken just now, the time of o.
func (o *Offset) Set(t time.Time) { o.off.Store(int64(time.Until(t))) }
