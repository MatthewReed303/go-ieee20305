// SPDX-License-Identifier: MIT

package server

import (
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// failOnceMetrics ends its first OnEventTransition with runtime.Goexit, or
// a panic, and counts the others.
type failOnceMetrics struct {
	NopMetrics
	panics bool
	first  atomic.Bool
	calls  atomic.Int32
}

func (m *failOnceMetrics) OnEventTransition(string, schedule.Status, schedule.Status) {
	if m.first.CompareAndSwap(false, true) {
		if m.panics {
			panic("ended by the test")
		}
		runtime.Goexit()
	}
	m.calls.Add(1)
}

// recordHeldLogger blocks on the record of a callback that did not return
// normally, until open closes.
type recordHeldLogger struct {
	ieee20305.Logger
	open chan struct{}
	held atomic.Int32
}

func (l *recordHeldLogger) Errorf(f string, a ...any) {
	if strings.Contains(f, "did not return normally") || strings.Contains(fmt.Sprintf(f, a...), "ended by the test") {
		l.held.Add(1)
		<-l.open
	}
}

// C10. EventMetrics ends its goroutine (or panics) once, and the Logger
// blocks on the record of that: the later transitions are still told.
// Before v0.17.0 observe called the Logger before it started its
// replacement, and every later transition waited for it.
func TestEventMetricsFailureLogHoldsNoTransition(t *testing.T) {
	for _, panics := range []bool{false, true} {
		name := "Goexit"
		if panics {
			name = "panic"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &recordHeldLogger{Logger: ieee20305.NopLogger(), open: make(chan struct{})}
				m := &failOnceMetrics{panics: panics}
				s, err := New(Config{Metrics: m, Logger: l})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { close(l.open); _ = s.Close(); synctest.Wait() }()
				activeEvent(t, s, 1)
				synctest.Wait()
				for i := range 5 {
					activeEvent(t, s, 2+i)
				}
				synctest.Wait()
				if n := m.calls.Load(); n != 5 || l.held.Load() != 1 {
					t.Errorf("EventMetrics told of %d of 5 transitions after it failed once, while the Logger blocks on the record of that (%d records held; dropped %d)",
						n, l.held.Load(), s.Stats().DroppedEventTransitions)
				}
			})
		})
	}
}
