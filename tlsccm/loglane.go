// SPDX-License-Identifier: MIT

package tlsccm

import (
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
)

// logLaneSize is how many entries a logLane keeps for its Logger: one more
// is dropped, and counted.
const logLaneSize = 64

// logCloseWait is how long Close waits for a call of the Logger in
// progress before it abandons it.
var logCloseWait = time.Second

// logEntry is a Warn entry: the format and its arguments, plain values.
type logEntry struct {
	format string
	args   []any
}

// logLane calls a Logger at Warn on a goroutine of its own, in order, so
// that the goroutines of a listener never wait for it. An entry that finds
// the lane full is dropped and counted, and the next entry logged is
// followed by the number dropped since. A call of the Logger that panics
// loses its entry; one that calls runtime.Goexit ends the goroutine, which
// starts again. Both are counted.
//
// A nil *logLane logs nothing.
type logLane struct {
	log     ieee20305.Logger
	entries chan logEntry
	stop    chan struct{}
	done    chan struct{} // closed when the lane's goroutine has ended
	once    sync.Once

	dropped   atomic.Uint64 // entries that found the lane full
	failed    atomic.Uint64 // calls of the Logger that did not return normally
	abandoned atomic.Uint64 // closes that returned during a call of the Logger
}

func newLogLane(log ieee20305.Logger) *logLane {
	q := &logLane{log: log, entries: make(chan logEntry, logLaneSize), stop: make(chan struct{}), done: make(chan struct{})}
	go q.run(0)
	return q
}

// warnf queues an entry, or drops it when the lane is full. It never
// waits.
func (q *logLane) warnf(format string, args ...any) {
	if q == nil {
		return
	}
	select {
	case q.entries <- logEntry{format, args}:
	default:
		q.dropped.Add(1)
	}
}

// run calls the Logger with the entries until the lane is closed, and then
// with those left. reported is the number of dropped entries logged so far.
func (q *logLane) run(reported uint64) {
	ended := false
	defer func() {
		if ended {
			close(q.done)
			return
		}
		// runtime.Goexit in the Logger: the lane goes on, on a new
		// goroutine.
		q.failed.Add(1)
		go q.run(reported)
	}()
	for {
		select {
		case e := <-q.entries:
			reported = q.write(e, reported)
		case <-q.stop:
			for {
				select {
				case e := <-q.entries:
					reported = q.write(e, reported)
				default:
					ended = true
					return
				}
			}
		}
	}
}

// write logs e and, when entries were dropped since reported, how many.
func (q *logLane) write(e logEntry, reported uint64) uint64 {
	q.call(e)
	if d := q.dropped.Load(); d != reported {
		q.call(logEntry{"%d entries were not logged: the Logger did not keep up", []any{d - reported}})
		return d
	}
	return reported
}

// call calls the Logger: an entry whose call panics is lost.
func (q *logLane) call(e logEntry) {
	defer func() {
		if recover() != nil {
			q.failed.Add(1)
		}
	}()
	q.log.Warnf(e.format, e.args...)
}

// close stops the lane once the entries it holds are logged, and waits for
// that for at most logCloseWait: a call of the Logger still in progress
// then is abandoned, and counted; the goroutine ends when it returns.
func (q *logLane) close() {
	if q == nil {
		return
	}
	q.once.Do(func() { close(q.stop) })
	t := time.NewTimer(logCloseWait)
	defer t.Stop()
	select {
	case <-q.done:
	case <-t.C:
		q.abandoned.Add(1)
	}
}
