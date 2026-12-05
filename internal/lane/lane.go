// SPDX-License-Identifier: MIT

// Package lane runs calls of application code that only observe, such as
// a Logger or a metrics hook, on a goroutine of their own, so that the
// goroutine that has something to report never runs them: it queues the
// call, and a call that finds the queue full is dropped and counted.
//
// The goroutine runs the calls one at a time, in order. While it runs one
// it counts as running application code (Worker.Enter): the owner's Close
// does not wait for it. A call that ends the goroutine (runtime.Goexit) is
// reported to OnGoexit, and the lane goes on on a new goroutine. Close
// stops taking calls; the goroutine runs those queued and ends. A
// Transient lane has a goroutine only while calls are queued, for an
// owner that has no Close.
package lane

import (
	"sync"
	"sync/atomic"
)

// Worker is the accounting of one goroutine of the lane for its owner.
type Worker interface {
	// Enter and Leave bracket a call of application code.
	Enter()
	Leave()
	// End is the end of the goroutine.
	End()
}

// Options configure a Lane.
type Options struct {
	// Size bounds the calls queued and not yet run.
	Size int
	// Start counts a new goroutine of the lane, before it starts.
	Start func() Worker
	// OnGoexit is told, on the new goroutine, that a call ended the last
	// one; nil for none.
	OnGoexit func()
	// Transient ends the goroutine when the queue is empty: Do starts a
	// new one for the next call.
	Transient bool
}

// Lane is a queue of calls and the goroutine that runs them.
type Lane struct {
	o       Options
	mu      sync.Mutex
	queue   []func()
	closed  bool
	wake    chan struct{}
	dropped atomic.Uint64
	done    chan struct{}
	// inCall is set while the goroutine runs a call; state is signalled
	// when it starts one (Stop).
	inCall bool
	state  chan struct{}
	// running is set while a goroutine of a Transient lane runs; doneOnce
	// closes done.
	running  bool
	doneOnce sync.Once
}

// New returns a Lane and starts its goroutine.
func New(o Options) *Lane {
	l := &Lane{o: o, wake: make(chan struct{}, 1), done: make(chan struct{}), state: make(chan struct{}, 1)}
	if !o.Transient {
		l.running = true
		l.start(false)
	}
	return l
}

func (l *Lane) start(exited bool) {
	w := l.o.Start()
	go l.run(w, exited)
}

// Do queues f, or drops and counts it when Size calls are queued, or
// after Close, and reports false. Before v0.17.0 a call after Close was
// not counted.
func (l *Lane) Do(f func()) bool {
	l.mu.Lock()
	if l.closed || len(l.queue) >= l.o.Size {
		l.mu.Unlock()
		l.dropped.Add(1)
		return false
	}
	l.queue = append(l.queue, f)
	idle := !l.running
	l.running = true
	l.mu.Unlock()
	if idle {
		l.start(false)
		return true
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
	return true
}

// Queued returns the calls queued and not yet run.
func (l *Lane) Queued() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.queue)
}

// Dropped returns the calls dropped because the queue was full, or the lane
// closed.
func (l *Lane) Dropped() uint64 { return l.dropped.Load() }

// Close stops taking calls. The goroutine runs those queued, and ends.
func (l *Lane) Close() {
	l.mu.Lock()
	l.closed = true
	idle := !l.running
	l.mu.Unlock()
	if idle {
		l.end()
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// Stop closes the lane and waits until its goroutine has ended, or runs
// a call: it never waits for a call, which goes on (with those queued
// after it) once Stop returns.
func (l *Lane) Stop() {
	l.Close()
	for {
		l.mu.Lock()
		in := l.inCall
		l.mu.Unlock()
		if in {
			return
		}
		select {
		case <-l.done:
			return
		case <-l.state:
		}
	}
}

// end closes done.
func (l *Lane) end() { l.doneOnce.Do(func() { close(l.done) }) }

// next returns the next call, or false once the lane is closed and its
// queue empty, or, Transient, once its queue is empty.
func (l *Lane) next() (func(), bool) {
	for {
		l.mu.Lock()
		if len(l.queue) > 0 {
			f := l.queue[0]
			l.queue[0] = nil
			l.queue = l.queue[1:]
			if len(l.queue) == 0 {
				l.queue = nil
			}
			l.mu.Unlock()
			return f, true
		}
		closed := l.closed
		if closed || l.o.Transient {
			l.running = false
			l.mu.Unlock()
			return nil, false
		}
		l.mu.Unlock()
		<-l.wake
	}
}

func (l *Lane) run(w Worker, exited bool) {
	returned, closed := false, false
	defer func() {
		if !returned {
			// A call ended the goroutine: the lane goes on on another,
			// which reports it unless that was the report itself.
			l.start(!exited)
		}
		w.End()
		// done is closed once the goroutine has ended (Worker.End).
		if closed {
			l.end()
		}
	}()
	if exited && l.o.OnGoexit != nil {
		l.call(w, l.o.OnGoexit)
	}
	exited = false
	for {
		f, ok := l.next()
		if !ok {
			returned = true
			l.mu.Lock()
			closed = l.closed
			l.mu.Unlock()
			return
		}
		l.call(w, f)
	}
}

// call runs f as application code. The calls contain and report their
// own panics; one that does not is stopped here, so that the lane goes on.
func (l *Lane) call(w Worker, f func()) {
	w.Enter()
	l.setInCall(true)
	defer func() {
		l.setInCall(false)
		w.Leave()
	}()
	defer func() { _ = recover() }()
	f()
}

func (l *Lane) setInCall(in bool) {
	l.mu.Lock()
	l.inCall = in
	l.mu.Unlock()
	if in {
		select {
		case l.state <- struct{}{}:
		default:
		}
	}
}

// LevelLogger is the Logger of ieee20305.
type LevelLogger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

// Logger returns a Logger whose records wait on l for inner.
func Logger(l *Lane, inner LevelLogger) LevelLogger { return logger{l, inner} }

type logger struct {
	l     *Lane
	inner LevelLogger
}

func (g logger) Debugf(format string, args ...any) {
	g.l.Do(func() { g.inner.Debugf(format, args...) })
}

func (g logger) Infof(format string, args ...any) {
	g.l.Do(func() { g.inner.Infof(format, args...) })
}

func (g logger) Warnf(format string, args ...any) {
	g.l.Do(func() { g.inner.Warnf(format, args...) })
}

func (g logger) Errorf(format string, args ...any) {
	g.l.Do(func() { g.inner.Errorf(format, args...) })
}
