// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// The writer hands out the next transition of an event no write holds,
// and a write that is to be tried again goes back to the end, unless a
// later transition of its event came meanwhile.
func TestStatusWritesTakeTurnsPerEvent(t *testing.T) {
	e := &events{pending: map[string]schedule.Transition{}, writing: map[string]bool{}, wake: make(chan struct{}, 1), done: make(chan struct{})}
	tr := func(mrid string, to schedule.Status) schedule.Transition {
		return schedule.Transition{Event: schedule.Event{MRID: mrid}, To: to}
	}
	e.writing["x"] = true
	e.pending["x"], e.pending["y"] = tr("x", schedule.Active), tr("y", schedule.Active)
	e.order = []string{"x", "y"}
	if got, ok := e.next(); !ok || got.Event.MRID != "y" {
		t.Fatalf("next = %v %v, want y: x is being written", got.Event.MRID, ok)
	}
	// x is written and to be tried again, but a later transition of it
	// waits: that one is written, not the old one.
	e.written("x", tr("x", schedule.Scheduled), true)
	if got, ok := e.next(); !ok || got.Event.MRID != "x" || got.To != schedule.Active {
		t.Fatalf("next = %v %v %v, want the later transition of x", got.Event.MRID, got.To, ok)
	}
	// y is to be tried again, with nothing later: it goes back.
	e.written("y", tr("y", schedule.Active), true)
	if got, ok := e.next(); !ok || got.Event.MRID != "y" {
		t.Fatalf("next = %v %v, want y again", got.Event.MRID, ok)
	}
	// Once the server closed, the writer takes nothing more.
	close(e.done)
	e.written("x", tr("x", schedule.Active), false)
	e.written("y", tr("y", schedule.Active), false)
	if _, ok := e.next(); ok {
		t.Error("next after close returned a transition")
	}
}

// C6. A status write whose event stays reserved for statusWriteWait fails,
// is counted, and is tried again: the event is written once the
// reservation is released.
func TestAStatusWriteThatTimesOutIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New(Config{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		// The node of the event is held before it is created: its status
		// write finds it held.
		const href = "/derp/1/derc/1"
		_, h, err := s.res.reserve(context.Background(), rkey{classNode, href})
		if err != nil {
			t.Fatal(err)
		}
		if got := activeEvent(t, s, 1); got != href {
			t.Fatalf("the event is at %s, want %s", got, href)
		}
		synctest.Wait()
		time.Sleep(statusWriteWait)
		synctest.Wait()
		if n := s.Stats().EventStatusWriteTimeouts; n < 1 {
			t.Errorf("EventStatusWriteTimeouts = %d, want at least 1", n)
		}
		if active(t, s, href) {
			t.Fatal("the event is Active while its node is held")
		}
		h.release()
		synctest.Wait()
		if !active(t, s, href) {
			t.Error("the event is not Active once its node was released")
		}
	})
}

// everyWriteStore holds every Put on a status write until open closes.
type everyWriteStore struct {
	Store
	entered atomic.Int32
	open    chan struct{}
}

func (s *everyWriteStore) Put(ctx context.Context, n *Node) error {
	if onWriter(0) {
		s.entered.Add(1)
		<-s.open
	}
	return s.Store.Put(ctx, n)
}

// C11. With every slot of statusWriters held in the Store, the writer
// waits for one, and Close ends that wait.
func TestCloseWhileEveryStatusWriteIsHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &everyWriteStore{Store: NewMemStore(nil), open: make(chan struct{})}
		s, err := New(Config{Store: st})
		if err != nil {
			t.Fatal(err)
		}
		for i := range statusWriters + 1 {
			activeEvent(t, s, 1+i)
		}
		synctest.Wait()
		if n := st.entered.Load(); n != statusWriters {
			t.Fatalf("%d writes in the Store, want %d", n, statusWriters)
		}
		if err := s.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		synctest.Wait()
		if n := s.AbandonedCallbacks(); n != statusWriters {
			t.Errorf("AbandonedCallbacks = %d, want %d", n, statusWriters)
		}
		close(st.open)
		synctest.Wait()
		if n := s.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once the writes returned", n)
		}
	})
}

// goexitLogger ends its goroutine at its first record of the writes of
// event statuses, and keeps the others.
type goexitLogger struct {
	mu      sync.Mutex
	done    bool
	entries []string
}

func (l *goexitLogger) Debugf(string, ...any) {}
func (l *goexitLogger) Infof(string, ...any)  {}
func (l *goexitLogger) Warnf(f string, a ...any) {
	l.Errorf(f, a...)
}
func (l *goexitLogger) Errorf(f string, a ...any) {
	entry := fmt.Sprintf(f, a...)
	l.mu.Lock()
	exit := !l.done && strings.Contains(entry, "status write")
	if exit {
		l.done = true
	} else {
		l.entries = append(l.entries, entry)
	}
	l.mu.Unlock()
	if exit {
		runtime.Goexit()
	}
}

func (l *goexitLogger) has(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.entries {
		if strings.Contains(e, s) {
			return true
		}
	}
	return false
}

// panicStore panics in its first Put on a status write.
type panicStore struct {
	Store
	once atomic.Bool
}

func (s *panicStore) Put(ctx context.Context, n *Node) error {
	if onWriter(0) && s.once.CompareAndSwap(false, true) {
		panic("test")
	}
	return s.Store.Put(ctx, n)
}

// C10. A Logger that ends its goroutine on a record of the status writes
// loses that record; the server logs that, and the writes log on.
func TestStatusWriteLoggerGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &goexitLogger{}
		s, err := New(Config{Store: &panicStore{Store: NewMemStore(nil)}, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		activeEvent(t, s, 1)
		synctest.Wait()
		if !log.has("the Logger did not return normally (runtime.Goexit) on a record of the writer of event statuses") {
			t.Errorf("the Goexit of the Logger was not logged: %q", log.entries)
		}
	})
}

// The members of a subscribed list are kept as they are added and
// removed; a subscription that leaves its list stops keeping them.
func TestSubscribedListMembers(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err := s.Admin().Root(context.Background(), "DERProgramList", "/l", &ieee20305.DERProgramList{}); err != nil {
		t.Fatal(err)
	}
	n := s.notifier
	sub := &subscription{resource: "/l", list: true}
	n.mu.Lock()
	read := n.track(sub)
	n.mu.Unlock()
	n.readMembers(context.Background(), read)
	n.member("/l", "/x/1", true)
	n.member("/other", "/x/2", true)
	n.mu.Lock()
	if !n.matches(sub, "/x/1") || n.matches(sub, "/x/2") {
		t.Error("the members added are not those kept")
	}
	n.mu.Unlock()
	n.member("/l", "/x/1", false)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.matches(sub, "/x/1") {
		t.Error("a member removed still matches")
	}
	sub.list = false
	if read := n.track(sub); read != "" || n.lists["/l"] != nil || sub.tracked != "" {
		t.Errorf("a subscription that left its list: read %q, list kept %v", read, n.lists["/l"] != nil)
	}
}
