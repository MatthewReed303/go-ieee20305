// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"encoding/xml"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/schedule"
)

// Policy 1.8 requirement 7 (C1, C8): EventMetrics observes the status
// writes of events and never holds them. testing/synctest bubbles.

// active reports whether the event at href has the status Active.
func active(t *testing.T, s *Server, href string) bool {
	t.Helper()
	n, err := s.Admin().Get(context.Background(), href)
	if err != nil {
		t.Fatal(err)
	}
	return n.Value.(*ieee20305.DERControl).EventStatus.CurrentStatus == ieee20305.UInt8(schedule.Active)
}

// countingEventMetrics holds its first transition on h and counts the
// others.
type countingEventMetrics struct {
	NopMetrics
	h     *heldCode
	calls atomic.Int32
}

func (m *countingEventMetrics) OnEventTransition(string, schedule.Status, schedule.Status) {
	m.calls.Add(1)
	m.h.hold()
}

// C1, C8. An EventMetrics held in OnEventTransition: every other event
// becomes Active all the same; transitions beyond the queue of 256 are
// dropped and counted (Stats.DroppedEventTransitions); Close returns, and
// nothing more is reported once it returns.
func TestABlockedEventMetricsHoldsNoStatusWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHeldCode(anyGoroutine)
		m := &countingEventMetrics{h: h}
		s, err := New(Config{Metrics: m})
		if err != nil {
			t.Fatal(err)
		}
		h.armed.Store(true)
		first := activeEvent(t, s, 1)
		synctest.Wait()
		if h.entered.Load() != 1 {
			t.Fatalf("OnEventTransition was entered %d times, want 1", h.entered.Load())
		}
		if !active(t, s, first) {
			t.Error("the event whose transition is held is not Active: the status is written after EventMetrics")
		}
		const more = eventObserverQueue + 40
		hrefs := make([]string, 0, more)
		for i := range more {
			hrefs = append(hrefs, activeEvent(t, s, 2+i))
		}
		synctest.Wait()
		for i, href := range hrefs {
			if !active(t, s, href) {
				t.Fatalf("event %d of %d is not Active while EventMetrics is held: the writer waits for it", i+1, more)
			}
		}
		if got := s.Stats().DroppedEventTransitions; got != more-eventObserverQueue {
			t.Errorf("DroppedEventTransitions = %d, want %d", got, more-eventObserverQueue)
		}
		_ = s.Close()
		if n := s.AbandonedCallbacks(); n != 1 {
			t.Errorf("AbandonedCallbacks = %d while OnEventTransition is held after Close, want 1", n)
		}
		close(h.open)
		synctest.Wait()
		if n := m.calls.Load(); n != 1 {
			t.Errorf("OnEventTransition was told of %d transitions, want the first only: none after Close", n)
		}
		if n := s.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d once OnEventTransition returned, want 0", n)
		}
	})
}

// C6. While the writer is held in the Store, the transitions of the events
// wait as one per event (pending), and are all written once it returns.
func TestHeldStatusWritesWaitOnePerEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHeldCode(onWriter)
		s, err := New(Config{Store: heldStore{Store: NewMemStore(nil), h: h, method: "Put"}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		h.armed.Store(true)
		first := activeEvent(t, s, 1)
		synctest.Wait()
		if h.entered.Load() != 1 {
			t.Fatalf("the Store was entered %d times on the writer, want 1", h.entered.Load())
		}
		const more = 50
		hrefs := []string{first}
		for i := range more {
			hrefs = append(hrefs, activeEvent(t, s, 2+i))
		}
		synctest.Wait()
		s.events.pmu.Lock()
		pending, order := len(s.events.pending), len(s.events.order)
		s.events.pmu.Unlock()
		if pending != more || order != more {
			t.Errorf("%d transitions pending in %d places while the writer is held, want %d: one per event", pending, order, more)
		}
		close(h.open)
		synctest.Wait()
		for i, href := range hrefs {
			if !active(t, s, href) {
				t.Errorf("event %d is not Active once the writer was released", i+1)
			}
		}
	})
}

// C10. EventMetrics, or the Profile's ElementName it is called with, that
// panics is stopped there and logged; the next transition is reported.
func TestEventObserverContainsApplicationCode(t *testing.T) {
	for _, where := range []string{"OnEventTransition", "ElementName"} {
		t.Run(where, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				m := &panickingEventMetrics{calls: &calls, panics: where == "OnEventTransition"}
				prof := StandardProfile()
				if where == "ElementName" {
					name := prof.ElementName
					var once atomic.Bool
					prof.ElementName = func(v any) (xml.Name, bool) {
						if once.CompareAndSwap(false, true) {
							panic("element name failed")
						}
						return name(v)
					}
				}
				log := containLog{errs: make(chan string, 16)}
				s, err := New(Config{Metrics: m, Profile: prof, Logger: log})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = s.Close() }()
				activeEvent(t, s, 1)
				synctest.Wait()
				select {
				case entry := <-log.errs:
					if !strings.Contains(entry, "EventMetrics.OnEventTransition") {
						t.Errorf("logged %q", entry)
					}
				default:
					t.Error("the failure was not logged")
				}
				second := activeEvent(t, s, 2)
				synctest.Wait()
				if !active(t, s, second) {
					t.Error("the next event is not Active")
				}
				want := int32(2)
				if where == "ElementName" {
					want = 1 // the first failed before OnEventTransition
				}
				if n := calls.Load(); n != want {
					t.Errorf("OnEventTransition called %d times, want %d", n, want)
				}
			})
		})
	}
}

type panickingEventMetrics struct {
	NopMetrics
	calls  *atomic.Int32
	panics bool
}

func (m *panickingEventMetrics) OnEventTransition(string, schedule.Status, schedule.Status) {
	if m.calls.Add(1) == 1 && m.panics {
		panic("event metrics failed")
	}
}

// goexitStore ends the goroutine of the writer in its first Put there.
type goexitStore struct {
	Store
	once *atomic.Bool
}

func (s goexitStore) Put(ctx context.Context, n *Node) error {
	if onWriter(0) && s.once.CompareAndSwap(false, true) {
		runtime.Goexit()
	}
	return s.Store.Put(ctx, n)
}

// C10, Goexit: a Store that ends the goroutine of the writer is logged; the
// writer goes on on a new goroutine and writes the next transition, and
// nothing of it is left after Close.
func TestEventWriterGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := containLog{errs: make(chan string, 16)}
		s, err := New(Config{Store: goexitStore{Store: NewMemStore(nil), once: new(atomic.Bool)}, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		first := activeEvent(t, s, 1)
		synctest.Wait()
		select {
		case entry := <-log.errs:
			if !strings.Contains(entry, "the writer of event statuses did not return normally") {
				t.Errorf("logged %q", entry)
			}
		default:
			t.Error("the Goexit was not logged")
		}
		if active(t, s, first) {
			t.Error("the event whose write ended its goroutine is Active")
		}
		second := activeEvent(t, s, 2)
		synctest.Wait()
		if !active(t, s, second) {
			t.Error("the next event is not Active: the writer did not go on")
		}
		if err := s.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		if n := s.AbandonedCallbacks(); n != 0 {
			t.Errorf("AbandonedCallbacks = %d after Close, want 0", n)
		}
	})
}

// failingStore fails every Put on the writer.
type failingStore struct{ Store }

func (s failingStore) Put(ctx context.Context, n *Node) error {
	if onWriter(0) {
		return errors.New("the store is full")
	}
	return s.Store.Put(ctx, n)
}

// A status write that the Store fails is logged at Error level, and the
// transition is still told to EventMetrics: it was the writer's to make.
func TestEventWriterLogsAFailedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := containLog{errs: make(chan string, 16)}
		var calls atomic.Int32
		s, err := New(Config{Store: failingStore{NewMemStore(nil)}, Logger: log, Metrics: &panickingEventMetrics{calls: &calls}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		href := activeEvent(t, s, 1)
		synctest.Wait()
		select {
		case entry := <-log.errs:
			if !strings.Contains(entry, "updating the status of event") || !strings.Contains(entry, "the store is full") {
				t.Errorf("logged %q", entry)
			}
		default:
			t.Error("the failed write was not logged")
		}
		if active(t, s, href) {
			t.Error("the event is Active although its write failed")
		}
		if n := calls.Load(); n != 1 {
			t.Errorf("EventMetrics told of %d transitions, want 1", n)
		}
	})
}

// requestMetrics is a Metrics that is no EventMetrics.
type requestMetrics struct{}

func (requestMetrics) OnRequest(string)                              {}
func (requestMetrics) OnResponse(string, string, int, time.Duration) {}

// With Metrics that are no EventMetrics there is no observer: the writer
// writes the status and queues nothing, and nothing is dropped.
func TestEventWriterWithoutEventMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New(Config{Metrics: requestMetrics{}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		if s.events.observed != nil {
			t.Fatal("an observer queue without EventMetrics")
		}
		href := activeEvent(t, s, 1)
		synctest.Wait()
		if !active(t, s, href) {
			t.Error("the event is not Active")
		}
		if n := s.Stats().DroppedEventTransitions; n != 0 {
			t.Errorf("DroppedEventTransitions = %d, want 0", n)
		}
	})
}

// C11. The writer queues a transition for EventMetrics once it has left
// the code of the application: when EventMetrics can run, the writer is
// not counted as in that code, so a Close while EventMetrics runs counts
// EventMetrics alone (AbandonedCallbacks).
func TestEventMetricsIsQueuedOutsideApplicationCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New(Config{Metrics: NopMetrics{}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		var queued, inApp atomic.Int32
		inApp.Store(-1)
		s.events.queued = func() {
			queued.Add(1)
			inApp.Store(int32(s.goroutines.InApp()))
		}
		activeEvent(t, s, 1)
		synctest.Wait()
		if queued.Load() != 1 {
			t.Fatalf("%d transitions queued for EventMetrics, want 1", queued.Load())
		}
		if n := inApp.Load(); n != 0 {
			t.Errorf("%d goroutines in application code when the transition was queued, want 0: the writer still counted as in the Store", n)
		}
	})
}
