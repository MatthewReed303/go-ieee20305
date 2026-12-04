// SPDX-License-Identifier: MIT

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/track"
	"github.com/otfabric/go-ieee20305/schedule"
	"github.com/otfabric/go-ieee20305/security"
)

// events keeps the EventStatus of the events of the server (DERControls,
// EndDeviceControls, TextMessages, TimeTariffIntervals, ...) up to date: a
// Scheduler without randomization or supersession (which IEEE 2030.5-2023
// leaves to clients) moves them from Scheduled to Active, and the server
// writes the new currentStatus, which notifies the subscriptions. An event
// keeps the status Active after its end: IEEE 2030.5-2018 has no Completed.
//
// Three goroutines of the server do it. drain reads the transitions of the
// scheduler and keeps the latest of each event that is still to be written
// (pending, at most one per event the scheduler keeps); run, the writer,
// writes them in the order their events first became pending; observe
// tells EventMetrics of each status written, through a queue of
// eventObserverQueue transitions, so that the writer never waits for it.
type events struct {
	s     *Server
	sched *schedule.Scheduler
	// failed counts the transitions whose handling code of the application
	// (the Profile, the Store) ended by panicking.
	failed atomic.Uint64

	// pending are the transitions to write, the latest of each event, and
	// order the events in the order they became pending; ended is set
	// once the scheduler's channel closed. All under pmu; wake has a
	// token when there is something new.
	pmu     sync.Mutex
	pending map[string]schedule.Transition
	order   []string
	ended   bool
	wake    chan struct{}

	// observed is the queue of the transitions written, for EventMetrics
	// (nil without one); dropped counts those it had no room for.
	// stopObserve ends observe.
	observed chan schedule.Transition
	// queued, when set (by tests), runs on the writer after observe1.
	queued      func()
	dropped     atomic.Uint64
	stopObserve chan struct{}
	stopOnce    sync.Once

	mu        sync.Mutex
	lastPrune time.Time
}

// eventObserverQueue bounds the transitions written that wait for
// EventMetrics.
const eventObserverQueue = 256

// clockFunc is the schedule.Clock of a server: its Clock for the time, and
// timers of the operating system for the delays.
type clockFunc func() time.Time

func (c clockFunc) Now() time.Time { return c() }

func (clockFunc) AfterFunc(d time.Duration, f func()) schedule.Stopper {
	return time.AfterFunc(d, f)
}

func newEvents(s *Server) *events {
	clock := s.cfg.EventClock
	if clock == nil {
		clock = clockFunc(func() time.Time { return s.clock() })
	}
	e := &events{s: s, pending: map[string]schedule.Transition{}, wake: make(chan struct{}, 1), stopObserve: make(chan struct{})}
	// The server keeps the events its store holds, however many, and
	// supersedes none: they are resolved without comparing them, and each
	// transition is written. drain reads every transition at once: the
	// scheduler's own queue stays short.
	e.sched = schedule.New(schedule.Options{Clock: clock, NoConflicts: true, MaxEvents: -1})
	ch, _ := e.sched.Subscribe()
	dt := s.goroutines.Start()
	go e.drain(dt, ch)
	wt := s.goroutines.Start()
	go e.run(wt)
	if _, ok := s.metrics.(EventMetrics); ok {
		e.observed = make(chan schedule.Transition, eventObserverQueue)
		ot := s.goroutines.Start()
		go e.observe(ot)
	}
	return e
}

// close stops the scheduling of the events, which ends drain and then the
// writer, and stops observe.
func (e *events) close() {
	e.sched.Close()
	e.stopOnce.Do(func() { close(e.stopObserve) })
}

// signal wakes the writer.
func (e *events) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// drain reads the transitions of the scheduler into pending until the
// scheduler closes. It runs no code of the application. A transition the
// writer does not write (Received, Completed) is left out; another
// replaces the pending one of its event, which keeps its place.
func (e *events) drain(t *track.Goroutine, ch <-chan schedule.Transition) {
	defer t.End()
	for tr := range ch {
		if tr.Received() || tr.To == schedule.Completed {
			continue
		}
		e.pmu.Lock()
		if _, ok := e.pending[tr.Event.MRID]; !ok {
			e.order = append(e.order, tr.Event.MRID)
		}
		e.pending[tr.Event.MRID] = tr
		e.pmu.Unlock()
		e.signal()
	}
	e.pmu.Lock()
	e.ended = true
	e.pmu.Unlock()
	e.signal()
}

// next returns the next transition to write, waiting for one; false once
// the scheduler closed.
func (e *events) next() (schedule.Transition, bool) {
	for {
		e.pmu.Lock()
		if len(e.order) > 0 {
			mrid := e.order[0]
			e.order[0] = ""
			e.order = e.order[1:]
			tr := e.pending[mrid]
			delete(e.pending, mrid)
			e.pmu.Unlock()
			return tr, true
		}
		if e.ended {
			e.pmu.Unlock()
			return schedule.Transition{}, false
		}
		e.pmu.Unlock()
		<-e.wake
	}
}

// run writes the status of the events as they change. Each write runs
// code of the application (the Store, and the notifications the change
// schedules): run counts as in application code for it (t.Enter), so
// that Close does not wait for it. When that code ends the goroutine
// (runtime.Goexit), run goes on on a new goroutine; when it panics, the
// rest of that write is skipped (see contain), and run goes on with the
// next.
func (e *events) run(t *track.Goroutine) {
	defer t.End()
	ended := false
	defer func() {
		if ended {
			return
		}
		e.s.log.Errorf("the writer of event statuses did not return normally (runtime.Goexit in code of the application): it goes on")
		nt := e.s.goroutines.Start()
		go e.run(nt)
	}()
	for {
		tr, ok := e.next()
		if !ok {
			break
		}
		t.Enter()
		written := e.contain(tr)
		t.Leave()
		// EventMetrics is told once the writer has left the code of the
		// application: a Close while EventMetrics runs counts only the
		// goroutines that are still in that code.
		if written {
			e.observe1(tr)
		}
	}
	ended = true
}

// contain writes the status the transition t sets, and stops there a panic
// of the code of the application it calls (the Store): the status of that
// transition is left unwritten, and contain returns false. The failure is
// logged at Error level and counted, and the writer goes on with the next
// transition.
func (e *events) contain(t schedule.Transition) (written bool) {
	defer func() {
		if r := recover(); r != nil {
			e.failed.Add(1)
			callback.Report(e.s.log, callback.Recovered("the status write of event "+t.Event.MRID, r))
		}
	}()
	e.write(t)
	return true
}

// write writes the status the transition t sets.
func (e *events) write(t schedule.Transition) {
	if err := e.setStatus(context.Background(), t.Event.MRID, t.To, t.At); err != nil && !errors.Is(err, ErrNoNode) && !errors.Is(err, ieee20305.ErrClosed) {
		e.s.log.Errorf("updating the status of event %s: %v", t.Event.MRID, err)
	}
}

// observe1 queues the transition t, written, for EventMetrics; when the
// queue is full it is dropped and counted (Stats.DroppedEventTransitions).
func (e *events) observe1(t schedule.Transition) {
	if e.observed == nil {
		return
	}
	select {
	case e.observed <- t:
	default:
		e.dropped.Add(1)
	}
	if e.queued != nil {
		e.queued()
	}
}

// observe tells EventMetrics of the transitions written, in order, until
// the server closes; it reports none after that. A method that panics is
// stopped there and logged; one that ends the goroutine (runtime.Goexit)
// is logged, and observe goes on on a new goroutine.
func (e *events) observe(t *track.Goroutine) {
	defer t.End()
	ended := false
	defer func() {
		if ended {
			return
		}
		e.s.log.Errorf("EventMetrics.OnEventTransition did not return normally (runtime.Goexit): the transitions go on being reported")
		nt := e.s.goroutines.Start()
		go e.observe(nt)
	}()
	em := e.s.metrics.(EventMetrics)
	for {
		// A transition still queued when the server closes is not told,
		// even when it and the close are both ready below.
		select {
		case <-e.stopObserve:
			ended = true
			return
		default:
		}
		select {
		case <-e.stopObserve:
			ended = true
			return
		case tr := <-e.observed:
			t.Enter()
			e.transition(em, tr)
			t.Leave()
		}
	}
}

// transition tells em of the transition t.
func (e *events) transition(em EventMetrics, t schedule.Transition) {
	defer callback.Rescue(e.s.log, "EventMetrics.OnEventTransition")
	name, _ := e.s.profile.ElementName(t.Event.Value)
	em.OnEventTransition(name.Local, t.From, t.To)
}

// setStatus sets the currentStatus of the event at href, if it differs. A
// cancelled event stays cancelled: a transition the scheduler queued before
// it learnt of the cancellation does not undo it.
func (e *events) setStatus(ctx context.Context, href string, to schedule.Status, at time.Time) error {
	ctx, h, err := e.s.res.reserve(ctx, rkey{classNode, href})
	if err != nil {
		return err
	}
	defer h.release()
	n, err := e.s.store.Get(ctx, href)
	if err != nil {
		return err
	}
	st := eventStatus(n.Value)
	if st == nil || st.CurrentStatus == ieee20305.UInt8(to) {
		return nil
	}
	if cancelled(st.CurrentStatus) && !cancelled(ieee20305.UInt8(to)) {
		return nil
	}
	st.CurrentStatus, st.DateTime = ieee20305.UInt8(to), ieee20305.TimeType(at.Unix())
	n.Modified = e.s.clock()
	return e.s.store.Put(ctx, n)
}

// putNode stores n as a client or the operator changes it: under the
// reservation of its href, keeping the EventStatus the server keeps of an event, unless
// n cancels it (the writer's copy of the status may be stale).
func (s *Server) putNode(ctx context.Context, n *Node) error {
	ctx, h, err := s.res.reserve(ctx, rkey{classNode, n.Href})
	if err != nil {
		return err
	}
	defer h.release()
	if st := eventStatus(n.Value); st != nil {
		cancel := cancelled(st.CurrentStatus)
		if old, err := s.store.Get(ctx, n.Href); err == nil && !cancel {
			if ost := eventStatus(old.Value); ost != nil {
				*st = *ost
			}
		}
	}
	return s.store.Put(ctx, n)
}

// cancelled reports whether the currentStatus of an event cancels it.
func cancelled(status ieee20305.UInt8) bool {
	return status == ieee20305.UInt8(schedule.Cancelled) || status == ieee20305.UInt8(schedule.CancelledRandom)
}

// eventStatus returns the EventStatus of an event, or nil.
func eventStatus(v any) *ieee20305.EventStatus {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil
	}
	f := rv.Elem().FieldByName("EventStatus")
	if !f.IsValid() || f.Type() != reflect.TypeFor[ieee20305.EventStatus]() {
		return nil
	}
	return f.Addr().Interface().(*ieee20305.EventStatus)
}

// changed is told of a change of the node at href, or of its deletion.
func (e *events) changed(href string, node *Node, deleted bool) {
	if deleted {
		var gone []string
		for _, ev := range e.sched.Events() {
			if within(ev.MRID, href) {
				gone = append(gone, ev.MRID)
			}
		}
		e.sched.RemoveAll(gone)
		return
	}
	if node == nil || node.Value == nil {
		return
	}
	ev, err := schedule.FromEvent(node.Value, 0, node.Parent)
	if err != nil {
		return
	}
	ev.MRID = href // unique on the server, unlike mRIDs
	e.sched.Upsert(ev)
	e.prune()
}

// prune forgets, at most once a minute, the events that ended longer than
// EventRetention ago: their status no longer changes, and the scheduler of
// a long-running server would otherwise grow without end.
func (e *events) prune() {
	now := e.s.clock()
	e.mu.Lock()
	if now.Sub(e.lastPrune) < time.Minute {
		e.mu.Unlock()
		return
	}
	e.lastPrune = now
	e.mu.Unlock()
	retention := e.s.cfg.EventRetention
	if retention <= 0 {
		retention = 24 * time.Hour
	}
	var ended []string
	for _, ev := range e.sched.Events() {
		if ev.End().Add(retention).Before(now) {
			ended = append(ended, ev.MRID)
		}
	}
	e.sched.RemoveAll(ended)
}

// changed is told of every change of the store.
func (s *Server) changed(ctx context.Context, href string, node *Node, deleted bool) {
	if deleted {
		s.forgetCounters(href)
	}
	s.events.changed(href, node, deleted)
	s.notifier.changed(ctx, href, node, deleted)
}

// CancelEvent cancels the event at href, as of now: with randomization
// when randomized, so that clients end an active event after a random
// delay.
func (a *Admin) CancelEvent(ctx context.Context, href string, randomized bool) error {
	ctx, h, err := a.s.res.reserve(ctx, rkey{classNode, href})
	if err != nil {
		return err
	}
	defer h.release()
	n, err := a.s.store.Get(ctx, href)
	if err != nil {
		return err
	}
	st := eventStatus(n.Value)
	if st == nil {
		return fmt.Errorf("%w: %s is no event", ieee20305.ErrInvalid, href)
	}
	st.CurrentStatus = ieee20305.UInt8(schedule.Cancelled)
	if randomized {
		st.CurrentStatus = ieee20305.UInt8(schedule.CancelledRandom)
	}
	st.DateTime = ieee20305.TimeType(a.s.clock().Unix())
	n.Modified = a.s.clock()
	return a.s.store.Put(ctx, n)
}

// activeLists are the lists of the events of a program that are active,
// which the server computes from the list of all of its events.
var activeLists = []string{"ActiveDERControlList", "ActiveEndDeviceControlList", "ActiveTextMessageList",
	"ActiveTimeTariffIntervalList", "ActiveSupplyInterruptionOverrideList", "ActiveBillingPeriodList",
	"ActiveProjectionReadingList", "ActiveTargetReadingList", "ActiveCreditRegisterList"}

// getActive answers an Active*List: the items of the sibling list of all
// that are active now: events that are Active, and items whose interval
// (or timePeriod) holds now; all of the items that have neither.
func (s *Server) getActive(ctx context.Context, r *Request) (any, error) {
	source := path.Join(path.Dir(r.Node.Href), s.partPath(strings.TrimPrefix(r.Node.Resource, "Active")))
	now := s.clock().Unix()
	return s.listOf(ctx, r, source, func(n *Node) bool {
		if st := eventStatus(n.Value); st != nil {
			if st.CurrentStatus != ieee20305.UInt8(schedule.Active) {
				return false
			}
		}
		iv, ok := intervalOf(n.Value)
		if !ok {
			return true
		}
		start := int64(iv.Start)
		return start <= now && now < start+int64(iv.Duration)
	})
}

// intervalOf returns the interval of a document: its interval, or its
// timePeriod.
func intervalOf(v any) (ieee20305.DateTimeInterval, bool) {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return ieee20305.DateTimeInterval{}, false
	}
	for _, name := range []string{"Interval", "TimePeriod"} {
		f := rv.Elem().FieldByName(name)
		if f.IsValid() && f.Kind() == reflect.Pointer && !f.IsNil() {
			f = f.Elem()
		}
		if f.IsValid() && f.Type() == reflect.TypeFor[ieee20305.DateTimeInterval]() {
			return f.Interface().(ieee20305.DateTimeInterval), true
		}
	}
	return ieee20305.DateTimeInterval{}, false
}

// getCurrentDERProgram answers the CurrentDERProgram of a DER: of the
// programs of its AssociatedDERProgramList the client reads, the one of
// highest precedence (lowest primacy).
func (s *Server) getCurrentDERProgram(ctx context.Context, r *Request) (any, error) {
	assoc := path.Join(path.Dir(r.Node.Href), s.partPath("AssociatedDERProgramList"))
	members, err := s.store.Members(ctx, assoc)
	if err != nil && !errors.Is(err, ErrNoNode) {
		return nil, err
	}
	var best *ieee20305.DERProgram
	for _, m := range members {
		p, ok := m.Value.(*ieee20305.DERProgram)
		if ok && s.canRead(r.Principal, m) && (best == nil || p.Primacy < best.Primacy) {
			best = p
		}
	}
	if best == nil {
		return nil, httpError(http.StatusNotFound, "%s: no program", r.Node.Href)
	}
	return best, nil
}

// createResponse is the POST of a Response (of any subtype) to a
// ResponseList: of a device the client acts for, once per subject, device
// and status — a repeated Response gets the href of the first.
func (s *Server) createResponse(ctx context.Context, r *Request) (string, error) {
	resp := responseOf(r.Doc)
	if resp == nil {
		return s.createDefault(ctx, r)
	}
	var lfdi security.LFDI
	if len(resp.EndDeviceLFDI) != len(lfdi) {
		return "", &HTTPError{Status: http.StatusBadRequest, Reason: ReasonInvalidRequest, Err: errors.New("endDeviceLFDI is no LFDI")}
	}
	copy(lfdi[:], resp.EndDeviceLFDI)
	if !s.acts(r.Principal, lfdi.String()) {
		return "", httpError(http.StatusForbidden, "a Response of device %s", lfdi)
	}
	var l later
	href, created, err := s.storeResponse(ctx, r, resp, lfdi.String(), &l)
	l.flush()
	if err != nil {
		return "", err
	}
	// The callback runs after the lock of the list: it may be slow, or post
	// a Response itself.
	if created && s.cfg.OnResponse != nil {
		// One that panics is logged by Do; the Response is stored, and
		// answered as such.
		_ = callback.Do(s.log, "Config.OnResponse", func() { s.cfg.OnResponse(ctx, href, r.Doc) })
	}
	return href, nil
}

// storeResponse stores a Response in its list unless the list has it, and
// returns its href and whether it is new.
func (s *Server) storeResponse(ctx context.Context, r *Request, resp *ieee20305.Response, owner string, l *later) (string, bool, error) {
	ctx, h, err := s.res.reserve(ctx, rkey{classList, r.Node.Href})
	if err != nil {
		return "", false, err
	}
	defer h.release()
	members, err := s.store.Members(ctx, r.Node.Href)
	if err != nil {
		return "", false, err
	}
	for _, m := range members {
		if old := responseOf(m.Value); old != nil && sameResponse(old, resp) {
			return m.Href, false, nil
		}
	}
	href, err := s.createItem(ctx, r.Node, r.Doc, owner, counts(r))
	if err == nil {
		s.trim(ctx, r.Node, owner, l)
	}
	return href, err == nil, err
}

// responseOf returns the Response a document is or embeds, or nil.
func responseOf(v any) *ieee20305.Response {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return nil
	}
	if r, ok := v.(*ieee20305.Response); ok {
		return r
	}
	f := rv.Elem().FieldByName("Response")
	if !f.IsValid() || f.Type() != reflect.TypeFor[ieee20305.Response]() {
		return nil
	}
	return f.Addr().Interface().(*ieee20305.Response)
}

func sameResponse(a, b *ieee20305.Response) bool {
	sa, sb := -1, -1
	if a.Status != nil {
		sa = int(*a.Status)
	}
	if b.Status != nil {
		sb = int(*b.Status)
	}
	return bytes.Equal(a.Subject, b.Subject) && bytes.Equal(a.EndDeviceLFDI, b.EndDeviceLFDI) && sa == sb
}
