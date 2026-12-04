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
	"github.com/otfabric/go-ieee20305/internal/goid"
	"github.com/otfabric/go-ieee20305/schedule"
	"github.com/otfabric/go-ieee20305/security"
)

// events keeps the EventStatus of the events of the server (DERControls,
// EndDeviceControls, TextMessages, TimeTariffIntervals, ...) up to date: a
// Scheduler without randomization or supersession (which IEEE 2030.5-2023
// leaves to clients) moves them from Scheduled to Active, and the server
// writes the new currentStatus, which notifies the subscriptions. An event
// keeps the status Active after its end: IEEE 2030.5-2018 has no Completed.
type events struct {
	s     *Server
	sched *schedule.Scheduler
	done  chan struct{}
	// gid identifies the goroutine of run, which calls EventMetrics.
	gid atomic.Uint64
	// failed counts the transitions whose handling code of the application
	// (EventMetrics, the Profile, the Store) ended by panicking.
	failed atomic.Uint64

	mu        sync.Mutex
	lastPrune time.Time
}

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
	e := &events{s: s, done: make(chan struct{})}
	// The server keeps the events its store holds, however many, and
	// supersedes none: they are resolved without comparing them, and each
	// transition is written.
	e.sched = schedule.New(schedule.Options{Clock: clock, NoConflicts: true, MaxEvents: -1})
	ch, _ := e.sched.Subscribe()
	go e.run(ch)
	return e
}

// close stops the scheduling of the events, and waits for run to end when
// wait is set.
func (e *events) close(wait bool) {
	e.sched.Close()
	if wait {
		<-e.done
	}
}

// runsOn reports whether run is the goroutine id.
func (e *events) runsOn(id uint64) bool { return id != 0 && e.gid.Load() == id }

// run writes the status of the events as they change. When code of the
// application it calls (EventMetrics, the Profile, the Store) ends the
// goroutine (runtime.Goexit), the status of that transition is written as
// it ends, and run goes on on a new goroutine. When that code panics, the
// rest of the handling of that transition is skipped (see contain), and run
// goes on with the next.
func (e *events) run(ch <-chan schedule.Transition) {
	ended := false
	defer func() {
		if ended {
			close(e.done)
			return
		}
		e.s.log.Errorf("the writer of event statuses did not return normally (runtime.Goexit in code of the application): it goes on")
		go e.run(ch)
	}()
	e.gid.Store(goid.ID())
	for t := range ch {
		e.contain(t)
	}
	ended = true
}

// contain applies the transition t, and stops there a panic of the code of
// the application that apply calls: an EventMetrics that panics is
// stopped where it is called, and the status is written; a Profile or Store
// that panics leaves the status of that transition unwritten. The failure
// is logged at Error level and counted, and the writer goes on with the
// next transition.
func (e *events) contain(t schedule.Transition) {
	defer func() {
		if r := recover(); r != nil {
			e.failed.Add(1)
			callback.Report(e.s.log, callback.Recovered("the status write of event "+t.Event.MRID, r))
		}
	}()
	e.apply(t)
}

// apply reports the transition t to EventMetrics and writes the status it
// sets, also when EventMetrics ends the goroutine.
func (e *events) apply(t schedule.Transition) {
	if t.Received() || t.To == schedule.Completed {
		return
	}
	defer e.write(t)
	if em, ok := e.s.metrics.(EventMetrics); ok {
		name, _ := e.s.profile.ElementName(t.Event.Value)
		e.transition(em, name.Local, t)
	}
}

// write writes the status the transition t sets.
func (e *events) write(t schedule.Transition) {
	if err := e.setStatus(context.Background(), t.Event.MRID, t.To, t.At); err != nil && !errors.Is(err, ErrNoNode) && !errors.Is(err, ieee20305.ErrClosed) {
		e.s.log.Errorf("updating the status of event %s: %v", t.Event.MRID, err)
	}
}

// transition tells em of the transition t of an event of the element name.
func (e *events) transition(em EventMetrics, name string, t schedule.Transition) {
	defer callback.Rescue(e.s.log, "EventMetrics.OnEventTransition")
	em.OnEventTransition(name, t.From, t.To)
}

// setStatus sets the currentStatus of the event at href, if it differs. A
// cancelled event stays cancelled: a transition the scheduler queued before
// it learnt of the cancellation does not undo it.
func (e *events) setStatus(ctx context.Context, href string, to schedule.Status, at time.Time) error {
	defer e.s.listLocks.lock("node:" + href)()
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

// putNode stores n as a client or the operator changes it: under the lock
// of its href, keeping the EventStatus the server keeps of an event, unless
// n cancels it (the writer's copy of the status may be stale).
func (s *Server) putNode(ctx context.Context, n *Node) error {
	defer s.listLocks.lock("node:" + n.Href)()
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
	defer a.s.listLocks.lock("node:" + href)()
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
	href, created, err := s.storeResponse(ctx, r, resp, lfdi.String())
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
func (s *Server) storeResponse(ctx context.Context, r *Request, resp *ieee20305.Response, owner string) (string, bool, error) {
	defer s.listLocks.lock(r.Node.Href)()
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
		s.trim(ctx, r.Node, owner)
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
