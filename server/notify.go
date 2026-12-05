// SPDX-License-Identifier: MIT

package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/track"
	"github.com/otfabric/go-ieee20305/security"
)

// Status codes of a Notification.
const (
	// NotificationDefault carries the resource as it is now.
	NotificationDefault ieee20305.UInt8 = 0
	// NotificationCancelled tells that the server cancelled the
	// subscription, without a reason.
	NotificationCancelled ieee20305.UInt8 = 1
	// NotificationResourceDeleted tells that the subscribed resource is
	// gone, and with it the subscription.
	NotificationResourceDeleted ieee20305.UInt8 = 4
)

// errClosed is the error of a change of the store of a closed server.
var errClosed = fmt.Errorf("%w: server", ieee20305.ErrClosed)

// watchStore is the store of a server: it tells the server of every
// change, for its events and notifications.
type watchStore struct {
	Store
	s *Server
}

func (w *watchStore) Put(ctx context.Context, n *Node) error {
	if w.s.isClosed() {
		return errClosed
	}
	if err := w.Store.Put(ctx, n); err != nil {
		return err
	}
	w.s.noteHref(n.Href)
	w.s.changed(ctx, n.Href, n, false)
	return nil
}

func (w *watchStore) Delete(ctx context.Context, href string) error {
	if w.s.isClosed() {
		return errClosed
	}
	if err := w.Store.Delete(ctx, href); err != nil {
		return err
	}
	w.s.changed(ctx, href, nil, true)
	return nil
}

func (w *watchStore) AddMember(ctx context.Context, list, member string) error {
	if w.s.isClosed() {
		return errClosed
	}
	if err := w.Store.AddMember(ctx, list, member); err != nil {
		return err
	}
	w.s.notifier.member(list, member, true)
	w.s.changed(ctx, list, nil, false)
	return nil
}

func (w *watchStore) RemoveMember(ctx context.Context, list, member string) error {
	if w.s.isClosed() {
		return errClosed
	}
	if err := w.Store.RemoveMember(ctx, list, member); err != nil {
		return err
	}
	w.s.notifier.member(list, member, false)
	w.s.changed(ctx, list, nil, false)
	return nil
}

// notifier delivers the notifications of the subscriptions of the server.
// A subscription is notified of the state of its resource: a change marks
// it dirty, and its worker sends the resource as it is when it sends, so a
// burst of changes yields one notification with the latest state, never an
// older state after a newer one.
type notifier struct {
	s      *Server
	client *http.Client
	// idle has a token when a worker ends (finish); discarded counts the
	// notifications close cut short, withheld those not sent to a device
	// with no record.
	idle                chan struct{}
	discarded, withheld atomic.Uint64
	// sem has a slot for each notification attempt in progress, at most
	// NotificationWorkers; an owner holds at most share of them at once.
	sem      chan struct{}
	share    int
	slotWait time.Duration // the most an attempt waits for its slots
	timeout  time.Duration // of one attempt
	// shares has the slots each owner of subscriptions holds or waits
	// for, under sharesMu; an owner that holds and waits for none has
	// none.
	sharesMu sync.Mutex
	shares   map[string]*ownerShare
	// slotTimeouts counts the attempts that found no slot within
	// slotWait.
	slotTimeouts atomic.Uint64
	ctx          context.Context
	stop         context.CancelFunc
	// failed counts the attempts that code of the application ended by
	// panicking or by runtime.Goexit on a worker.
	failed atomic.Uint64

	mu   sync.Mutex
	subs map[string]*subscription // by href
	// lists are the members of the lists that list subscriptions
	// subscribe to, by href, kept from the AddMember and RemoveMember of
	// the server: matching a change reads no store (matches).
	lists map[string]*listMembers
}

// listMembers are the members of a list some list subscriptions subscribe
// to (subs of them). unknown is set while they could not be read: every
// change matches then.
type listMembers struct {
	subs    int
	members map[string]struct{}
	unknown bool
}

// notificationAttemptTimeout bounds one attempt to deliver a notification,
// whatever the timeout of the NotificationClient.
var notificationAttemptTimeout = time.Minute

// notificationSlotWait bounds the wait of an attempt for its slots.
var notificationSlotWait = 30 * time.Second

// ownerShare is the share of the slots of the notifier of one owner of
// subscriptions (shareKey).
type ownerShare struct {
	sem   chan struct{}
	users int // attempts that hold or wait for one of its slots
}

// errNoSlot is the error of an attempt that found no slot within
// notificationSlotWait: those of its owner, or of the server, stayed
// busy. It matches ieee20305.ErrUnavailable, which the default
// NotificationRetry retries.
var errNoSlot = fmt.Errorf("%w: server: every notification slot of the subscription's owner, or of the server, stayed busy", ieee20305.ErrUnavailable)

// subscription is a subscription of the notifier. Its resource, kind,
// list, uri, limit and owner change under n.mu when the subscription is put
// again: its worker reads a copy (current).
type subscription struct {
	href     string
	resource string // the subscribed href
	kind     string // its WADL resource
	list     bool
	uri      string
	limit    uint32
	owner    string

	// ctx ends when the subscription is dropped, or the notifier closed:
	// it stops the worker, and the delivery it waits for.
	ctx  context.Context
	stop context.CancelFunc

	dirty, running bool
	status         ieee20305.UInt8 // a cancellation to send
	// tracked is the list whose members n.lists keeps for it, if any.
	tracked string
}

func newNotifier(s *Server) *notifier {
	n := &notifier{s: s, subs: map[string]*subscription{}, shares: map[string]*ownerShare{}, lists: map[string]*listMembers{},
		idle: make(chan struct{}, 1)}
	if c := s.cfg.NotificationClient; c != nil {
		// A copy that follows no redirect: a listener's 307 or 308 would
		// otherwise send the POST, with the server's certificate, to a
		// host NotificationURIAllowed never saw. A 3xx is a failure.
		nc := *c
		nc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		n.client = &nc
	}
	workers := s.cfg.NotificationWorkers
	if workers <= 0 {
		workers = 16
	}
	n.sem = make(chan struct{}, workers)
	n.share = max(1, workers/8)
	if per := s.cfg.NotificationWorkersPerOwner; per > 0 {
		n.share = min(per, workers)
	}
	n.slotWait = notificationSlotWait
	n.timeout = notificationAttemptTimeout
	n.ctx, n.stop = context.WithCancel(context.Background())
	return n
}

// close stops the workers: it ends their contexts. It stops under n.mu,
// so that schedule, which checks n.ctx under n.mu, starts no worker after
// it. Server.Close waits for the workers that run library code. The
// notifications it cuts short are counted (discarded).
func (n *notifier) close() {
	n.mu.Lock()
	if n.ctx.Err() == nil {
		n.discarded.Add(uint64(n.unsent()))
	}
	n.stop()
	n.mu.Unlock()
}

// unsent returns the subscriptions with a notification to send, or whose
// delivery is in progress. The caller holds n.mu. A server without a
// NotificationClient sends none.
func (n *notifier) unsent() int {
	if n.client == nil {
		return 0
	}
	k := 0
	for _, sub := range n.subs {
		if sub.running || sub.dirty || sub.status != NotificationDefault {
			k++
		}
	}
	return k
}

// finish is the drain of Server.Close: it waits, until ctx ends, for the
// workers to send what they have to.
func (n *notifier) finish(ctx context.Context) {
	for {
		n.mu.Lock()
		k := n.unsent()
		n.mu.Unlock()
		if k == 0 {
			return
		}
		select {
		case <-n.idle:
		case <-ctx.Done():
			return
		}
	}
}

// changed is told of a change of the node at href (n, when it is put), or
// of its deletion.
func (n *notifier) changed(ctx context.Context, href string, node *Node, deleted bool) {
	if node != nil && node.Resource == "Subscription" {
		n.index(ctx, node)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if deleted {
		for h, sub := range n.subs {
			switch {
			case within(h, href):
				n.drop(sub)
			case within(sub.resource, href):
				sub.status = NotificationResourceDeleted
				n.schedule(sub)
			}
		}
	}
	for _, sub := range n.subs {
		if sub.status == NotificationDefault && n.matches(sub, href) {
			sub.dirty = true
			n.schedule(sub)
		}
	}
}

// within reports whether href is base or below it.
func within(href, base string) bool {
	return href == base || strings.HasPrefix(href, strings.TrimSuffix(base, "/")+"/")
}

// matches reports whether a change of href is a change of the resource
// sub subscribes to: the resource itself, or an item of the list it is,
// below it or a member of it (n.lists). It reads no store: a change of
// every device is matched against every subscription. The caller holds
// n.mu.
func (n *notifier) matches(sub *subscription, href string) bool {
	if sub.resource == href {
		return true
	}
	if !sub.list {
		return false
	}
	if path.Dir(href) == sub.resource {
		return true
	}
	l := n.lists[sub.resource]
	if l == nil || l.unknown {
		return true
	}
	_, ok := l.members[href]
	return ok
}

// member notes that member was added to the list at list, or removed from
// it.
func (n *notifier) member(list, member string, added bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := n.lists[list]
	switch {
	case l == nil:
	case added:
		l.members[member] = struct{}{}
	default:
		delete(l.members, member)
	}
}

// track makes n.lists keep the members of the list sub subscribes to, if
// it is a list, and stops keeping those of the list it subscribed to
// before. It returns the href of a list whose members are to be read
// (readMembers). The caller holds n.mu.
func (n *notifier) track(sub *subscription) string {
	want := ""
	if sub.list {
		want = sub.resource
	}
	if sub.tracked == want {
		return ""
	}
	n.untrack(sub)
	if want == "" {
		return ""
	}
	sub.tracked = want
	l := n.lists[want]
	if l == nil {
		l = &listMembers{members: map[string]struct{}{}, unknown: true}
		n.lists[want] = l
	}
	l.subs++
	if l.unknown {
		return want
	}
	return ""
}

// untrack stops keeping the members of the list of sub for it. The caller
// holds n.mu.
func (n *notifier) untrack(sub *subscription) {
	if sub.tracked == "" {
		return
	}
	if l := n.lists[sub.tracked]; l != nil {
		if l.subs--; l.subs <= 0 {
			delete(n.lists, sub.tracked)
		}
	}
	sub.tracked = ""
}

// readMembers reads the members of the list at list into n.lists, once a
// subscription to it is indexed: on the goroutine that posts or loads the
// subscription. The members added or removed meanwhile are kept as well;
// one removed meanwhile may stay, and match a change of it. While they
// cannot be read, every change matches.
func (n *notifier) readMembers(ctx context.Context, list string) {
	members, err := n.s.store.Members(ctx, list)
	n.mu.Lock()
	defer n.mu.Unlock()
	l := n.lists[list]
	if l == nil || err != nil {
		return
	}
	for _, m := range members {
		l.members[m.Href] = struct{}{}
	}
	l.unknown = false
}

// index adds or updates the subscription of the node.
func (n *notifier) index(ctx context.Context, node *Node) {
	doc, ok := node.Value.(*ieee20305.Subscription)
	if !ok {
		return
	}
	target, err := n.s.store.Get(ctx, doc.SubscribedResource)
	list := err == nil && isList(target.Value)
	kind := ""
	if err == nil {
		kind = target.Resource
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	sub := n.subs[node.Href]
	if sub == nil {
		sub = &subscription{href: node.Href}
		sub.ctx, sub.stop = context.WithCancel(n.ctx)
		n.subs[node.Href] = sub
	}
	sub.resource, sub.kind, sub.list, sub.uri, sub.limit, sub.owner = doc.SubscribedResource, kind, list, doc.NotificationURI, uint32(doc.Limit), node.Owner
	if read := n.track(sub); read != "" {
		n.mu.Unlock()
		n.readMembers(ctx, read)
		n.mu.Lock()
	}
}

// drop removes sub, and stops its worker. The caller holds n.mu.
func (n *notifier) drop(sub *subscription) {
	if n.subs[sub.href] == sub {
		delete(n.subs, sub.href)
	}
	n.untrack(sub)
	sub.stop()
}

// current returns a copy of what sub notifies, and where, and whether sub
// is still a subscription of the notifier.
func (n *notifier) current(sub *subscription) (*subscription, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return &subscription{href: sub.href, resource: sub.resource, kind: sub.kind, list: sub.list,
		uri: sub.uri, limit: sub.limit, owner: sub.owner}, n.subs[sub.href] == sub
}

// schedule starts the worker of sub if it has none. The caller holds n.mu.
// A server without a NotificationClient (whose store may hold
// subscriptions of an earlier one) sends nothing.
func (n *notifier) schedule(sub *subscription) {
	if sub.running || n.ctx.Err() != nil || n.client == nil {
		return
	}
	sub.running = true
	t := n.s.goroutines.Start()
	go n.work(sub, t)
}

// work sends the notifications of sub until it has none to send. Code of
// the application it calls (a hook, the Store, the Profile's codec,
// NotificationRetry, NotificationURIAllowed, the Authorizer, the
// NotificationClient and its Transport) that panics or ends the goroutine
// (runtime.Goexit) ends that attempt only: see abandon.
//
// From the time work takes a notification to send until it looks for the
// next one, it counts as running application code (t.Enter): Close does
// not wait for it then, and abandons it.
func (n *notifier) work(sub *subscription, t *track.Goroutine) {
	defer t.End()
	defer func() {
		select {
		case n.idle <- struct{}{}:
		default:
		}
	}()
	returned := false
	var (
		kind  string
		start time.Time // of the delivery in progress, if any
	)
	defer func() {
		if !returned {
			t.Enter()
			n.abandon(sub, kind, start, recover())
		}
	}()
	for {
		t.Leave()
		n.mu.Lock()
		status := sub.status
		kind = sub.kind
		if (!sub.dirty && status == NotificationDefault) || n.ctx.Err() != nil || n.subs[sub.href] != sub {
			sub.running = false
			n.mu.Unlock()
			returned = true
			return
		}
		sub.dirty = false
		owner := sub.owner
		n.mu.Unlock()
		if n.s.unrecorded(owner) {
			// No notification to a device the server has no record of,
			// until it posts its EndDevice or the operator provisions it.
			n.withheld.Add(1)
			if status == NotificationDefault {
				continue
			}
			t.Enter()
			n.cancel(sub)
			returned = true
			return
		}
		t.Enter()
		start = time.Now()
		err := n.deliver(sub, status)
		took := time.Since(start)
		start = time.Time{}
		if err != nil && sub.ctx.Err() != nil && n.ctx.Err() == nil {
			// The subscription was deleted: it is notified no more.
			n.mu.Lock()
			sub.running = false
			n.mu.Unlock()
			returned = true
			return
		}
		if nm, ok := n.s.metrics.(NotificationMetrics); ok && !errors.Is(err, context.Canceled) {
			delivered := err
			if errors.Is(err, errCancelled) {
				delivered = nil
			}
			n.notified(nm, kind, took, delivered)
			if status != NotificationDefault || err != nil {
				cancelled := status
				if cancelled == NotificationDefault {
					cancelled = NotificationCancelled
				}
				n.cancelled(nm, kind, uint8(cancelled))
			}
		}
		if status != NotificationDefault || err != nil {
			if err != nil && !errors.Is(err, errCancelled) && n.ctx.Err() == nil {
				n.s.log.Warnf("cancelling subscription %s: its notifications fail: %v", sub.href, err)
			}
			n.cancel(sub)
			returned = true
			return
		}
	}
}

// abandon ends the worker of sub whose call of the application's code did
// not return normally: value is what that code panicked with, nil for
// runtime.Goexit. The failure is logged at Error level and counted; the
// delivery in progress, which started at start, is reported to
// NotificationMetrics as a notification that failed. The subscription
// stays: it is notified at its next change, at once when one came during
// the attempt. The process and the other subscriptions go on.
func (n *notifier) abandon(sub *subscription, kind string, start time.Time, value any) {
	n.failed.Add(1)
	name := "the notification of subscription " + sub.href
	var failure *callback.Error
	if value != nil {
		failure = callback.Recovered(name, value)
		callback.Report(n.s.log, failure)
	} else {
		failure = &callback.Error{Callback: name, Value: "runtime.Goexit in code of the application"}
		n.s.log.Errorf("%v: it is sent at the next change", failure)
	}
	if nm, ok := n.s.metrics.(NotificationMetrics); ok && !start.IsZero() {
		n.notified(nm, kind, time.Since(start), failure)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	sub.running = false
	if sub.dirty && n.subs[sub.href] == sub {
		n.schedule(sub)
	}
}

// notified and cancelled call the NotificationMetrics of the application:
// a method that does not return normally is stopped here and logged, and
// the worker goes on. It holds no lock of the notifier.
func (n *notifier) notified(nm NotificationMetrics, resource string, d time.Duration, err error) {
	defer callback.Rescue(n.s.log, "NotificationMetrics.OnNotification")
	nm.OnNotification(resource, d, err)
}

func (n *notifier) cancelled(nm NotificationMetrics, resource string, status uint8) {
	defer callback.Rescue(n.s.log, "NotificationMetrics.OnSubscriptionCancelled")
	nm.OnSubscriptionCancelled(resource, status)
}

// cancel drops sub, and deletes its resource unless sub was dropped
// already: the href may then be another subscription's.
func (n *notifier) cancel(sub *subscription) {
	n.mu.Lock()
	sub.running = false
	mine := n.subs[sub.href] == sub
	n.drop(sub)
	n.mu.Unlock()
	if mine && n.ctx.Err() == nil {
		_ = n.s.store.Delete(n.ctx, sub.href)
	}
}

// deliver sends the notification of sub, retrying with backoff; the
// subscription and its resource are read again for each attempt. It stops
// when sub is dropped.
func (n *notifier) deliver(sub *subscription, status ieee20305.UInt8) error {
	policy := n.s.cfg.NotificationRetry
	if policy == nil {
		policy = ieee20305.ExponentialBackoff{Initial: time.Second, Max: 5 * time.Minute, Attempts: -1}
	}
	cancelAfter := n.s.cfg.NotificationCancelAfter
	if cancelAfter <= 0 {
		cancelAfter = 24 * time.Hour
	}
	var first time.Time
	for attempt := 0; ; attempt++ {
		t, ok := n.current(sub)
		if !ok {
			return sub.ctx.Err()
		}
		body, st, err := n.build(sub.ctx, t, status)
		if err != nil {
			return err
		}
		status = st
		err = n.post(sub.ctx, t.owner, t.uri, body)
		if err == nil {
			if status != NotificationDefault {
				return errCancelled
			}
			return nil
		}
		if first.IsZero() {
			first = time.Now()
		}
		retry, wait := policy.ShouldRetry(attempt, err)
		if !retry || time.Since(first)+wait > cancelAfter {
			return err
		}
		n.s.log.Warnf("notification %d of subscription %s to %s failed, again in %v: %v", attempt+1, sub.href, t.uri, wait, err)
		timer := time.NewTimer(wait)
		select {
		case <-sub.ctx.Done():
			timer.Stop()
			return sub.ctx.Err()
		case <-timer.C:
		}
	}
}

// errCancelled ends a subscription whose cancellation was sent.
var errCancelled = errors.New("server: subscription cancelled")

// build returns the notification of t, a copy of a subscription: the
// resource as the owner of the subscription reads it now, or the
// cancellation status, which build sets when the owner may no longer read
// the resource.
func (n *notifier) build(ctx context.Context, t *subscription, status ieee20305.UInt8) ([]byte, ieee20305.UInt8, error) {
	now := ieee20305.TimeType(n.s.clock().Unix())
	note := &ieee20305.Notification{SubscriptionURI: t.href, CreatedDateTime: &now}
	note.SubscribedResource = t.resource
	p := n.principal(t.owner)
	if status == NotificationDefault {
		doc, err := n.read(ctx, p, t)
		switch {
		case errors.Is(err, ErrNoNode):
			status = NotificationResourceDeleted
		case err != nil:
			status = NotificationCancelled
		default:
			if h, ok := doc.(ieee20305.Hrefer); !ok || h.GetHref() == "" {
				setHref(doc, t.resource)
			}
			n.s.dressLinks(ctx, p, doc)
			note.Resource = &ieee20305.AnyResource{Value: doc}
		}
	}
	note.Status = status
	out, err := n.s.profile.Codec(p.Edition).Marshal(note)
	return out, status, err
}

// read returns the resource of t, a copy of a subscription, as p reads it.
func (n *notifier) read(ctx context.Context, p Principal, t *subscription) (any, error) {
	node, err := n.s.store.Get(ctx, t.resource)
	if err != nil {
		return nil, err
	}
	if node.Value == nil {
		return nil, ErrNoNode
	}
	if !n.s.canRead(p, node) {
		return nil, httpError(http.StatusForbidden, "%s", t.resource)
	}
	q := Query{Limit: t.limit, HasLimit: true}
	if err := n.s.authorizeNotification(ctx, p, t, node, q); err != nil {
		return nil, err
	}
	r, _ := http.NewRequestWithContext(ctx, http.MethodGet, t.resource, nil)
	req := &Request{Request: r, Principal: p, Node: node, Spec: n.s.resources[node.Resource], Query: q}
	if h := n.s.hooks[node.Resource].Get; h != nil {
		return h(ctx, req)
	}
	if isList(node.Value) {
		return n.s.list(ctx, req)
	}
	return node.Value, nil
}

// principal returns the principal of the device lfdi.
func (n *notifier) principal(lfdi string) Principal {
	p := Principal{Edition: n.s.cfg.DefaultEdition}
	if l, err := security.ParseLFDI(lfdi); err == nil {
		p.LFDI, p.SFDI = l, l.SFDI()
	}
	if d, ok := n.s.knownDevice(lfdi); ok {
		p.EndDevice, p.Edition, p.Role = d.EndDevice, d.Edition, d.Role
	}
	return p
}

// post sends a notification of a subscription of owner to uri, within
// the timeout of one attempt, once it holds a slot of the owner's share
// and one of the server (see acquire). The URI is checked again here, not
// only when the subscription was posted: a persistent store may hold
// subscriptions an earlier configuration accepted.
func (n *notifier) post(ctx context.Context, owner, uri string, body []byte) error {
	u, err := n.s.notificationURL(ctx, uri)
	if err != nil {
		return err
	}
	release, err := n.acquire(ctx, n.shareKey(owner))
	if err != nil {
		return err
	}
	defer release()
	actx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(actx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", MediaType)
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return &ieee20305.StatusError{Method: http.MethodPost, Path: uri, StatusCode: resp.StatusCode}
	}
	return nil
}

// shareKey returns the owner whose share the subscriptions of the device
// owner take: the aggregator that manages the device, so that the devices
// an aggregator registers, whatever their number, share one share with it;
// one for all the devices the server has no record of (Unrecorded);
// otherwise the device itself ("" for the operator). It is the budget of
// the device's resources (budgetOf).
func (n *notifier) shareKey(owner string) string { return n.s.budgetOf(owner) }

// acquire takes a slot of the share of owner, and then one of the server,
// and returns the func that releases both. An owner holds at most n.share
// slots at once, so that the deliveries of one device, or of the devices
// of one aggregator, never take every slot of the server. It waits for
// both for at most n.slotWait, and fails with errNoSlot after that, or
// with the error of ctx when ctx ends first, or with that of the
// notifier's context once the server is closed.
func (n *notifier) acquire(ctx context.Context, owner string) (release func(), err error) {
	n.sharesMu.Lock()
	o := n.shares[owner]
	if o == nil {
		o = &ownerShare{sem: make(chan struct{}, n.share)}
		n.shares[owner] = o
	}
	o.users++
	n.sharesMu.Unlock()
	leave := func() {
		n.sharesMu.Lock()
		if o.users--; o.users == 0 {
			delete(n.shares, owner)
		}
		n.sharesMu.Unlock()
	}
	timer := time.NewTimer(n.slotWait)
	defer timer.Stop()
	select {
	case o.sem <- struct{}{}:
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	case <-timer.C:
		leave()
		n.slotTimeouts.Add(1)
		return nil, errNoSlot
	}
	select {
	case n.sem <- struct{}{}:
	case <-ctx.Done():
		<-o.sem
		leave()
		return nil, ctx.Err()
	case <-timer.C:
		<-o.sem
		leave()
		n.slotTimeouts.Add(1)
		return nil, errNoSlot
	}
	release = func() {
		<-n.sem
		<-o.sem
		leave()
	}
	// Close ends the notifier's context before those of the deliveries: a
	// slot that a delivery gave back as Close ended it starts no other.
	if err := n.ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// loadSubscriptions indexes the subscriptions of the store, after a
// restart with a persistent store.
func (n *notifier) loadSubscriptions(ctx context.Context) error {
	hrefs, err := n.s.store.Hrefs(ctx)
	if err != nil {
		return err
	}
	for _, h := range hrefs {
		if node, err := n.s.store.Get(ctx, h); err == nil && node.Resource == "Subscription" {
			n.index(ctx, node)
		}
	}
	return nil
}

// checkSubscription checks the Subscription a client posts or puts: XML,
// a notificationURI of https, and a resource the client reads that takes
// subscriptions.
func (s *Server) checkSubscription(ctx context.Context, r *Request) error {
	if s.cfg.NotificationClient == nil {
		return httpError(http.StatusMethodNotAllowed, "the server sends no notifications")
	}
	sub, ok := r.Doc.(*ieee20305.Subscription)
	if !ok {
		return nil
	}
	bad := func(reason ieee20305.UInt16, format string, a ...any) error {
		return &HTTPError{Status: http.StatusBadRequest, Reason: reason, Err: fmt.Errorf(format, a...)}
	}
	if sub.Encoding != 0 {
		return bad(ReasonUnsupported, "encoding %d: the server sends XML (0)", sub.Encoding)
	}
	if _, err := s.notificationURL(ctx, sub.NotificationURI); err != nil {
		if errors.Is(err, ieee20305.ErrForbidden) {
			return &HTTPError{Status: http.StatusForbidden, Err: err}
		}
		return bad(ReasonInvalidRequest, "notificationURI %q is no https URL", sub.NotificationURI)
	}
	target, err := s.store.Get(ctx, sub.SubscribedResource)
	if err != nil || target.Value == nil || !s.canRead(r.Principal, target) {
		return bad(ReasonInvalidRequest, "subscribedResource %q is no resource of the client", sub.SubscribedResource)
	}
	if !subscribable(target.Value) {
		return bad(ReasonUnsupported, "%s takes no subscriptions", sub.SubscribedResource)
	}
	return nil
}

// notificationURL parses a notificationURI and checks it: an https URL
// with a host (ieee20305.ErrBadRequest otherwise) that
// NotificationURIAllowed, or NotificationURIAllowedContext with ctx,
// allows (ieee20305.ErrForbidden otherwise; one that panics refuses).
func (s *Server) notificationURL(ctx context.Context, uri string) (*url.URL, error) {
	u, err := url.Parse(uri)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return nil, fmt.Errorf("%w: notificationURI %q is no https URL", ieee20305.ErrBadRequest, uri)
	}
	name, allowed := "Config.NotificationURIAllowed", s.cfg.NotificationURIAllowed
	switch {
	case s.cfg.NotificationURIAllowedContext != nil:
		name = "Config.NotificationURIAllowedContext"
		allowed = func(u *url.URL) bool { return s.cfg.NotificationURIAllowedContext(ctx, u) }
	case allowed == nil:
		allowed = DefaultNotificationURIAllowed
	}
	ok := false
	if failed := callback.Do(s.log, name, func() { ok = allowed(u) }); failed != nil {
		ok = false
	}
	if !ok {
		s.uriRefused.Add(1)
		return nil, fmt.Errorf("%w: %w: notificationURI %q is not allowed", ieee20305.ErrForbidden, errNotificationURI, uri)
	}
	return u, nil
}

// subscribable reports whether a document takes subscriptions: its type
// has the subscribable attribute, which is not 0 (none).
func subscribable(v any) bool {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return false
	}
	f := rv.Elem().FieldByName("Subscribable")
	if !f.IsValid() {
		return false
	}
	return f.IsNil() || f.Elem().Uint() != 0
}

// createSubscription is the POST of a Subscription.
func (s *Server) createSubscription(ctx context.Context, r *Request) (string, error) {
	if err := s.checkSubscription(ctx, r); err != nil {
		return "", err
	}
	href, err := s.createDefault(ctx, r)
	if err == nil {
		sub := r.Doc.(*ieee20305.Subscription)
		s.log.Infof("subscription %s of %s to %s, notified at %s", href, r.Principal.LFDI, sub.SubscribedResource, sub.NotificationURI)
	}
	return href, err
}

// updateSubscription is the PUT of a Subscription.
func (s *Server) updateSubscription(ctx context.Context, r *Request) error {
	if err := s.checkSubscription(ctx, r); err != nil {
		return err
	}
	return s.replace(ctx, r)
}

// DefaultNotificationURIAllowed is the NotificationURIAllowed of a server
// without one: it refuses the hosts a device must not make the server
// connect to with its certificate: localhost and the other names of
// loopback in common hosts files (ip6-localhost, ip6-loopback,
// localhost.localdomain, localhost6), and literal loopback, unspecified,
// link-local and multicast addresses (cloud metadata services are
// link-local), with or without an IPv6 zone. It applies the same checks to
// the IPv4 address an IPv6 literal embeds: IPv4-mapped (::ffff:0:0/96),
// IPv4-compatible (::/96), IPv4-translated (::ffff:0:0:0/96, RFC 2765),
// NAT64 (64:ff9b::/96, RFC 6052) and 6to4 (2002::/16, RFC 3056). It also
// refuses names with an empty label, after any trailing dots, and hosts
// whose last label is a number, such as 127.1, 2130706433 or 0x7f000001:
// they are no DNS names (RFC 1123, section 2.1), and the system resolver
// of some platforms reads them as IPv4 addresses (inet_aton). A host name
// is not resolved: what the names of a network reach is for the operator's
// own NotificationURIAllowed, or its network, to decide.
func DefaultNotificationURIAllowed(u *url.URL) bool {
	host := strings.ToLower(strings.TrimRight(u.Hostname(), "."))
	if host == "" || loopbackNames[host] || strings.HasSuffix(host, ".localhost") {
		return false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		if strings.HasPrefix(host, ".") || strings.Contains(host, "..") {
			return false
		}
		return !numericLabel(host[strings.LastIndexByte(host, '.')+1:])
	}
	addr = addr.Unmap()
	if v4, ok := embeddedIPv4(addr); ok && !allowedIP(v4) {
		return false
	}
	return allowedIP(addr)
}

// loopbackNames are the names of loopback addresses in the hosts files of
// common systems.
var loopbackNames = map[string]bool{
	"localhost": true, "localhost.localdomain": true,
	"localhost6": true, "localhost6.localdomain6": true,
	"ip6-localhost": true, "ip6-loopback": true,
}

// allowedIP reports whether a is no loopback, unspecified, link-local or
// multicast address.
func allowedIP(a netip.Addr) bool {
	ip := net.IP(a.AsSlice())
	return !ip.IsLoopback() && !ip.IsUnspecified() && !ip.IsLinkLocalUnicast() &&
		!ip.IsLinkLocalMulticast() && !ip.IsMulticast() && !ip.IsInterfaceLocalMulticast()
}

// embeddedIPv4 returns the IPv4 address an IPv6 address embeds by its
// prefix: IPv4-compatible (::/96), IPv4-translated (::ffff:0:0:0/96),
// NAT64 well-known (64:ff9b::/96) or 6to4 (2002::/16). IPv4-mapped
// addresses are unmapped before.
func embeddedIPv4(a netip.Addr) (netip.Addr, bool) {
	if !a.Is6() {
		return netip.Addr{}, false
	}
	b := a.As16()
	var zero [12]byte
	translated := [12]byte{8: 0xff, 9: 0xff}
	nat64 := [12]byte{0: 0x00, 1: 0x64, 2: 0xff, 3: 0x9b}
	switch {
	case [12]byte(b[:12]) == zero, [12]byte(b[:12]) == translated, [12]byte(b[:12]) == nat64:
		return netip.AddrFrom4([4]byte(b[12:])), true
	case b[0] == 0x20 && b[1] == 0x02:
		return netip.AddrFrom4([4]byte(b[2:6])), true
	}
	return netip.Addr{}, false
}

// numericLabel reports whether a label is a decimal, octal or hexadecimal
// number, as inet_aton reads the parts of an address.
func numericLabel(l string) bool {
	if rest, ok := strings.CutPrefix(l, "0x"); ok {
		l = rest
		if l == "" {
			return true
		}
		return strings.Trim(l, "0123456789abcdef") == ""
	}
	return l != "" && strings.Trim(l, "0123456789") == ""
}

// NewNotificationClient returns an http.Client for Config.NotificationClient:
// it presents the server's certificate, and verifies the listeners of the
// devices against deviceCAs (security.NotificationTLSConfig). It sets a
// Timeout of one minute; the notifier bounds each attempt to deliver a
// notification to one minute as well, whatever its NotificationClient.
func NewNotificationClient(server tls.Certificate, deviceCAs *x509.CertPool) *http.Client {
	return &http.Client{Transport: &http.Transport{
		TLSClientConfig:     security.NotificationTLSConfig(server, deviceCAs),
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConnsPerHost: 8,
	}, Timeout: time.Minute}
}
