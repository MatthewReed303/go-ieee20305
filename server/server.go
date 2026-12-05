// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"crypto/x509"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/internal/clocks"
	"github.com/otfabric/go-ieee20305/internal/track"
	"github.com/otfabric/go-ieee20305/schedule"
)

// Profile is what a server needs of the documents it serves: those of
// package ieee20305 by default (StandardProfile), or those of a profile
// package, such as CSIP-AUS, which adds its own resources and elements.
type Profile struct {
	// Codec returns the codec of the documents for a client of edition e.
	Codec func(e ieee20305.Edition) ieee20305.Codec
	// NewElement returns a pointer to a new document of the element name,
	// or nil.
	NewElement func(name xml.Name) any
	// Clone deep-copies a document, or returns nil for a foreign value.
	Clone func(v any) any
	// ElementName returns the document element of a document.
	ElementName func(v any) (xml.Name, bool)
	// Derives reports whether the document element elem is, or derives
	// from, the element of: see ieee20305.Derives.
	Derives func(elem, of string) bool
	// Resources are resources the profile adds to those of the WADL.
	Resources []ieee20305.ResourceSpec
	// Parts are the resources the profile adds to the parts of a resource
	// (see Admin.Create), by WADL resource ID: the ConnectionPoint of an
	// EndDevice in CSIP-AUS, say.
	Parts map[string][]string
}

// StandardProfile serves the documents of package ieee20305.
func StandardProfile() *Profile {
	return &Profile{
		Codec:       func(e ieee20305.Edition) ieee20305.Codec { return e.Codec() },
		NewElement:  ieee20305.NewElement,
		Clone:       ieee20305.Clone,
		ElementName: ieee20305.ElementName,
		Derives:     ieee20305.Derives,
	}
}

// Config configures a Server. The zero value serves an empty resource tree
// with an in-memory store.
type Config struct {
	// Store holds the resources; NewMemStore when nil.
	Store Store
	// Clock is the time of the server; time.Now when nil.
	Clock func() time.Time
	// Profile is the profile of the documents; StandardProfile when nil.
	Profile *Profile
	// DefaultEdition is the edition of IEEE 2030.5 the server speaks to a
	// client whose device record does not say (see DeviceSpec.Edition).
	DefaultEdition ieee20305.Edition
	// PeerCertificates returns the certificate chain of the client of a
	// request: by default r.TLS.PeerCertificates. A TLS stack whose
	// connections are not *crypto/tls.Conn (such as the CCM_8 module)
	// supplies its own. It is delegated: the server takes the first
	// certificate of the chain as the client's identity (its LFDI), so it
	// must return only a chain the TLS layer verified for client
	// authentication, as security.ServerTLSConfig and tlsccm do. An error
	// answers 403.
	PeerCertificates func(r *http.Request) ([]*x509.Certificate, error)
	// MaxRequestBytes limits the size of a request body; 1 MiB when zero.
	MaxRequestBytes int64
	// DefaultLimit is the number of items of a list page when the request
	// gives no l parameter: 1, as IEEE 2030.5 specifies, when zero.
	DefaultLimit uint32
	// MaxLimit caps the l parameter; 255 when zero.
	MaxLimit uint32
	// EnableDiscouraged lists, by WADL resource ID, the methods the WADL
	// discourages that the server supports nonetheless.
	EnableDiscouraged map[string][]string
	// Disable lists, by WADL resource ID, methods the server refuses
	// although the WADL makes them mandatory or optional.
	Disable map[string][]string
	// InBandRegistration lets a device the server was not given
	// (Admin.ProvisionDevice) register itself by posting its EndDevice to the
	// EndDeviceList. The server creates its resources, without a
	// Registration until Admin.Register.
	InBandRegistration bool
	// AggregatorFirstClaim lets an aggregator register (post the EndDevice
	// of) a device the server was not given (Admin.ProvisionDevice), which
	// it then manages: the first aggregator to claim an LFDI gets it, as
	// aggregators of CSIP-AUS enrol the devices of their sites. By default
	// an aggregator registers only the devices the operator assigned it
	// (DeviceSpec.ManagedBy), and never, with or without this option, a
	// device the operator gave the server without assigning it to that
	// aggregator. Since v0.17.0; before, first claim was the default.
	//
	// WARNING: with AggregatorFirstClaim, an aggregator takes any LFDI the
	// operator has not provisioned yet: it registers, and from then on
	// acts for, a device it does not manage, which neither the device nor
	// another aggregator can then take back, up to MaxManagedDevices of
	// them. Enable it only for aggregators that every party trusts to
	// claim only the devices of their own sites, and provision the devices
	// of other parties before they connect.
	AggregatorFirstClaim bool
	// AssignedDevicesOnly lets an aggregator register only the devices the
	// operator assigned it (DeviceSpec.ManagedBy), which is the default
	// since v0.17.0: set, it overrides AggregatorFirstClaim.
	//
	// Deprecated: aggregators register only the devices assigned to them
	// unless AggregatorFirstClaim.
	AssignedDevicesOnly bool
	// ClientLists names, by WADL resource ID, lists of every client that
	// clients may post to, besides MirrorUsagePointList and ResponseList.
	ClientLists map[string]bool
	// PollRate is the pollRate of DeviceCapability, in seconds; 900 when
	// zero.
	PollRate uint32
	// NotificationClient sends the notifications of subscriptions, with the
	// certificate of the server as its client certificate. Without one the
	// server takes no subscriptions.
	NotificationClient *http.Client
	// NotificationURIAllowed decides whether the server sends the
	// notifications of a subscription to its notificationURI, which a
	// device chooses: DefaultNotificationURIAllowed when nil. A refused
	// subscription is answered 403. It is delegated: it replaces the
	// default, so an implementation should refuse what
	// DefaultNotificationURIAllowed refuses before it allows anything
	// (the server checks the https scheme and the host itself). It is
	// asked when a subscription is posted or put, on the request's
	// goroutine, and before each attempt to deliver a notification, on the
	// goroutine of the subscription. One that panics refuses, and is
	// logged; a refusal is counted (Stats.RefusedNotificationURIs). Close
	// does not wait for it on the goroutine of a subscription (see
	// Server.Close).
	NotificationURIAllowed func(u *url.URL) bool
	// NotificationURIAllowedContext is NotificationURIAllowed with the
	// context of the request, or of the attempt to deliver a notification,
	// which Close ends. Set one of the two: New refuses both. Since
	// v0.12.0.
	NotificationURIAllowedContext func(ctx context.Context, u *url.URL) bool
	// NotificationWorkers bounds the notifications sent at once: 16 when
	// zero. The subscriptions of one owner have at most
	// NotificationWorkersPerOwner of them at once. An owner is the
	// aggregator that manages the device whose subscriptions they are,
	// together with every other device it manages and its own
	// subscriptions; a device no aggregator manages; or the operator. An
	// attempt that finds none of its owner's or none of the server's free
	// within 30 seconds fails with an error that matches
	// ieee20305.ErrUnavailable, which the default NotificationRetry
	// retries; it is counted (Stats.NotificationSlotTimeouts).
	NotificationWorkers int
	// NotificationWorkersPerOwner bounds the notifications of one owner
	// (see NotificationWorkers) sent at once: an eighth of
	// NotificationWorkers when zero (2 of the default 16), and at least
	// one, so that it takes 8 owners to hold every worker; at most
	// NotificationWorkers; negative is ErrConfiguration. Raise it for an
	// aggregator whose devices need more at once. Since v0.11.0.
	NotificationWorkersPerOwner int
	// NotificationRetry decides whether a notification that could not be
	// delivered is sent again, and when: when nil, it is sent again while
	// the listener answers 5xx (503 and 429 included), after a delay that
	// doubles from 1 s to 5 min, with jitter. A transport error (a
	// listener that cannot be reached) or a timeout is not retried by the
	// default. A notification refused with a 4xx, or not sent again,
	// cancels its subscription.
	NotificationRetry ieee20305.RetryPolicy
	// NotificationCancelAfter cancels a subscription whose notifications
	// have failed for this long: 24 hours when zero.
	NotificationCancelAfter time.Duration
	// EventClock is the clock of the lifecycle of events (when they become
	// active): Clock when nil.
	//
	// The server reads Clock, or EventClock's Now, on the goroutines of
	// requests and of status writes, never on the timer of its events,
	// which serves every device: between two readings it keeps the time of
	// the events by the operating system's clock, corrected by the last
	// reading, with timers of the operating system. EventClock's AfterFunc
	// is not called. Before v0.17.0 the timer of the events read the
	// clock, and called EventClock's AfterFunc, and every event of every
	// device stayed in its state while a reading blocked.
	EventClock schedule.Clock
	// OnResponse, when set, is called with each new Response a client
	// posts, and its href: once the server stored it, before it answers
	// the request, on the request's goroutine. A Response posted again is
	// not new. One that panics is stopped there and logged, and the
	// request is answered as if it had returned.
	OnResponse func(ctx context.Context, href string, response any)
	// MaxListItems caps the lists clients post to, such as LogEvents,
	// Responses and the Readings of mirrors: the oldest items beyond it are
	// deleted. 1000 when zero; no cap when negative. An operator's posts
	// are not capped.
	MaxListItems int
	// MaxDeviceResources caps the resources one device owns: its EndDevice
	// with what the server creates in it, and what clients create for it
	// (the DERs, LogEvents, Responses and subscriptions it posts, its
	// mirrors with their readings, the answers to its flow reservation
	// requests). A request of a client that would create a resource
	// beyond it is refused with 403 and counted (Stats); what the device
	// owns stays. 100 times MaxListItems when zero (100000 by default); no
	// cap when negative, or when zero with a negative MaxListItems. An
	// operator's requests and Admin are not capped. The server counts
	// with the Store when it is an OwnerCounter. An aggregator and the
	// devices it manages (DeviceSpec.ManagedBy, or registered by it) have
	// one cap together: the resources of all of them count against it, so
	// that the devices an aggregator registers, whatever their number,
	// take no more than one device may; the server's record of who manages
	// each of them (see MaxManagedDevices) is one of them. Since v0.11.0;
	// raise it for an aggregator whose devices need more.
	MaxDeviceResources int
	// MaxManagedDevices caps the devices one aggregator registers that the
	// server was not given (Admin.ProvisionDevice), which it may with
	// AggregatorFirstClaim: a registration beyond it is refused with 403,
	// as a request beyond MaxDeviceResources is, and counted
	// (Stats.RefusedResources). The devices the operator assigned the
	// aggregator (DeviceSpec.ManagedBy) do not count. 1000 when zero; no
	// cap when negative. Since v0.11.0.
	//
	// The server keeps, in its Store, a record of each device it creates
	// an EndDevice for: whether an aggregator manages it, and which. The
	// record is a Node at /_device/ and the device's LFDI, without a
	// Value, that no client reads; a persistent Store keeps it as it keeps
	// any Node. After a restart, a device the aggregator registered is
	// still its own, and counts against both caps. A device whose
	// EndDevice the server finds without a record, as in a store of
	// v0.10.0 and before, creates no resources and is sent no
	// notifications (Stats.WithheldNotifications) until the operator
	// provisions it (Admin.ProvisionDevice) or it posts its EndDevice
	// itself.
	MaxManagedDevices int
	// EventRetention is how long after its end the server keeps an event in
	// its scheduler (not in its store): 24 hours when zero.
	EventRetention time.Duration
	// FlowPolicy answers the FlowReservationRequests of devices: GrantAll
	// when nil. See FlowPolicy.
	FlowPolicy FlowPolicy
	// Authorizer, when set, decides every request of a client before the
	// server handles it, and every notification before the server reads
	// its resource: see Authorizer. Without one the server handles
	// requests by its own access control alone.
	Authorizer Authorizer
	// OnAuthorization, when set, receives each decision of the Authorizer
	// (see AuthorizationDecision), on the goroutine of the decision, after
	// it and before the server handles the request. It needs an
	// Authorizer: New fails without one. It must return at once: the
	// request waits. One that panics is stopped there and logged, and
	// changes nothing.
	OnAuthorization func(AuthorizationDecision)
	// OnRequestDone, when set, receives each request the server finished
	// (see RequestReport): on the goroutine net/http serves the request
	// on, after the answer was handed to the http.ResponseWriter, and also
	// for a request whose handling did not return normally. It must return
	// at once: the request's goroutine waits. One that panics is stopped
	// there and logged, and changes nothing.
	OnRequestDone func(RequestReport)
	// Metrics receives the requests of the server (and, when it is one, its
	// notifications and event transitions), to count and time them; none
	// when nil.
	Metrics Metrics
	// Hooks override or extend the handling of resources, by WADL resource
	// ID; they run before the built-in function sets. A hook replaces the
	// handling of its method, with the access control of changes that
	// handling does: see Hooks.
	Hooks map[string]Hooks
	// Logger receives the server's log (see ieee20305.Logger); none when
	// nil.
	Logger ieee20305.Logger
}

// Server is an IEEE 2030.5 server: an http.Handler to serve over TLS with
// client certificates (security.ServerTLSConfig). It is safe for concurrent
// use.
type Server struct {
	cfg     Config
	profile *Profile
	store   Store
	clock   func() time.Time
	// eventTime is the clock of the scheduler of the events: the
	// operating system's, corrected by the last reading of Clock (or of
	// EventClock), which the goroutines of requests and status writes
	// take. Neither the scheduler's timer nor any other goroutine shared
	// by the devices reads the clock of the application.
	eventTime clocks.Offset
	log       ieee20305.Logger
	resources map[string]ieee20305.ResourceSpec
	hooks     map[string]Hooks
	notifier  *notifier
	metrics   Metrics
	events    *events

	mu       sync.Mutex
	counters map[string]int        // per list or parent: the last id allocated
	counted  hrefIndex             // the keys of counters
	devices  map[string]deviceInfo // by LFDI
	// managed are the devices of each aggregator, by the LFDI of the
	// aggregator and then of the device: those of devices whose
	// deviceInfo.ManagedBy is set (setDeviceLocked).
	managed map[string]map[string]struct{}
	// closing is set when Close starts its drain, closed when it ends;
	// drainOnce makes the first Close drain, and the others wait for it.
	closing, closed bool
	drainOnce       sync.Once

	// res are the reservations of the domains of changes (reserve.go):
	// of a device's registration, so that a device that posts its
	// EndDevice twice at once gets one; of the deduplicating creations in
	// a list (Responses, mirrors) and the readings of a device's mirrors;
	// of a budget; of a node whose EventStatus the server keeps.
	res reservations
	// registering counts the registrations in progress of each aggregator
	// of devices the server was not given (takeManaged), under mu.
	registering map[string]int

	// maxOwned is the cap of Config.MaxDeviceResources (0: none), and
	// refused counts the resources refused for it. maxManaged is the cap
	// of Config.MaxManagedDevices (negative: none).
	maxOwned   int
	maxManaged int
	refused    atomic.Uint64
	// trimmed counts the items deleted for Config.MaxListItems, and
	// uriRefused the notificationURIs NotificationURIAllowed refused.
	trimmed    atomic.Uint64
	uriRefused atomic.Uint64

	// requests numbers the requests (RequestReport.ID).
	requests atomic.Uint64

	// goroutines are the server's own: the notifier's workers and the
	// event writer's (see Close).
	goroutines track.Goroutines
}

// Stats are counters of a Server, from New on.
type Stats struct {
	// RefusedResources counts the resources clients were refused because
	// their device owned Config.MaxDeviceResources already.
	RefusedResources uint64
	// TrimmedResources counts the items of lists clients post to that the
	// server deleted, oldest first, to keep Config.MaxListItems.
	TrimmedResources uint64
	// RefusedNotificationURIs counts the notificationURIs
	// Config.NotificationURIAllowed refused: of subscriptions posted or
	// put, and before attempts to deliver a notification.
	RefusedNotificationURIs uint64
	// NotificationSlotTimeouts counts the attempts to deliver a
	// notification that found no slot within their wait: those of the
	// subscription's owner, or all Config.NotificationWorkers, stayed busy.
	NotificationSlotTimeouts uint64
	// DroppedEventTransitions counts the transitions of events whose status
	// the server wrote that EventMetrics was not told of: it had not taken
	// the 256 before them yet, or the server closed first (since v0.17.0:
	// those still queued when the drain of Close ended, and those written
	// after it). Since v0.12.0.
	DroppedEventTransitions uint64
	// EventStatusWriteTimeouts counts the writes of the status of an event
	// that did not finish within 30 s: the reservation of the event stayed
	// held, or the Store did not return. Each was tried again, unless a
	// later transition of its event replaced it, or the server closed.
	// Since v0.16.0.
	EventStatusWriteTimeouts uint64
	// DiscardedStatusWrites counts the writes of the status of an event
	// that Close discarded: still to be written when its drain ended, or
	// to be tried again after a timeout once the server closed. Since
	// v0.17.0.
	DiscardedStatusWrites uint64
	// WithheldNotifications counts the notifications the server did not
	// send because the owner of the subscription is a device it has no
	// record of (see MaxManagedDevices): until the device posts its
	// EndDevice or the operator provisions it. A cancellation withheld so
	// deletes its subscription. Since v0.17.0.
	WithheldNotifications uint64
	// DiscardedNotifications counts the subscriptions whose notification
	// Close cut short: one that was to be sent when its drain ended, or
	// whose delivery was in progress then. Since v0.17.0.
	DiscardedNotifications uint64
}

// Stats returns the counters of s.
func (s *Server) Stats() Stats {
	return Stats{RefusedResources: s.refused.Load(), TrimmedResources: s.trimmed.Load(),
		RefusedNotificationURIs: s.uriRefused.Load(), NotificationSlotTimeouts: s.notifier.slotTimeouts.Load(),
		DroppedEventTransitions: s.events.dropped.Load(), EventStatusWriteTimeouts: s.events.timeouts.Load(),
		DiscardedStatusWrites: s.events.discarded.Load(), DiscardedNotifications: s.notifier.discarded.Load(),
		WithheldNotifications: s.notifier.withheld.Load()}
}

// deviceInfo is what the server knows of a device by its LFDI.
type deviceInfo struct {
	EndDevice string // href
	Edition   ieee20305.Edition
	Role      Role
	ManagedBy string // the LFDI of its aggregator
	// Provisioned is a device the operator gave the server
	// (Admin.ProvisionDevice).
	Provisioned bool
	// Unrecorded is a device whose EndDevice the server found in its store
	// without a record of whether an aggregator manages it (recordOf), as
	// a store of v0.10.0 and before has: it creates no resources and is
	// sent no notifications until the operator provisions it, or it posts
	// its EndDevice itself.
	Unrecorded bool
}

// New returns a Server for cfg.
func New(cfg Config) (*Server, error) {
	s := &Server{cfg: cfg, profile: cfg.Profile, store: cfg.Store, clock: cfg.Clock,
		resources: map[string]ieee20305.ResourceSpec{}, hooks: map[string]Hooks{},
		counters: map[string]int{}, counted: newHrefIndex(), devices: map[string]deviceInfo{},
		managed: map[string]map[string]struct{}{}, registering: map[string]int{}, maxManaged: cfg.MaxManagedDevices}
	if s.profile == nil {
		s.profile = StandardProfile()
	}
	if s.profile.Codec == nil || s.profile.NewElement == nil || s.profile.Clone == nil || s.profile.ElementName == nil || s.profile.Derives == nil {
		return nil, fmt.Errorf("%w: a Profile needs Codec, NewElement, Clone, ElementName and Derives", ieee20305.ErrConfiguration)
	}
	if cfg.NotificationWorkersPerOwner < 0 {
		return nil, fmt.Errorf("%w: a negative Config.NotificationWorkersPerOwner %d", ieee20305.ErrConfiguration, cfg.NotificationWorkersPerOwner)
	}
	if cfg.NotificationURIAllowed != nil && cfg.NotificationURIAllowedContext != nil {
		return nil, fmt.Errorf("%w: Config.NotificationURIAllowed and NotificationURIAllowedContext are both set", ieee20305.ErrConfiguration)
	}
	if cfg.OnAuthorization != nil && cfg.Authorizer == nil {
		return nil, fmt.Errorf("%w: Config.OnAuthorization needs an Authorizer, whose decisions it receives", ieee20305.ErrConfiguration)
	}
	if s.store == nil {
		s.store = NewMemStore(s.profile.Clone)
	}
	if s.clock == nil {
		s.clock = time.Now
	} else if cfg.EventClock == nil {
		s.clock = func() time.Time {
			t := cfg.Clock()
			s.eventTime.Set(t)
			return t
		}
	}
	s.log = callback.Guard(ieee20305.ComponentLogger(cfg.Logger, "server"))
	s.metrics = cfg.Metrics
	if s.metrics == nil {
		s.metrics = NopMetrics{}
	}
	if s.cfg.MaxRequestBytes <= 0 {
		s.cfg.MaxRequestBytes = 1 << 20
	}
	if s.cfg.DefaultLimit == 0 {
		s.cfg.DefaultLimit = 1
	}
	if s.cfg.MaxLimit == 0 {
		s.cfg.MaxLimit = 255
	}
	if s.cfg.PollRate == 0 {
		s.cfg.PollRate = 900
	}
	if s.maxManaged == 0 {
		s.maxManaged = defaultMaxManagedDevices
	}
	switch {
	case cfg.MaxDeviceResources > 0:
		s.maxOwned = cfg.MaxDeviceResources
	case cfg.MaxDeviceResources == 0 && cfg.MaxListItems == 0:
		s.maxOwned = 100 * defaultMaxListItems
	case cfg.MaxDeviceResources == 0 && cfg.MaxListItems > 0:
		s.maxOwned = 100 * min(cfg.MaxListItems, math.MaxInt/100)
	}
	for _, r := range ieee20305.Resources {
		s.resources[r.ID] = r
	}
	for _, r := range s.profile.Resources {
		if _, dup := s.resources[r.ID]; dup {
			return nil, fmt.Errorf("%w: profile resource %s is already a resource", ieee20305.ErrConfiguration, r.ID)
		}
		s.resources[r.ID] = r
	}
	maps.Copy(s.hooks, builtinHooks(s))
	for id, h := range cfg.Hooks {
		if _, ok := s.resources[id]; !ok {
			return nil, fmt.Errorf("%w: hooks for %s, which is no resource", ieee20305.ErrConfiguration, id)
		}
		s.hooks[id] = h.over(s.hooks[id])
	}
	// What runs in the background starts last, and stops if the server
	// cannot start.
	s.notifier = newNotifier(s)
	s.events = newEvents(s)
	s.store = &watchStore{Store: s.store, s: s}
	if err := s.bootstrap(context.Background()); err != nil {
		s.closeBackground()
		return nil, err
	}
	return s, nil
}

// bootstrap creates what every server has: DeviceCapability at /dcap and
// Time at /tm, and the EndDeviceList with in-band registration.
func (s *Server) bootstrap(ctx context.Context) error {
	// missing reports whether the store has no node at href; another error
	// of the store fails the bootstrap.
	missing := func(href string) (bool, error) {
		_, err := s.store.Get(ctx, href)
		switch {
		case errors.Is(err, ErrNoNode):
			return true, nil
		case err != nil:
			return false, fmt.Errorf("bootstrap: %s: %w", href, err)
		}
		return false, nil
	}
	if m, err := missing("/dcap"); err != nil {
		return err
	} else if m {
		dc := &ieee20305.DeviceCapability{}
		if err := s.store.Put(ctx, &Node{Href: "/dcap", Resource: "DeviceCapability", Value: dc, Modified: s.clock()}); err != nil {
			return err
		}
	}
	if m, err := missing("/tm"); err != nil {
		return err
	} else if m {
		if err := s.Admin().Root(ctx, "Time", "/tm", &ieee20305.Time{}); err != nil {
			return err
		}
	}
	if m, err := missing(EndDeviceListHref); err != nil {
		return err
	} else if m && s.cfg.InBandRegistration {
		if err := s.Admin().Root(ctx, "EndDeviceList", EndDeviceListHref, s.newList("EndDeviceList")); err != nil {
			return err
		}
	}
	if err := s.loadDevices(ctx); err != nil {
		return err
	}
	if err := s.events.load(ctx); err != nil {
		return err
	}
	return s.notifier.loadSubscriptions(ctx)
}

// Close stops what the server runs in the background: the delivery of
// notifications and the writing of the status of events.
//
// It first drains them, for closeDrainWait (1 s) at most: the handler
// answers 503 from then on, the scheduling of events stops, and the status
// writes still to be made, EventMetrics and the notifications to be sent
// get that long to finish. Close then ends their contexts, and counts what
// it discards: the status writes (Stats.DiscardedStatusWrites), the
// transitions EventMetrics was not told of (DroppedEventTransitions) and
// the notifications it cut short (DiscardedNotifications). It waits until
// none of the server's goroutines runs code of the library, which does not
// block once the server is closed. It does not wait for code of the
// application beyond the drain: a goroutine of the server that is in it
// when Close returns is abandoned, and counted by AbandonedCallbacks until
// it ends. Close returns nil. Before v0.17.0 Close drained nothing, and
// counted none of what it discarded.
//
// What may still run after Close returns is that application code only,
// and the server's code on the same goroutine until it ends:
//   - an attempt to deliver a notification: a hook that reads the
//     resource, the Store, the Profile's codec, the Authorizer,
//     NotificationRetry, NotificationURIAllowed(Context), the
//     NotificationClient and its Transport, NotificationMetrics and the
//     Logger;
//   - a write of the status of an event: the Store, and the notifications
//     it schedules;
//   - EventMetrics.OnEventTransition, which is told of no transition after
//     Close.
//
// None of it changes anything once it returns: changes of the store fail
// with ErrClosed, a delivery whose context ended is not retried, and no
// further notification or status write starts. A test, or a host that
// must know when no code of the server runs any more, polls
// AbandonedCallbacks after Close.
//
// A request in progress goes on: one whose Authorizer allows it after
// Close is refused (ErrDecisionEnded), and its changes of the store fail
// with ErrClosed; Close does not wait for requests (http.Server.Shutdown
// does).
//
// Close may be called more than once, from several goroutines at once
// (the later calls wait for the drain of the first), and from code of the
// application, which it waits for no longer than the drain. Since v0.12.0
// Close does not wait for code of the application beyond that; before, it
// waited for every goroutine of the server.
func (s *Server) Close() error {
	s.drainOnce.Do(s.drain)
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.closeBackground()
	return nil
}

// closeDrainWait bounds the drain of Close.
var closeDrainWait = time.Second

// drain is the first part of Close: the handler answers 503 from now on,
// and the status writes, EventMetrics and the notifications get
// closeDrainWait to finish what they have to do.
func (s *Server) drain() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), closeDrainWait)
	defer cancel()
	s.events.finish(ctx)
	s.notifier.finish(ctx)
}

// closeBackground stops the notifier and the events, and waits until no
// goroutine of the server runs library code.
func (s *Server) closeBackground() {
	s.events.close()
	s.notifier.close()
	s.goroutines.WaitLibrary()
}

// AbandonedCallbacks returns, once Close has been called, the goroutines
// of the server still running that Close did not wait for: those that were
// in code of the application when it returned (see Close). Each ends soon
// after that code returns. Zero before Close, and once every such goroutine
// has ended. Since v0.12.0.
func (s *Server) AbandonedCallbacks() int {
	if !s.isClosed() {
		return 0
	}
	return s.goroutines.Live()
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// isClosing reports whether Close was called: the handler answers 503.
func (s *Server) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing || s.closed
}

// Store returns the store of the server. Changes made through it notify
// the subscriptions of the resources.
func (s *Server) Store() Store { return s.store }
