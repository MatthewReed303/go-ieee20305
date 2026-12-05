// SPDX-License-Identifier: MIT

package client

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"sync"
	"sync/atomic"

	ieee20305 "github.com/otfabric/go-ieee20305"
)

// Subscribe posts a subscription of the resource at resource to the
// SubscriptionList at list: the server posts a Notification to
// notificationURI, an https URL of a NotificationHandler, when the
// resource changes, with at most limit items of a list. It returns the href
// of the subscription, for Unsubscribe.
func (c *Client) Subscribe(ctx context.Context, list, resource, notificationURI string, limit uint32) (string, error) {
	sub := &ieee20305.Subscription{NotificationURI: notificationURI, Limit: ieee20305.UInt32(limit), Level: "+S1"}
	sub.SubscribedResource = resource
	href, err := c.Post(ctx, list, sub)
	if err == nil && href == "" {
		err = fmt.Errorf("%w: the server sent no Location for the subscription", ieee20305.ErrProtocol)
	}
	return href, err
}

// Unsubscribe deletes the subscription at href.
func (c *Client) Unsubscribe(ctx context.Context, href string) error {
	return c.Delete(ctx, href)
}

// NotificationConfig configures a NotificationHandler.
type NotificationConfig struct {
	// Codec decodes the notifications; package ieee20305 when nil.
	Codec Codec
	// Authorize, when set, decides whether to take a request: by its peer
	// certificates, say. An error answers 403. It is supplemental: the TLS
	// configuration of the listener (security.ServerTLSConfig) has
	// verified the sender's chain against its CAs, and Authorize can only
	// refuse what that accepts; check that the certificate is the
	// server's, since the CAs may have issued others. It is asked for
	// every POST (another method is answered 405 without asking), before
	// the body is read, on the goroutine net/http serves it on, with the
	// request (r.Context() ends when the sender goes away). A decision
	// that returns nil after that context ended refuses (503), and one
	// that panics or calls runtime.Goexit refuses too: net/http closes the
	// connection. It decides one request; the handler keeps no grant.
	Authorize func(r *http.Request) error
	// MaxBytes limits the size of a notification; 1 MiB when zero.
	MaxBytes int64
	// MaxSubscriptions bounds the subscriptions whose last notification the
	// handler remembers, to pass on only new content: 1000 when zero. The
	// least recently notified is forgotten first.
	MaxSubscriptions int
	// OnNotification, when set, receives each request the handler
	// answered (see NotificationReport), on the goroutine net/http serves
	// it on, after the status was handed to the http.ResponseWriter. It
	// must return at once. One that panics is stopped there, and changes
	// nothing.
	OnNotification func(NotificationReport)
}

// NotificationOutcome is how a NotificationHandler answered a request,
// from a closed set.
type NotificationOutcome int

const (
	// NotificationTaken: passed to the handle function, which returned nil
	// (201).
	NotificationTaken NotificationOutcome = iota
	// NotificationDuplicate: the content of the last notification of its
	// subscription again: answered 201, not passed on.
	NotificationDuplicate
	// NotificationRefused: Authorize refused it (403).
	NotificationRefused
	// NotificationEnded: Authorize allowed it after the request ended
	// (503): not passed on. Before v0.15.0 also a request that ended while
	// it waited for another notification of its subscription to be handled.
	NotificationEnded
	// NotificationMethodNotAllowed: not a POST (405).
	NotificationMethodNotAllowed
	// NotificationUnsupportedType: a Content-Type that is not XML (415).
	NotificationUnsupportedType
	// NotificationTooLarge: over MaxBytes (413).
	NotificationTooLarge
	// NotificationInvalid: no Notification, or one that violates the
	// schema, or a body that could not be read (400).
	NotificationInvalid
	// NotificationNotTaken: the handle function returned an error (500), so
	// that the server sends it again.
	NotificationNotTaken
	// NotificationNotAnswered: Authorize or the handle function did not
	// return normally (a panic or runtime.Goexit), and the handler wrote
	// no answer; net/http closes the connection. Status is 0.
	NotificationNotAnswered
	// NotificationBusy: another notification of its subscription was being
	// handled, so it was answered 503 with Retry-After at once, not passed
	// on; the server sends it again. Since v0.15.0.
	NotificationBusy
)

var notificationOutcomes = [...]string{
	NotificationTaken:            "taken",
	NotificationDuplicate:        "duplicate",
	NotificationRefused:          "refused",
	NotificationEnded:            "ended",
	NotificationMethodNotAllowed: "method not allowed",
	NotificationUnsupportedType:  "unsupported type",
	NotificationTooLarge:         "too large",
	NotificationInvalid:          "invalid",
	NotificationNotTaken:         "not taken",
	NotificationNotAnswered:      "not answered",
	NotificationBusy:             "busy",
}

func (o NotificationOutcome) String() string {
	if o >= 0 && int(o) < len(notificationOutcomes) {
		return notificationOutcomes[o]
	}
	return "NotificationOutcome(?)"
}

// NotificationReport is a request a NotificationHandler answered: its
// status was handed to the http.ResponseWriter (that the sender received
// it is not known). NotificationTaken says that the handle function
// returned nil, not that the device acted on the notification.
type NotificationReport struct {
	// RemoteAddr is the network address of the sender, as net/http has it:
	// an address, not an identity (the TLS layer verified the sender's
	// certificate, which Authorize can check).
	RemoteAddr string
	// Subscription is the subscriptionURI of the notification, as the
	// sender claims it: "" when the handler answered before decoding it.
	Subscription string
	// Status is the HTTP status of the answer, or 0 for none.
	Status  int
	Outcome NotificationOutcome
	// Err is the error behind a refusal or failure, for the log of the
	// application: that of Authorize, of the handle function, of the
	// decoding or validation.
	Err error
}

// NotificationHandler is the http.Handler of the notifications a server
// posts to a device: serve it over TLS that verifies the server's
// certificate (security.ServerTLSConfig with the CAs of the server).
//
// The server may send a notification more than once; the handler passes on
// a notification only when its content differs from the previous one of the
// same subscription. The notifications of a subscription are handled one at
// a time: a notification that comes while handle runs for another of the
// same subscription is answered 503 with Retry-After at once
// (NotificationBusy, counted by BusyAnswers), so that no request waits for
// handle, and the server sends it again. The handler holds none of its
// locks while handle runs, so handle may post a notification to the
// handler itself: that one is answered 503. Before v0.15.0 such a
// notification waited for its turn for as long as its request lasted. It
// is safe for concurrent use.
type NotificationHandler struct {
	handle func(ctx context.Context, n *ieee20305.Notification) error
	cfg    NotificationConfig

	mu   sync.Mutex
	subs map[string]*notified // by subscription
	tick uint64
	busy atomic.Uint64
}

// BusyAnswers returns the notifications answered 503 because another of
// their subscription was being handled (NotificationBusy). Since v0.15.0.
func (h *NotificationHandler) BusyAnswers() uint64 { return h.busy.Load() }

// errBusy is the Err of a NotificationBusy report.
var errBusy = fmt.Errorf("%w: client: another notification of the subscription is being handled", ieee20305.ErrUnavailable)

// notified is what the handler remembers of a subscription.
type notified struct {
	// turn has a token while a notification of the subscription is
	// handled; sum and seen are its holder's.
	turn  chan struct{}
	sum   [sha256.Size]byte
	seen  bool
	used  uint64 // the tick of the last use, for eviction
	users int
}

// NewNotificationHandler returns a NotificationHandler that passes the
// notifications to handle: an error of handle answers 500, so that the
// server sends again.
func NewNotificationHandler(handle func(ctx context.Context, n *ieee20305.Notification) error, cfg NotificationConfig) (*NotificationHandler, error) {
	if handle == nil {
		return nil, fmt.Errorf("%w: a NotificationHandler needs a handle function", ieee20305.ErrConfiguration)
	}
	if cfg.Codec == nil {
		cfg.Codec = ieee20305.StandardCodec
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = defaultMaxResponseBytes
	}
	if cfg.MaxSubscriptions <= 0 {
		cfg.MaxSubscriptions = 1000
	}
	return &NotificationHandler{handle: handle, cfg: cfg, subs: map[string]*notified{}}, nil
}

// ServeHTTP takes a notification.
func (h *NotificationHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rep := NotificationReport{RemoteAddr: r.RemoteAddr, Outcome: NotificationNotAnswered}
	defer func() {
		if h.cfg.OnNotification != nil {
			h.report(rep)
		}
	}()
	answer := func(status int, o NotificationOutcome, err error, text string) {
		rep.Status, rep.Outcome, rep.Err = status, o, err
		if text != "" {
			http.Error(w, text, status)
			return
		}
		w.WriteHeader(status)
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		answer(http.StatusMethodNotAllowed, NotificationMethodNotAllowed, nil, "")
		return
	}
	if h.cfg.Authorize != nil {
		if err := h.cfg.Authorize(r); err != nil {
			answer(http.StatusForbidden, NotificationRefused, err, "forbidden")
			return
		}
		if err := r.Context().Err(); err != nil {
			answer(http.StatusServiceUnavailable, NotificationEnded, err, "")
			return
		}
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		if mt, _, err := mime.ParseMediaType(ct); err != nil || (mt != MediaType && mt != "application/xml" && mt != "text/xml") {
			if err == nil {
				err = fmt.Errorf("%w: media type %q", ieee20305.ErrInvalid, mt)
			}
			answer(http.StatusUnsupportedMediaType, NotificationUnsupportedType, err, "")
			return
		}
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.MaxBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			answer(http.StatusRequestEntityTooLarge, NotificationTooLarge, err, "")
			return
		}
		answer(http.StatusBadRequest, NotificationInvalid, err, "")
		return
	}
	v, err := h.cfg.Codec.Decode(data)
	n, ok := v.(*ieee20305.Notification)
	if err != nil || !ok {
		if err == nil {
			err = fmt.Errorf("%w: %T is not a Notification", ieee20305.ErrInvalid, v)
		}
		answer(http.StatusBadRequest, NotificationInvalid, err, "not a Notification")
		return
	}
	rep.Subscription = n.SubscriptionURI
	if err := n.Validate(); err != nil {
		answer(http.StatusBadRequest, NotificationInvalid, err, "the Notification violates the schema")
		return
	}
	sum := sha256.Sum256(contentOf(n, data))
	sub := h.acquire(n.SubscriptionURI)
	defer h.release(sub)
	select {
	case sub.turn <- struct{}{}:
	default:
		h.busy.Add(1)
		w.Header().Set("Retry-After", "1")
		answer(http.StatusServiceUnavailable, NotificationBusy, errBusy, "")
		return
	}
	defer func() { <-sub.turn }()
	outcome := NotificationDuplicate
	if !sub.seen || sub.sum != sum {
		if err := h.handle(r.Context(), n); err != nil {
			// The handler's error is the device's own business.
			answer(http.StatusInternalServerError, NotificationNotTaken, err, "the notification was not taken")
			return
		}
		sub.sum, sub.seen = sum, true
		outcome = NotificationTaken
	}
	answer(http.StatusCreated, outcome, nil, "")
}

// report calls OnNotification with rep: one that panics is stopped here.
func (h *NotificationHandler) report(rep NotificationReport) {
	defer func() { _ = recover() }()
	h.cfg.OnNotification(rep)
}

// acquire returns what the handler remembers of the subscription, and
// forgets the least recently notified one beyond MaxSubscriptions.
func (h *NotificationHandler) acquire(uri string) *notified {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tick++
	sub := h.subs[uri]
	if sub == nil {
		sub = &notified{turn: make(chan struct{}, 1)}
		h.subs[uri] = sub
		if len(h.subs) > h.cfg.MaxSubscriptions {
			var oldest string
			var at uint64
			for k, s := range h.subs {
				if s.users == 0 && s != sub && (oldest == "" || s.used < at) {
					oldest, at = k, s.used
				}
			}
			if oldest != "" {
				delete(h.subs, oldest)
			}
		}
	}
	sub.used = h.tick
	sub.users++
	return sub
}

func (h *NotificationHandler) release(sub *notified) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sub.users--
}

// contentOf returns what identifies the content of a notification: its
// document without createdDateTime, which differs between sends of the same
// content.
func contentOf(n *ieee20305.Notification, data []byte) []byte {
	c := *n
	c.CreatedDateTime = nil
	out, err := ieee20305.Marshal(&c)
	if err != nil {
		return data
	}
	return out
}
