// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/security"
)

// Authorizer decides whether the server handles a request of a client: set
// it as Config.Authorizer. It returns nil to allow the request, and an
// error to refuse it. The error selects the answer: an *HTTPError its
// Status (403 for a Status outside 400 to 599), ieee20305.ErrNotFound 404
// (to hide that the resource exists), ErrUnauthorized 401, ErrBadRequest
// and ErrInvalid 400, ErrConflict 409, ErrUnavailable 503, ErrServer 500,
// and any other error 403. Its text is not sent to the client.
//
// It is supplemental: the server asks it after the checks of the request
// itself, which it answers without asking (a client certificate, a
// resource that exists and that the client may read, a method the server
// supports, the query, and a PUT or POST document that decodes and
// validates), and before it handles the request. A request it allows is
// still subject to the server's own access control of changes (a device
// changes only its own resources) and to Config.Hooks, so it can only
// refuse what the server would do; it cannot widen it.
//
// It is asked once for each request, on the goroutine net/http serves the
// request on, with the request's context: no deadline but what the
// http.Server sets, and cancelled when the client goes away or ServeHTTP
// returns. While it runs, the request holds that goroutine and its
// connection, nothing else of the server. It is also asked before each
// notification of a subscription, as the GET of the subscribed resource
// by the subscription's owner (AuthorizationRequest.Subscription), on the
// goroutine that delivers the notifications of that subscription, with a
// context that ends when the subscription is deleted or the server
// closed: a refusal cancels the subscription, as the server does when its
// owner may no longer read the resource.
//
// A decision is for one request (or one notification); the server keeps
// no grant. To end what a device may do, refuse its requests here (and
// Admin.RemoveDevice it); to end a subscription, Admin.Delete it.
//
// A decision that panics or calls runtime.Goexit refuses: a panic is
// answered 500, a Goexit ends the goroutine, and net/http closes the
// connection without an answer. A decision that returns nil after the
// server was closed, or after the context it was given ended, refuses
// with ErrDecisionEnded (503): the server cannot take the decision back
// earlier, since it cannot stop the function. One that calls Close
// itself and allows has refused the same way.
type Authorizer func(ctx context.Context, req *AuthorizationRequest) error

// AuthorizationRequest is what an Authorizer decides: a description of the
// request. Changing it changes nothing the server does.
type AuthorizationRequest struct {
	// ID identifies the request among those the server took since New,
	// from 1: the ID of its RequestReport. 0 for a notification.
	ID uint64
	// Principal is the client, from its certificate (see Principal).
	Principal Principal
	// RemoteAddr is the network address of the client, as net/http has
	// it: an address, not an identity. "" for a notification.
	RemoteAddr string
	// Method is the HTTP method of the request: GET, HEAD, PUT, POST or
	// DELETE. GET for a notification.
	Method string
	// Href is the path of the resource; Resource its WADL resource ID,
	// such as "EndDevice"; Owner the LFDI (hexadecimal) of the device that
	// owns it, or "" for a resource of every client.
	Href     string
	Resource string
	Owner    string
	// Query holds the paging and selection parameters.
	Query Query
	// Doc is a copy of the decoded, validated document of a PUT or POST,
	// and nil for the other methods.
	Doc any
	// Subscription is the href of the subscription whose notification
	// reads the resource, or "" for a request of a client.
	Subscription string
}

// ErrDecisionEnded is the refusal of a request whose Authorizer allowed
// it after the server was closed or after the request's context ended. It
// matches ieee20305.ErrUnavailable: the server answers 503.
var ErrDecisionEnded = fmt.Errorf("%w: server: the decision returned after the request or the server ended", ieee20305.ErrUnavailable)

// errGoexit is the error of a decision that ended its goroutine.
var errGoexit = errors.New("server: the Authorizer did not return (runtime.Goexit)")

// DecisionOutcome is how an Authorizer decided.
type DecisionOutcome int

const (
	// DecisionAllowed: the Authorizer returned nil in time.
	DecisionAllowed DecisionOutcome = iota
	// DecisionRefused: it returned an error.
	DecisionRefused
	// DecisionFailed: it panicked or called runtime.Goexit.
	DecisionFailed
	// DecisionEnded: it returned nil after the server was closed or the
	// context of the decision ended; refused with ErrDecisionEnded.
	DecisionEnded
)

func (o DecisionOutcome) String() string {
	switch o {
	case DecisionAllowed:
		return "allowed"
	case DecisionRefused:
		return "refused"
	case DecisionFailed:
		return "failed"
	case DecisionEnded:
		return "ended"
	}
	return "DecisionOutcome(?)"
}

// AuthorizationDecision is a decision of the Authorizer, as
// Config.OnAuthorization receives it: decided, before the server handles
// the request. An allowed request may still be refused by the server's
// own access control, or fail.
type AuthorizationDecision struct {
	// ID is the ID of the request (that of its RequestReport), or 0 for a
	// notification, which Subscription names.
	ID           uint64
	Subscription string
	// LFDI and Role are those of the client (Principal), RemoteAddr its
	// network address.
	LFDI       security.LFDI
	Role       Role
	RemoteAddr string
	// Method, Href and Resource are those of the request.
	Method   string
	Href     string
	Resource string
	// Outcome is the decision, and Status the HTTP status the server
	// answers a refusal with (0 when allowed, and for a notification).
	Outcome DecisionOutcome
	Status  int
	// Err is the error of a refusal: the Authorizer's, ErrDecisionEnded,
	// or the failure of one that did not return normally. Its text is for
	// the log of the application, never sent to the client.
	Err error
}

// decide asks the Authorizer about ar, and reports the decision to
// OnAuthorization. It returns nil when the request may go on, and else the
// *HTTPError to answer. ctx is the context of the decision.
func (s *Server) decide(ctx context.Context, ar *AuthorizationRequest) (err error) {
	d := AuthorizationDecision{ID: ar.ID, Subscription: ar.Subscription, LFDI: ar.Principal.LFDI,
		Role: ar.Principal.Role, RemoteAddr: ar.RemoteAddr, Method: ar.Method, Href: ar.Href, Resource: ar.Resource}
	returned := false
	defer func() {
		if !returned {
			// The Authorizer ended its goroutine: what remains is to
			// report that it refused.
			d.Outcome, d.Status, d.Err = DecisionFailed, 0, errGoexit
			s.reportDecision(d)
		}
	}()
	var aerr error
	failed := callback.Do(s.log, "Config.Authorizer", func() { aerr = s.cfg.Authorizer(ctx, ar) })
	var he *HTTPError
	switch {
	case failed != nil:
		d.Outcome = DecisionFailed
		he = &HTTPError{Status: http.StatusInternalServerError, Err: failed}
	case aerr != nil:
		d.Outcome = DecisionRefused
		he = refusalOf(aerr)
	case s.isClosed() || ctx.Err() != nil:
		d.Outcome = DecisionEnded
		he = &HTTPError{Status: http.StatusServiceUnavailable, Err: ErrDecisionEnded}
	default:
		d.Outcome = DecisionAllowed
	}
	switch d.Outcome {
	case DecisionFailed:
		d.Err = failed
	case DecisionRefused:
		d.Err = aerr
	case DecisionEnded:
		d.Err = ErrDecisionEnded
	case DecisionAllowed:
	}
	if he != nil && ar.Subscription == "" {
		d.Status = he.Status
	}
	returned = true
	s.reportDecision(d)
	if he != nil {
		return he
	}
	return nil
}

// reportDecision calls OnAuthorization: one that does not return normally
// is stopped here and logged, and changes nothing.
func (s *Server) reportDecision(d AuthorizationDecision) {
	if s.cfg.OnAuthorization == nil {
		return
	}
	defer callback.Rescue(s.log, "Config.OnAuthorization")
	s.cfg.OnAuthorization(d)
}

// refusalOf returns the answer to the refusal err of an Authorizer: the
// status its type or sentinel selects, 403 by default.
func refusalOf(err error) *HTTPError {
	if he, ok := errors.AsType[*HTTPError](err); ok {
		if he.Status >= 400 && he.Status < 600 {
			return he
		}
		return &HTTPError{Status: http.StatusForbidden, Err: err}
	}
	for _, m := range []struct {
		target error
		status int
	}{
		{ieee20305.ErrNotFound, http.StatusNotFound},
		{ieee20305.ErrUnauthorized, http.StatusUnauthorized},
		{ieee20305.ErrBadRequest, http.StatusBadRequest},
		{ieee20305.ErrInvalid, http.StatusBadRequest},
		{ieee20305.ErrConflict, http.StatusConflict},
		{ieee20305.ErrUnavailable, http.StatusServiceUnavailable},
		{ieee20305.ErrServer, http.StatusInternalServerError},
	} {
		if errors.Is(err, m.target) {
			return &HTTPError{Status: m.status, Err: err}
		}
	}
	return &HTTPError{Status: http.StatusForbidden, Err: err}
}

// authorizeRequest asks the Authorizer about the request req, when there
// is one.
func (s *Server) authorizeRequest(ctx context.Context, w http.ResponseWriter, req *Request) error {
	if s.cfg.Authorizer == nil {
		return nil
	}
	ar := &AuthorizationRequest{Principal: req.Principal, RemoteAddr: req.RemoteAddr, Method: req.Request.Method,
		Href: req.Node.Href, Resource: req.Node.Resource, Owner: req.Node.Owner, Query: req.Query}
	if sw, ok := w.(*statusWriter); ok {
		ar.ID = sw.id
	}
	if req.Doc != nil {
		ar.Doc = s.profile.Clone(req.Doc)
	}
	if err := s.decide(ctx, ar); err != nil {
		if sw, ok := w.(*statusWriter); ok {
			o := OutcomeRefused
			if errors.Is(err, ErrDecisionEnded) {
				o = OutcomeDecisionEnded
			}
			sw.classify(o, err)
		}
		return err
	}
	return nil
}

// authorizeNotification asks the Authorizer whether the owner p of the
// subscription t reads node for its notification.
func (s *Server) authorizeNotification(ctx context.Context, p Principal, t *subscription, node *Node, q Query) error {
	if s.cfg.Authorizer == nil {
		return nil
	}
	return s.decide(ctx, &AuthorizationRequest{Principal: p, Method: http.MethodGet, Href: node.Href,
		Resource: node.Resource, Owner: node.Owner, Query: q, Subscription: t.href})
}

// MetricsExtensions are the optional interfaces of Metrics the server
// found on Config.Metrics, by type assertion, at New.
type MetricsExtensions struct {
	Notification bool // NotificationMetrics
	Event        bool // EventMetrics
}

// MetricsExtensions returns which optional interfaces of Metrics the
// Config.Metrics of s implements, and so which of their methods the server
// calls. A wrapper of a Metrics must implement (and forward) them itself:
// a struct that embeds the Metrics interface implements none.
func (s *Server) MetricsExtensions() MetricsExtensions {
	_, n := s.cfg.Metrics.(NotificationMetrics)
	_, e := s.cfg.Metrics.(EventMetrics)
	return MetricsExtensions{Notification: n, Event: e}
}
