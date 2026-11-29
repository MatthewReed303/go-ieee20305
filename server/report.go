// SPDX-License-Identifier: MIT

package server

import (
	"errors"
	"net/http"
	"time"

	"github.com/otfabric/go-ieee20305/internal/callback"
	"github.com/otfabric/go-ieee20305/security"
)

// RequestOutcome is how the server ended a request, from a closed set: a
// label of few values.
type RequestOutcome int

const (
	// OutcomeAnswered: the server answered as the request asked (a status
	// below 400).
	OutcomeAnswered RequestOutcome = iota
	// OutcomeNoCertificate: the request carried no client certificate, or
	// Config.PeerCertificates failed (403).
	OutcomeNoCertificate
	// OutcomeNotFound: no such resource, or one the client may not read
	// (404).
	OutcomeNotFound
	// OutcomeMethodNotAllowed: a method the resource does not support
	// (405).
	OutcomeMethodNotAllowed
	// OutcomeInvalid: a query, media type or document the server refuses
	// (400, 406, 415).
	OutcomeInvalid
	// OutcomeTooLarge: a body over Config.MaxRequestBytes (413).
	OutcomeTooLarge
	// OutcomeForbidden: refused by the server's access control, or a hook
	// (403).
	OutcomeForbidden
	// OutcomeResourceLimit: the device owns Config.MaxDeviceResources
	// resources already (403).
	OutcomeResourceLimit
	// OutcomeNotificationURI: a subscription whose notificationURI
	// Config.NotificationURIAllowed refuses (403).
	OutcomeNotificationURI
	// OutcomeRefused: refused by Config.Authorizer, with the status its
	// error selects (500 when it panicked).
	OutcomeRefused
	// OutcomeDecisionEnded: Config.Authorizer allowed after the server was
	// closed or the request ended (503, ErrDecisionEnded).
	OutcomeDecisionEnded
	// OutcomeClosed: the server is closed (503).
	OutcomeClosed
	// OutcomeClientError: another status from 400 to 499, such as a 409 of
	// a hook.
	OutcomeClientError
	// OutcomeFailed: the server failed (5xx).
	OutcomeFailed
	// OutcomeNotAnswered: the handling of the request did not return
	// normally (a hook, the Store or the Authorizer panicked or called
	// runtime.Goexit) before the server wrote an answer; net/http then
	// closes the connection or resets the stream. Status is 0.
	OutcomeNotAnswered
)

var outcomeNames = [...]string{
	OutcomeAnswered:         "answered",
	OutcomeNoCertificate:    "no certificate",
	OutcomeNotFound:         "not found",
	OutcomeMethodNotAllowed: "method not allowed",
	OutcomeInvalid:          "invalid",
	OutcomeTooLarge:         "too large",
	OutcomeForbidden:        "forbidden",
	OutcomeResourceLimit:    "resource limit",
	OutcomeNotificationURI:  "notification URI",
	OutcomeRefused:          "refused",
	OutcomeDecisionEnded:    "decision ended",
	OutcomeClosed:           "closed",
	OutcomeClientError:      "client error",
	OutcomeFailed:           "failed",
	OutcomeNotAnswered:      "not answered",
}

func (o RequestOutcome) String() string {
	if o >= 0 && int(o) < len(outcomeNames) {
		return outcomeNames[o]
	}
	return "RequestOutcome(?)"
}

// RequestReport is a request the server finished, as Config.OnRequestDone
// receives it: the server handed its answer to the http.ResponseWriter
// (Status), or wrote none (OutcomeNotAnswered). That the client received
// the answer is not known, and a status below 400 says that the server
// changed its resources, not that a device acted on them.
type RequestReport struct {
	// ID identifies the request among those the server took since New,
	// from 1: that of its AuthorizationDecision. It is no metric label.
	ID uint64
	// RemoteAddr is the network address of the client, as net/http has
	// it: an address, not an identity.
	RemoteAddr string
	// LFDI and Role are those of the client's certificate (Principal), when
	// Identified: false when the request had no client certificate the
	// server took. The LFDI is as verified as the TLS configuration that
	// accepted the certificate (security.ServerTLSConfig verifies it).
	LFDI       security.LFDI
	Identified bool
	Role       Role
	// Method and Path are those of the request; Resource is the WADL
	// resource ID of its target ("" for a path the server does not have).
	Method   string
	Path     string
	Resource string
	// Status is the HTTP status of the answer, or 0 for none.
	Status int
	// Outcome classifies the answer.
	Outcome RequestOutcome
	// Err is the error behind a status of 400 or more: for the log of the
	// application, never sent to the client.
	Err error
	// Duration is the time from the arrival of the request at ServeHTTP to
	// the answer.
	Duration time.Duration
}

// Errors that classify the refusals of a request (RequestOutcome).
var (
	errResourceLimit   = errors.New("Config.MaxDeviceResources reached")
	errNotificationURI = errors.New("refused by Config.NotificationURIAllowed")
)

// classify records how the request of w ended, unless it is recorded
// already.
func (w *statusWriter) classify(o RequestOutcome, err error) {
	if w.classified {
		return
	}
	w.classified, w.outcome, w.err = true, o, err
}

// outcomeOf classifies the answer he to the error err.
func outcomeOf(he *HTTPError, err error) RequestOutcome {
	switch {
	case errors.Is(err, errResourceLimit):
		return OutcomeResourceLimit
	case errors.Is(err, errNotificationURI):
		return OutcomeNotificationURI
	case errors.Is(err, errClosed):
		return OutcomeClosed
	}
	switch s := he.Status; {
	case s < 400:
		return OutcomeAnswered
	case s == http.StatusBadRequest, s == http.StatusNotAcceptable, s == http.StatusUnsupportedMediaType:
		return OutcomeInvalid
	case s == http.StatusNotFound:
		return OutcomeNotFound
	case s == http.StatusMethodNotAllowed:
		return OutcomeMethodNotAllowed
	case s == http.StatusRequestEntityTooLarge:
		return OutcomeTooLarge
	case s == http.StatusForbidden:
		return OutcomeForbidden
	case s < 500:
		return OutcomeClientError
	}
	return OutcomeFailed
}

// report calls OnRequestDone with the request r as w recorded it.
func (s *Server) report(w *statusWriter, r *http.Request, p Principal, identified bool, d time.Duration) {
	rep := RequestReport{ID: w.id, RemoteAddr: r.RemoteAddr, Identified: identified, Method: r.Method,
		Path: r.URL.Path, Resource: w.resource, Status: w.status, Outcome: w.outcome, Err: w.err, Duration: d}
	if identified {
		rep.LFDI, rep.Role = p.LFDI, p.Role
	}
	defer callback.Rescue(s.log, "Config.OnRequestDone")
	s.cfg.OnRequestDone(rep)
}
