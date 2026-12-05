// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/callback"
)

// MediaType is the media type of IEEE 2030.5 XML documents.
const MediaType = ieee20305.MediaType

// Query is the paging and selection of a request, from the parameters its
// method takes in the WADL.
type Query struct {
	// Start (s) is the index of the first item of a list page; Limit (l) is
	// the number of items. HasLimit reports whether l was given.
	Start, Limit uint32
	HasLimit     bool
	// After (a) selects the events of a list that start after a time,
	// HasAfter whether it was given.
	After    int64
	HasAfter bool
	// SFDI (sFDI) selects an EndDevice by its SFDI, HasSFDI whether it was
	// given.
	SFDI    uint64
	HasSFDI bool
}

func parseQuery(r *http.Request, allowed []string) (Query, error) {
	var q Query
	values := r.URL.Query()
	for _, name := range allowed {
		raw, ok := values[name]
		if !ok || len(raw) == 0 {
			continue
		}
		if len(raw) > 1 {
			return q, httpError(http.StatusBadRequest, "query parameter %s given %d times", name, len(raw))
		}
		v := raw[0]
		var err error
		switch name {
		case "s":
			var n uint64
			n, err = strconv.ParseUint(v, 10, 32)
			q.Start = uint32(n)
		case "l":
			var n uint64
			n, err = strconv.ParseUint(v, 10, 32)
			q.Limit, q.HasLimit = uint32(n), true
		case "a":
			q.After, err = strconv.ParseInt(v, 10, 64)
			q.HasAfter = true
		case "sFDI":
			q.SFDI, err = strconv.ParseUint(v, 10, 64)
			q.HasSFDI = true
		}
		if err != nil {
			return q, httpError(http.StatusBadRequest, "query parameter %s=%q: %v", name, v, err)
		}
	}
	return q, nil
}

// ServeHTTP answers an IEEE 2030.5 request.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	start := time.Now()
	s.onRequest(r.Method)
	rec := &statusWriter{ResponseWriter: w, status: http.StatusOK, id: s.requests.Add(1)}
	p := Principal{Edition: s.cfg.DefaultEdition}
	identified, returned := false, false
	defer func() {
		d := time.Since(start)
		if !returned && !rec.wrote {
			// The handling did not return normally before an answer was
			// written: net/http sends none.
			rec.status = 0
			rec.classified = false
			rec.classify(OutcomeNotAnswered, nil)
		}
		s.onResponse(r.Method, rec.resource, rec.status, d)
		if s.cfg.OnRequestDone != nil {
			s.report(rec, r, p, identified, d)
		}
		s.log.Debugf("%s %s from %s: %d in %v", r.Method, r.URL.Path, p.LFDI, rec.status, d)
	}()
	if s.isClosing() {
		rec.classify(OutcomeClosed, errClosed)
		http.Error(rec, "server closed", http.StatusServiceUnavailable)
		returned = true
		return
	}
	var err error
	if p, err = s.principal(r); err != nil {
		p = Principal{Edition: s.cfg.DefaultEdition}
		rec.classify(OutcomeNoCertificate, err)
		s.fail(rec, p, err)
		returned = true
		return
	}
	identified = true
	if err := s.serve(ctx, rec, r, p); err != nil {
		s.fail(rec, p, err)
	}
	returned = true
}

// onRequest and onResponse call the Metrics of the application: a method
// that does not return normally is stopped here and logged, and the
// request is answered as if it had returned.
func (s *Server) onRequest(method string) {
	defer callback.Rescue(s.log, "Metrics.OnRequest")
	s.metrics.OnRequest(method)
}

func (s *Server) onResponse(method, resource string, status int, d time.Duration) {
	defer callback.Rescue(s.log, "Metrics.OnResponse")
	s.metrics.OnResponse(method, resource, status, d)
}

// statusWriter records the status of a response, the WADL resource of its
// target, and how the request ended (for RequestReport).
type statusWriter struct {
	http.ResponseWriter
	status   int
	wrote    bool
	resource string
	id       uint64

	classified bool
	outcome    RequestOutcome
	err        error
}

func (w *statusWriter) WriteHeader(status int) {
	w.status, w.wrote = status, true
	w.ResponseWriter.WriteHeader(status)
}

func (s *Server) serve(ctx context.Context, w http.ResponseWriter, r *http.Request, p Principal) error {
	node, err := s.store.Get(ctx, r.URL.Path)
	if errors.Is(err, ErrNoNode) {
		return httpError(http.StatusNotFound, "%s", r.URL.Path)
	}
	if err != nil {
		return err
	}
	if isRecord(node.Resource) {
		// The server's own record of a device: no resource of clients.
		return httpError(http.StatusNotFound, "%s", r.URL.Path)
	}
	if sw, ok := w.(*statusWriter); ok {
		sw.resource = node.Resource
	}
	spec, ok := s.resources[node.Resource]
	if !ok {
		return httpError(http.StatusInternalServerError, "resource %s of %s is unknown", node.Resource, node.Href)
	}
	if !ieee20305.InEdition(node.Resource, p.Edition) && !s.profileResource(node.Resource) {
		return httpError(http.StatusNotFound, "%s is no resource of IEEE 2030.5-%v", r.URL.Path, p.Edition)
	}
	if !s.canRead(p, node) {
		return httpError(http.StatusNotFound, "%s", r.URL.Path)
	}
	method := r.Method
	if method == http.MethodHead {
		method = http.MethodGet
	}
	ms, ok := s.method(spec, method)
	if !ok {
		w.Header()["Allow"] = []string{strings.Join(s.allowed(spec), ", ")}
		return httpError(http.StatusMethodNotAllowed, "%s %s", r.Method, r.URL.Path)
	}
	q, err := parseQuery(r, ms.QueryParams)
	if err != nil {
		return err
	}
	req := &Request{Request: r, Principal: p, Node: node, Spec: spec, Method: ms, Query: q}
	hooks := s.hooks[node.Resource]
	// What the request itself must be, the server checks before it asks
	// the Authorizer.
	switch method {
	case http.MethodGet:
		if accept := r.Header.Get("Accept"); accept != "" && !acceptsXML(accept) {
			return httpError(http.StatusNotAcceptable, "Accept %q: the server sends %s", accept, MediaType)
		}
	case http.MethodPut, http.MethodPost:
		if err := s.decodeBody(w, req); err != nil {
			return err
		}
	}
	if err := s.authorizeRequest(ctx, w, req); err != nil {
		return err
	}
	switch method {
	case http.MethodGet:
		return s.get(ctx, w, req, hooks, r.Method == http.MethodHead)
	case http.MethodPut:
		return s.put(ctx, w, req, hooks)
	case http.MethodPost:
		return s.post(ctx, w, req, hooks)
	case http.MethodDelete:
		if hooks.Delete != nil {
			if err := hooks.Delete(ctx, req); err != nil {
				return err
			}
		} else {
			if !s.canChange(p, node) {
				return httpError(http.StatusForbidden, "%s is not the client's", node.Href)
			}
			if err := s.store.Delete(ctx, node.Href); err != nil {
				return err
			}
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	return httpError(http.StatusMethodNotAllowed, "%s", r.Method)
}

func (s *Server) profileResource(id string) bool {
	for _, r := range s.profile.Resources {
		if r.ID == id {
			return true
		}
	}
	return false
}

// method returns the method spec of a method the server supports on spec.
func (s *Server) method(spec ieee20305.ResourceSpec, name string) (ieee20305.MethodSpec, bool) {
	for _, d := range s.cfg.Disable[spec.ID] {
		if strings.EqualFold(d, name) {
			return ieee20305.MethodSpec{}, false
		}
	}
	for _, m := range spec.Methods {
		if m.Method != name {
			continue
		}
		switch m.Conformance {
		case ieee20305.ConformanceMandatory, ieee20305.ConformanceOptional:
			return m, true
		case ieee20305.ConformanceDiscouraged:
			for _, e := range s.cfg.EnableDiscouraged[spec.ID] {
				if strings.EqualFold(e, name) {
					return m, true
				}
			}
		case ieee20305.ConformanceError:
		}
		return ieee20305.MethodSpec{}, false
	}
	return ieee20305.MethodSpec{}, false
}

// allowed returns the methods the server supports on spec, for Allow.
func (s *Server) allowed(spec ieee20305.ResourceSpec) []string {
	var out []string
	for _, m := range spec.Methods {
		if _, ok := s.method(spec, m.Method); ok {
			out = append(out, m.Method)
		}
	}
	sort.Strings(out)
	return out
}

func acceptsXML(accept string) bool {
	for part := range strings.SplitSeq(accept, ",") {
		mt, _, err := mime.ParseMediaType(strings.TrimSpace(part))
		if err != nil {
			continue
		}
		switch mt {
		case MediaType, "application/xml", "text/xml", "*/*", "application/*":
			return true
		}
	}
	return false
}

// alsoAccepted are the documents a resource takes in a POST besides the
// one of the WADL: a MirrorUsagePoint takes one MirrorMeterReading as well
// as a list. A PUT takes the document of the WADL alone.
var alsoAccepted = map[string]map[string]bool{
	"MirrorUsagePoint": {"MirrorMeterReading": true},
}

// decodeBody decodes and validates the document of a PUT or POST.
func (s *Server) decodeBody(w http.ResponseWriter, req *Request) error {
	if ct := req.Header.Get("Content-Type"); ct != "" {
		mt, _, err := mime.ParseMediaType(ct)
		if err != nil || (mt != MediaType && mt != "application/xml" && mt != "text/xml") {
			return httpError(http.StatusUnsupportedMediaType, "Content-Type %q: the server takes %s", ct, MediaType)
		}
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, req.Body, s.cfg.MaxRequestBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			return httpError(http.StatusRequestEntityTooLarge, "request body over %d bytes", s.cfg.MaxRequestBytes)
		}
		return httpError(http.StatusBadRequest, "reading the body: %v", err)
	}
	v, err := s.profile.Codec(req.Principal.Edition).Decode(data)
	if err != nil {
		return &HTTPError{Status: http.StatusBadRequest, Reason: ReasonInvalidRequest, Err: err}
	}
	n, _ := s.profile.ElementName(v)
	name := n.Local
	if req.Method.Request != "" && !s.profile.Derives(name, req.Method.Request) &&
		(req.Method.Method != http.MethodPost || !alsoAccepted[req.Spec.ID][name]) {
		return &HTTPError{Status: http.StatusBadRequest, Reason: ReasonInvalidRequest,
			Err: errors.New(name + " where the resource takes " + req.Method.Request)}
	}
	if vv, ok := v.(interface{ Validate() error }); ok {
		if err := vv.Validate(); err != nil {
			return &HTTPError{Status: http.StatusBadRequest, Reason: ReasonInvalidRequest, Err: err}
		}
	}
	req.Doc = v
	return nil
}

func (s *Server) get(ctx context.Context, w http.ResponseWriter, req *Request, hooks Hooks, head bool) error {
	var doc any
	var err error
	switch {
	case hooks.Get != nil:
		doc, err = hooks.Get(ctx, req)
	case req.Node.Value == nil:
		return httpError(http.StatusNotFound, "%s does not exist yet", req.Node.Href)
	case isList(req.Node.Value):
		doc, err = s.list(ctx, req)
	default:
		doc = req.Node.Value
	}
	if err != nil {
		return err
	}
	// IEEE 2030.5 requires the href of a resource in the response to a GET.
	if href, ok := doc.(ieee20305.Hrefer); !ok || href.GetHref() == "" {
		setHref(doc, req.Node.Href)
	}
	s.dressLinks(ctx, req.Principal, doc)
	return s.respond(w, req.Principal, http.StatusOK, doc, head)
}

// put answers 204 also to the first PUT of a resource a device creates
// (a DERSettings, say): the server already linked it, so the PUT updates
// it, and clients such as py20305 take only 200 and 204.
func (s *Server) put(ctx context.Context, w http.ResponseWriter, req *Request, hooks Hooks) error {
	if hooks.Update != nil {
		if err := hooks.Update(ctx, req); err != nil {
			return err
		}
	} else if err := s.replace(ctx, req); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// replace is the default PUT: the client replaces a document it may change.
// The links of the document are the server's: those of the stored document
// stay, except for an operator.
func (s *Server) replace(ctx context.Context, req *Request) error {
	if !s.canChange(req.Principal, req.Node) {
		return httpError(http.StatusForbidden, "%s is not the client's", req.Node.Href)
	}
	if req.Principal.Role != RoleOperator && req.Node.Value != nil {
		keepLinks(req.Doc, req.Node.Value)
	}
	setHref(req.Doc, req.Node.Href)
	n := *req.Node
	n.Value, n.Modified = req.Doc, s.clock()
	return s.putNode(ctx, &n)
}

func (s *Server) post(ctx context.Context, w http.ResponseWriter, req *Request, hooks Hooks) error {
	var href string
	var err error
	switch {
	case hooks.Create != nil:
		href, err = hooks.Create(ctx, req)
	case isList(req.Node.Value):
		href, err = s.createDefault(ctx, req)
	default:
		return httpError(http.StatusMethodNotAllowed, "POST to %s", req.Node.Href)
	}
	if err != nil {
		return err
	}
	if href == "" {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	w.Header().Set("Location", href)
	w.WriteHeader(http.StatusCreated)
	return nil
}

// respond writes doc in the edition of p.
func (s *Server) respond(w http.ResponseWriter, p Principal, status int, doc any, head bool) error {
	out, err := s.profile.Codec(p.Edition).Marshal(doc)
	if err != nil {
		// What the server cannot encode is its own failure, not the client's.
		return httpError(http.StatusInternalServerError, "encoding the response: %v", err)
	}
	w.Header().Set("Content-Type", MediaType)
	w.Header().Set("Content-Length", strconv.Itoa(len(out)))
	w.WriteHeader(status)
	if !head {
		_, _ = w.Write(out)
	}
	return nil
}

// fail answers with the status of err: an Error document for a 400.
func (s *Server) fail(w http.ResponseWriter, p Principal, err error) {
	he := asHTTPError(err)
	if sw, ok := w.(*statusWriter); ok {
		sw.classify(outcomeOf(he, err), err)
	}
	if he.Status >= 500 {
		s.log.Errorf("request failed: %v", err)
	} else {
		s.log.Debugf("request refused (%d): %v", he.Status, err)
	}
	if he.Status == http.StatusBadRequest {
		doc := &ieee20305.Error{ReasonCode: he.Reason}
		if out, merr := s.profile.Codec(p.Edition).Marshal(doc); merr == nil {
			w.Header().Set("Content-Type", MediaType)
			w.WriteHeader(he.Status)
			_, _ = w.Write(out)
			return
		}
	}
	w.WriteHeader(he.Status)
}

// asHTTPError returns the HTTPError of err: the one in its chain, or the
// status of the sentinel it matches (a hook may return ErrNotFound,
// ErrForbidden, ErrInvalid, ErrConflict, ...), or 500.
func asHTTPError(err error) *HTTPError {
	if he, ok := errors.AsType[*HTTPError](err); ok {
		if he.Status == 0 {
			c := *he
			c.Status = http.StatusInternalServerError
			return &c
		}
		return he
	}
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ieee20305.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ieee20305.ErrForbidden):
		status = http.StatusForbidden
	case errors.Is(err, ieee20305.ErrUnauthorized):
		status = http.StatusUnauthorized
	case errors.Is(err, ieee20305.ErrBadRequest), errors.Is(err, ieee20305.ErrInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, ieee20305.ErrConflict):
		status = http.StatusConflict
	case errors.Is(err, ieee20305.ErrUnavailable):
		status = http.StatusServiceUnavailable
	}
	return &HTTPError{Status: status, Reason: ReasonInvalidRequest, Err: err}
}

// isList reports whether a document is a list.
func isList(v any) bool {
	_, ok := v.(ieee20305.Lister)
	return ok
}

// itemResource returns the WADL resource of the items of a list resource:
// EndDevice for EndDeviceList, and DERProgram for
// AssociatedDERProgramList, whose items are DERPrograms.
func itemResource(list string) string {
	if list == "AssociatedDERProgramList" {
		return "DERProgram"
	}
	return strings.TrimSuffix(list, "List")
}
