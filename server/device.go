// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"reflect"
	"slices"
	"strings"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/security"
)

// EndDeviceListHref is where the server keeps its EndDeviceList: the
// EndDevices of the devices it registers.
const EndDeviceListHref = "/edev"

// DeviceSpec is a device the operator gives the server: its certificate's
// LFDI and what the server knows of it.
type DeviceSpec struct {
	// LFDI identifies the device by its certificate; see
	// security.CertificateLFDI.
	LFDI security.LFDI
	// Edition is the edition of IEEE 2030.5 the server speaks to it.
	Edition ieee20305.Edition
	// Role is what it may do; an operator has no EndDevice.
	Role Role
	// ManagedBy is the LFDI of the aggregator that manages the device, if
	// any.
	ManagedBy security.LFDI
	// Register registers the device: its EndDevice gets a Registration
	// with PIN, the PIN the device was given out of band.
	Register bool
	PIN      uint32
	// EndDevice is a template of its EndDevice, such as its deviceCategory;
	// the server sets its sFDI, lFDI and links.
	EndDevice *ieee20305.EndDevice
}

// ProvisionDevice tells the server of a device, and creates its EndDevice in
// the EndDeviceList (created at EndDeviceListHref if there is none) with
// its resources, unless it is an operator. It returns the href of the
// EndDevice: the existing one for a device the server knows, whose
// registration it updates.
func (a *Admin) ProvisionDevice(ctx context.Context, d DeviceSpec) (string, error) {
	s := a.s
	var l later
	defer l.flush()
	ctx, h, err := s.reserveDevices(ctx, d.LFDI.String())
	if err != nil {
		return "", err
	}
	defer h.release()
	info := deviceInfo{Edition: d.Edition, Role: d.Role, Provisioned: true}
	if d.ManagedBy != (security.LFDI{}) {
		info.ManagedBy = d.ManagedBy.String()
	}
	if d.Role == RoleOperator {
		s.setDevice(d.LFDI, info)
		return "", nil
	}
	h.begin()
	if err := s.putRecord(ctx, d.LFDI.String(), info); err != nil {
		return "", err
	}
	href := s.device(d.LFDI.String()).EndDevice
	if href == "" {
		if href, err = s.newEndDevice(ctx, d.LFDI, d.EndDevice, ""); err != nil {
			return "", err
		}
	}
	info.EndDevice = href
	s.setDevice(d.LFDI, info)
	l.add(func() { s.log.Infof("device %s provisioned at %s (%v, %v)", d.LFDI, href, d.Role, d.Edition) })
	if d.Register {
		if err := s.register(ctx, h, d.LFDI, d.PIN); err != nil {
			return href, err
		}
	}
	h.done()
	return href, nil
}

// Register registers the device lfdi with pin: its EndDevice gets a
// Registration, or the Registration it has gets the new PIN.
func (a *Admin) Register(ctx context.Context, lfdi security.LFDI, pin uint32) error {
	s := a.s
	ctx, h, err := s.reserveDevices(ctx, lfdi.String())
	if err != nil {
		return err
	}
	defer h.release()
	if err := s.register(ctx, h, lfdi, pin); err != nil {
		return err
	}
	h.done()
	return nil
}

// register gives the EndDevice of the device lfdi a Registration with
// pin, under the hold h of the device.
func (s *Server) register(ctx context.Context, h *hold, lfdi security.LFDI, pin uint32) error {
	ed := s.device(lfdi.String()).EndDevice
	if ed == "" {
		return fmt.Errorf("%w: device %s has no EndDevice", ieee20305.ErrInvalid, lfdi)
	}
	h.begin()
	href := path.Join(ed, "rg")
	reg := &ieee20305.Registration{DateTimeRegistered: ieee20305.TimeType(s.clock().Unix()), PIN: ieee20305.PINType(pin)}
	if err := s.Admin().Put(ctx, &Node{Href: href, Resource: "Registration", Value: reg, Owner: lfdi.String(), Parent: ed}); err != nil {
		return err
	}
	n, err := s.store.Get(ctx, ed)
	if err != nil {
		return err
	}
	if err := setLink(n.Value, "RegistrationLink", href); err != nil {
		return err
	}
	n.Modified = s.clock()
	return s.store.Put(ctx, n)
}

// RemoveDevice deletes the EndDevice of the device lfdi with its resources,
// and forgets the device.
func (a *Admin) RemoveDevice(ctx context.Context, lfdi security.LFDI) error {
	s := a.s
	ctx, h, err := s.reserveDevices(ctx, lfdi.String())
	if err != nil {
		return err
	}
	defer h.release()
	d := s.device(lfdi.String())
	h.begin()
	s.mu.Lock()
	s.forgetDeviceLocked(lfdi.String())
	s.mu.Unlock()
	if d.EndDevice != "" {
		if err := s.store.Delete(ctx, d.EndDevice); err != nil && !errors.Is(err, ErrNoNode) {
			return err
		}
	}
	if err := s.deleteRecord(ctx, lfdi.String()); err != nil {
		return err
	}
	h.done()
	return nil
}

// EndDevice returns the href of the EndDevice of the device lfdi, or "".
func (a *Admin) EndDevice(lfdi security.LFDI) string {
	return a.s.device(lfdi.String()).EndDevice
}

// AssignFSA creates a FunctionSetAssignments in the list of the device lfdi
// and returns its href. To give the same FunctionSetAssignments to several
// devices, create it once and AddMember it to their lists.
func (a *Admin) AssignFSA(ctx context.Context, lfdi security.LFDI, fsa *ieee20305.FunctionSetAssignments) (string, error) {
	ed := a.s.device(lfdi.String()).EndDevice
	if ed == "" {
		return "", fmt.Errorf("%w: device %s has no EndDevice", ieee20305.ErrInvalid, lfdi)
	}
	return a.Create(ctx, path.Join(ed, "fsa"), fsa, lfdi.String())
}

func (s *Server) device(lfdi string) deviceInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.devices[lfdi]
}

// knownDevice returns what the server knows of the device lfdi.
func (s *Server) knownDevice(lfdi string) (deviceInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.devices[lfdi]
	return d, ok
}

func (s *Server) setDevice(lfdi security.LFDI, d deviceInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setDeviceLocked(lfdi.String(), d)
}

// setDeviceLocked sets what the server knows of the device lfdi, and keeps
// s.managed. The caller holds s.mu.
func (s *Server) setDeviceLocked(lfdi string, d deviceInfo) {
	s.forgetDeviceLocked(lfdi)
	s.devices[lfdi] = d
	if d.ManagedBy == "" {
		return
	}
	if s.managed[d.ManagedBy] == nil {
		s.managed[d.ManagedBy] = map[string]struct{}{}
	}
	s.managed[d.ManagedBy][lfdi] = struct{}{}
}

// forgetDeviceLocked forgets the device lfdi. The caller holds s.mu.
func (s *Server) forgetDeviceLocked(lfdi string) {
	if m := s.devices[lfdi].ManagedBy; m != "" {
		delete(s.managed[m], lfdi)
		if len(s.managed[m]) == 0 {
			delete(s.managed, m)
		}
	}
	delete(s.devices, lfdi)
}

// budgetOf returns the key of the resources of the device owner
// (Config.MaxDeviceResources): the aggregator that manages it, so that
// the devices of an aggregator count together with it; otherwise the
// device itself.
func (s *Server) budgetOf(owner string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := s.devices[owner]
	switch {
	case d.Unrecorded:
		return unrecordedBudget
	case d.ManagedBy != "":
		return d.ManagedBy
	}
	return owner
}

// firstClaim reports whether an aggregator registers a device the server
// was not given (Config.AggregatorFirstClaim).
func (s *Server) firstClaim() bool {
	return s.cfg.AggregatorFirstClaim && !s.cfg.AssignedDevicesOnly
}

// unrecorded reports whether owner is a device the server has no record
// of (deviceInfo.Unrecorded): it is sent no notifications.
func (s *Server) unrecorded(owner string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.devices[owner].Unrecorded
}

// unrecordedBudget is the budget of the devices that are Unrecorded
// (budgetOf): one for all of them, with room for no resource (room). No
// LFDI is spelled so.
const unrecordedBudget = "unrecorded"

// The server keeps a record of each device whose EndDevice it creates, in
// its store, at recordPrefix and the LFDI of the device: whether an
// aggregator manages it, so that the devices an aggregator registered stay
// its own after a restart (loadDevices). The record has no value; its
// Resource says what it records and its Owner is the aggregator, whose
// resources it counts in. No client reads it (serve).
const (
	recordPrefix = "/_device/"
	// recordRegistered: an aggregator registered the device, which the
	// server was not given (Config.MaxManagedDevices).
	recordRegistered = "_RegisteredDevice"
	// recordAssigned: the operator gave the server the device, assigned to
	// an aggregator (DeviceSpec.ManagedBy).
	recordAssigned = "_AssignedDevice"
	// recordOwn: no aggregator manages the device; no Owner.
	recordOwn = "_Device"
)

// isRecord reports whether resource is that of a record of a device.
func isRecord(resource string) bool {
	return resource == recordRegistered || resource == recordAssigned || resource == recordOwn
}

// recordOf returns the record of the device lfdi that d says.
func recordOf(lfdi string, d deviceInfo) *Node {
	n := &Node{Href: recordPrefix + lfdi, Resource: recordOwn}
	if d.ManagedBy != "" {
		n.Owner, n.Resource = d.ManagedBy, recordRegistered
		if d.Provisioned {
			n.Resource = recordAssigned
		}
	}
	return n
}

// putRecord stores the record of the device lfdi that d says. The caller
// holds the device.
func (s *Server) putRecord(ctx context.Context, lfdi string, d deviceInfo) error {
	n := recordOf(lfdi, d)
	n.Modified = s.clock()
	return s.store.Put(ctx, n)
}

// deleteRecord deletes the record of the device lfdi, if there is one.
func (s *Server) deleteRecord(ctx context.Context, lfdi string) error {
	if err := s.store.Delete(ctx, recordPrefix+lfdi); err != nil && !errors.Is(err, ErrNoNode) {
		return err
	}
	return nil
}

// unprovisionedOf returns the number of devices the aggregator agg
// manages that the operator did not give the server
// (Config.MaxManagedDevices). The caller holds s.mu.
func (s *Server) unprovisionedOf(agg string) int {
	n := 0
	for l := range s.managed[agg] {
		if !s.devices[l].Provisioned {
			n++
		}
	}
	return n
}

// newEndDevice creates the EndDevice of the device lfdi, from the template
// tmpl, with its resources, and returns its href. With a budget (the key
// of an aggregator's resources, budgetOf) the EndDevice and its parts
// count against it, and are refused when they do not fit (room). The
// caller holds the device.
func (s *Server) newEndDevice(ctx context.Context, lfdi security.LFDI, tmpl any, budget string) (string, error) {
	if err := s.ensureEndDeviceList(ctx); err != nil {
		return "", err
	}
	// The EndDevice of the profile, such as that of CSIP-AUS, from the
	// template of either type.
	doc := s.newList("EndDevice")
	switch {
	case tmpl == nil || reflect.ValueOf(tmpl).IsNil():
	case reflect.TypeOf(tmpl) == reflect.TypeOf(doc):
		doc = s.profile.Clone(tmpl)
	case baseEndDevice(tmpl) != nil && baseEndDevice(doc) != nil:
		*baseEndDevice(doc) = *baseEndDevice(tmpl).Clone()
	}
	ed := baseEndDevice(doc)
	if ed == nil {
		return "", fmt.Errorf("%w: the profile's EndDevice is no EndDevice", ieee20305.ErrConfiguration)
	}
	ed.Href = nil
	ed.SFDI = ieee20305.SFDIType(lfdi.SFDI())
	l := ieee20305.HexBinary160(lfdi[:])
	ed.LFDI = &l
	if ed.ChangedTime == 0 {
		ed.ChangedTime = ieee20305.TimeType(s.clock().Unix())
	}
	list, err := s.store.Get(ctx, EndDeviceListHref)
	if err != nil {
		return "", err
	}
	if budget != "" {
		var h *hold
		if ctx, h, err = s.reserveBudget(ctx, budget); err != nil {
			return "", err
		}
		defer h.release()
		if err := s.room(ctx, budget, 1+s.partCount(list.Resource)); err != nil {
			return "", err
		}
	}
	return s.createItem(ctx, list, doc, lfdi.String(), false)
}

// ensureEndDeviceList creates the EndDeviceList at EndDeviceListHref when
// the store has none: once, as registrations of several devices at once
// may find none.
func (s *Server) ensureEndDeviceList(ctx context.Context) error {
	if _, err := s.store.Get(ctx, EndDeviceListHref); !errors.Is(err, ErrNoNode) {
		return nil
	}
	ctx, h, err := s.res.reserve(ctx, rkey{classList, EndDeviceListHref})
	if err != nil {
		return err
	}
	defer h.release()
	if _, err := s.store.Get(ctx, EndDeviceListHref); !errors.Is(err, ErrNoNode) {
		return nil
	}
	return s.Admin().Root(ctx, "EndDeviceList", EndDeviceListHref, s.newList("EndDeviceList"))
}

// baseEndDevice returns the EndDevice of IEEE 2030.5 a document is or
// embeds (as a profile's EndDevice does), or nil.
func baseEndDevice(v any) *ieee20305.EndDevice {
	if ed, ok := v.(*ieee20305.EndDevice); ok {
		return ed
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return nil
	}
	f := rv.Elem().FieldByName("EndDevice")
	if !f.IsValid() || f.Type() != reflect.TypeFor[ieee20305.EndDevice]() {
		return nil
	}
	return f.Addr().Interface().(*ieee20305.EndDevice)
}

// newList returns an empty document of the resource (a list, mostly).
func (s *Server) newList(resource string) any {
	spec := s.resources[resource]
	for _, m := range spec.Methods {
		if m.Method == http.MethodGet {
			return s.profile.NewElement(qname(m.Response))
		}
	}
	return nil
}

// createEndDevice is the POST of an EndDevice to the EndDeviceList:
//
//   - a device that posts its own EndDevice gets the one the server has
//     for it, or a new one with in-band registration (Config);
//   - an aggregator posts the EndDevice of a device it manages, with its
//     lFDI: one the operator assigned it (DeviceSpec.ManagedBy), or one
//     the server was not given, with Config.AggregatorFirstClaim;
//   - an operator posts any EndDevice: with an lFDI, of a device the
//     server then knows.
//
// The sFDI must be that of the lFDI.
func (s *Server) createEndDevice(ctx context.Context, r *Request) (string, error) {
	ed := baseEndDevice(r.Doc)
	if ed == nil || r.Node.Href != EndDeviceListHref {
		return s.createDefault(ctx, r)
	}
	var lfdi security.LFDI
	hasLFDI := ed.LFDI != nil && len(*ed.LFDI) == len(lfdi)
	if hasLFDI {
		copy(lfdi[:], *ed.LFDI)
		if uint64(lfdi.SFDI()) != uint64(ed.SFDI) {
			return "", &HTTPError{Status: http.StatusBadRequest, Reason: ReasonInvalidRequest,
				Err: fmt.Errorf("sFDI %d is not that of lFDI %s", ed.SFDI, lfdi)}
		}
	}
	p := r.Principal
	own := uint64(ed.SFDI) == uint64(p.SFDI) && (!hasLFDI || lfdi == p.LFDI)
	info := deviceInfo{Edition: p.Edition}
	switch {
	case own && p.Role != RoleOperator:
		lfdi = p.LFDI
		info.Role = p.Role
	case p.Role == RoleAggregator && hasLFDI:
		info.ManagedBy = p.lfdi()
		info.Edition = s.cfg.DefaultEdition
	case p.Role == RoleOperator && hasLFDI:
		info.Edition = s.cfg.DefaultEdition
	case p.Role == RoleOperator:
		return s.createDefault(ctx, r)
	default:
		return "", httpError(http.StatusForbidden, "the EndDevice of sFDI %d is not the client's", ed.SFDI)
	}
	var l later
	defer l.flush()
	ctx, h, err := s.reserveDevices(ctx, lfdi.String())
	if err != nil {
		return "", err
	}
	defer h.release()
	known, isKnown := s.knownDevice(lfdi.String())
	if isKnown && known.EndDevice != "" {
		if info.ManagedBy != "" && known.ManagedBy != info.ManagedBy {
			return "", httpError(http.StatusForbidden, "device %s is not managed by the client", lfdi)
		}
		if own && known.Unrecorded {
			// The device itself, by its certificate: no aggregator made it
			// up, and it is a device of its own from now on.
			known.Unrecorded = false
			h.begin()
			if err := s.putRecord(ctx, lfdi.String(), known); err != nil {
				return "", err
			}
			h.done()
			s.setDevice(lfdi, known)
		}
		return known.EndDevice, nil
	}
	if own && !isKnown && !s.cfg.InBandRegistration {
		return "", httpError(http.StatusForbidden, "device %s is not known to the server", lfdi)
	}
	// Of the devices the operator gave the server (an operator too), an
	// aggregator registers those the operator assigned it alone; of the
	// others, none but with AggregatorFirstClaim.
	if info.ManagedBy != "" && ((isKnown && known.ManagedBy != info.ManagedBy) ||
		(!isKnown && !s.firstClaim())) {
		return "", httpError(http.StatusForbidden, "device %s is not managed by the client", lfdi)
	}
	if isKnown {
		info.Edition, info.Role, info.Provisioned = known.Edition, known.Role, known.Provisioned
		if known.ManagedBy != "" {
			info.ManagedBy = known.ManagedBy
		}
	}
	budget := ""
	if info.ManagedBy != "" {
		budget = info.ManagedBy
		if !info.Provisioned {
			release, err := s.takeManaged(info.ManagedBy)
			if err != nil {
				return "", err
			}
			defer release()
		}
	}
	// The record first, so that no EndDevice is ever stored without it.
	h.begin()
	if err := s.putRecord(ctx, lfdi.String(), info); err != nil {
		return "", err
	}
	href, err := s.newEndDevice(ctx, lfdi, r.Doc, budget)
	if err != nil {
		derr := s.deleteRecord(ctx, lfdi.String())
		if derr == nil && !errors.Is(err, errUnfinished) {
			// Nothing of the registration is left.
			h.done()
		} else if derr != nil {
			l.add(func() { s.log.Warnf("device %s: deleting its record after a failed registration: %v", lfdi, derr) })
		}
		return "", err
	}
	info.EndDevice = href
	s.setDevice(lfdi, info)
	h.done()
	l.add(func() { s.log.Infof("device %s (sFDI %d) registered its EndDevice %s", lfdi, lfdi.SFDI(), href) })
	return href, nil
}

// createDefault creates an item of a list as a POST does without hooks.
func (s *Server) createDefault(ctx context.Context, r *Request) (string, error) {
	if !s.canPost(r.Principal, r.Node) {
		return "", httpError(http.StatusForbidden, "%s is not the client's", r.Node.Href)
	}
	owner := r.Node.Owner
	if owner == "" && r.Principal.Role != RoleOperator {
		owner = r.Principal.lfdi()
	}
	href, err := s.createItem(ctx, r.Node, r.Doc, owner, counts(r))
	if err != nil {
		return "", err
	}
	if r.Principal.Role != RoleOperator {
		var l later
		s.trim(ctx, r.Node, owner, &l)
		l.flush()
	}
	return href, nil
}

// counts reports whether what the request r creates counts against the
// resources of its owner (Config.MaxDeviceResources): all but an
// operator's.
func counts(r *Request) bool { return r.Principal.Role != RoleOperator }

// defaultMaxListItems is the cap of Config.MaxListItems when it is zero.
const defaultMaxListItems = 1000

// defaultMaxManagedDevices is the cap of Config.MaxManagedDevices when it
// is zero.
const defaultMaxManagedDevices = 1000

// room returns nil when the devices of budget (a key of budgetOf) may own n
// more resources, and else the error of a request that would create them:
// 403. The caller holds the budget (reserveBudget). Under a batch of the
// budget (reserveMirrors), the resources are counted once, and those room
// allows are added to the count.
func (s *Server) room(ctx context.Context, budget string, n int) error {
	return s.roomFor(ctx, budget, n, true)
}

// roomFor is room; take adds the n resources to the count of a batch.
func (s *Server) roomFor(ctx context.Context, budget string, n int, take bool) error {
	if budget == unrecordedBudget {
		return s.refuseUnrecorded()
	}
	if s.maxOwned == 0 || budget == "" {
		return nil
	}
	var have int
	b, batched := ctx.Value(budgetBatchKey{}).(*budgetBatch)
	if batched && b.budget == budget && b.counted {
		have = b.have
	} else {
		var err error
		if have, err = s.ownedBy(ctx, budget); err != nil {
			return err
		}
		if batched && b.budget == budget {
			b.have, b.counted = have, true
		}
	}
	if have > s.maxOwned-n {
		s.refused.Add(1)
		return &HTTPError{Status: http.StatusForbidden, Err: fmt.Errorf("%w: device %s and the devices it manages own %d resources, of at most %d", errResourceLimit, budget, have, s.maxOwned)}
	}
	if batched && take && b.budget == budget {
		b.have += n
	}
	return nil
}

// refuseUnrecorded is the error of a request that would create a resource
// counted against unrecordedBudget, which has room for none. It is
// refused before the budget is reserved: the devices of that budget wait
// for no one.
func (s *Server) refuseUnrecorded() error {
	s.refused.Add(1)
	return &HTTPError{Status: http.StatusForbidden, Err: fmt.Errorf("%w: the server has no record of whether an aggregator manages the device: provision it (Admin.ProvisionDevice)", errResourceLimit)}
}

// budgetBatch is the budget a request holds for all it creates
// (reserveMirrors), and the count of the resources of that budget once read.
type budgetBatch struct {
	budget  string
	have    int
	counted bool
}

// budgetBatchKey is the key of the context value of a budgetBatch.
type budgetBatchKey struct{}

// takeManaged takes one of the devices the aggregator agg may register
// that the server was not given (Config.MaxManagedDevices), for a
// registration until it is done, and returns its release; and else the
// error of the registration: 403. Registrations of several devices at once
// take one each.
func (s *Server) takeManaged(agg string) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	have := s.unprovisionedOf(agg) + s.registering[agg]
	if s.maxManaged >= 0 && have >= s.maxManaged {
		s.refused.Add(1)
		return nil, &HTTPError{Status: http.StatusForbidden, Err: fmt.Errorf("%w: aggregator %s registered %d devices, of at most %d (Config.MaxManagedDevices)", errResourceLimit, agg, have, s.maxManaged)}
	}
	s.registering[agg]++
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.registering[agg]--; s.registering[agg] == 0 {
			delete(s.registering, agg)
		}
	}, nil
}

// fits is room for a request that creates n resources of owner in several
// steps: it is refused before the first step when they do not all fit.
// Each step checks again as it creates.
func (s *Server) fits(ctx context.Context, r *Request, owner string, n int) error {
	if !counts(r) || owner == "" {
		return nil
	}
	budget := s.budgetOf(owner)
	ctx, h, err := s.reserveBudget(ctx, budget)
	if err != nil {
		return err
	}
	defer h.release()
	return s.roomFor(ctx, budget, n, false)
}

// reserveBudget serializes the creations counted against the resources of
// budget (a key of budgetOf), so that requests at once do not pass the cap
// together. Under a batch of that budget (reserveMirrors) it reserves nothing
// more: the batch holds it.
func (s *Server) reserveBudget(ctx context.Context, budget string) (context.Context, *hold, error) {
	if b, ok := ctx.Value(budgetBatchKey{}).(*budgetBatch); ok && b.budget == budget {
		return ctx, &hold{r: &s.res}, nil
	}
	if budget == unrecordedBudget {
		return ctx, nil, s.refuseUnrecorded()
	}
	return s.res.reserve(ctx, rkey{classBudget, budget})
}

// ownedBy returns the number of nodes of the devices of budget (a key of
// budgetOf): of the device itself and of each device it manages. It counts
// them with the store when it can, and else reads it once.
func (s *Server) ownedBy(ctx context.Context, budget string) (int, error) {
	s.mu.Lock()
	owners := make(map[string]struct{}, 1+len(s.managed[budget]))
	owners[budget] = struct{}{}
	for l := range s.managed[budget] {
		owners[l] = struct{}{}
	}
	s.mu.Unlock()
	if c, ok := s.base().(OwnerCounter); ok {
		n := 0
		for o := range owners {
			k, err := c.CountOwned(ctx, o)
			if err != nil {
				return 0, err
			}
			n += k
		}
		return n, nil
	}
	hrefs, err := s.store.Hrefs(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, h := range hrefs {
		node, err := s.store.Get(ctx, h)
		switch {
		case errors.Is(err, ErrNoNode): // deleted since
		case err != nil:
			return 0, err
		default:
			if _, ok := owners[node.Owner]; ok {
				n++
			}
		}
	}
	return n, nil
}

// trim deletes the oldest items of a list clients post to (LogEvents,
// Responses, Readings, mirrors) beyond Config.MaxListItems, so that a
// client cannot grow the store without end. In a list of every client
// (owned by no device) it counts and deletes the items of owner alone: the
// posts of one device take nothing of another's.
// What it logs, l writes.
func (s *Server) trim(ctx context.Context, list *Node, owner string, l *later) {
	max := s.cfg.MaxListItems
	if max < 0 {
		return
	}
	if max == 0 {
		max = defaultMaxListItems
	}
	keep := func(n *Node) bool { return list.Owner != "" || n.Owner == owner }
	var members []*Node
	var err error
	if f, ok := s.base().(memberFilter); ok {
		members, err = f.filterMembers(list.Href, keep)
	} else if members, err = s.store.Members(ctx, list.Href); err == nil {
		members = slices.DeleteFunc(members, func(n *Node) bool { return !keep(n) })
	}
	if err != nil || len(members) <= max {
		return
	}
	for _, m := range members[:len(members)-max] {
		var err error
		if m.Resource == "MirrorUsagePoint" {
			err = s.removeMirror(ctx, m)
		} else {
			err = s.store.Delete(ctx, m.Href)
		}
		if err != nil && !errors.Is(err, ErrNoNode) {
			l.add(func() { s.log.Warnf("trimming %s: deleting %s: %v", list.Href, m.Href, err) })
		} else if err == nil {
			s.trimmed.Add(1)
		}
	}
}

// deleteEndDevice deletes an EndDevice the client may change, and forgets
// its device, unless the operator gave the server the device and the
// client is not an operator: then the server keeps what the operator said
// of it (its role, its aggregator) for the EndDevice the device posts
// next.
func (s *Server) deleteEndDevice(ctx context.Context, r *Request) error {
	if !s.canChange(r.Principal, r.Node) {
		return httpError(http.StatusForbidden, "%s is not the client's", r.Node.Href)
	}
	ctx, h, gone, err := s.reserveEndDevice(ctx, r.Node.Href)
	if err != nil {
		return err
	}
	defer h.release()
	h.begin()
	s.mu.Lock()
	for _, lfdi := range gone {
		d := s.devices[lfdi]
		if d.Provisioned && r.Principal.Role != RoleOperator {
			d.EndDevice = ""
			s.setDeviceLocked(lfdi, d)
			continue
		}
		s.forgetDeviceLocked(lfdi)
	}
	s.mu.Unlock()
	if err := s.store.Delete(ctx, r.Node.Href); err != nil {
		return err
	}
	// The record after the EndDevice: one left behind is removed at the
	// next start (loadDevices).
	for _, lfdi := range gone {
		if err := s.deleteRecord(ctx, lfdi); err != nil {
			return err
		}
	}
	h.done()
	return nil
}

// reserveEndDevice reserves the devices whose EndDevice is at href, and
// returns their LFDIs.
func (s *Server) reserveEndDevice(ctx context.Context, href string) (context.Context, *hold, []string, error) {
	for {
		gone := s.devicesAt(href)
		hctx, h, err := s.reserveDevices(ctx, gone...)
		if err != nil {
			return ctx, nil, nil, err
		}
		// A device that registered or went while it waited: again.
		if now := s.devicesAt(href); slices.Equal(now, gone) {
			return hctx, h, gone, nil
		}
		h.release()
	}
}

// devicesAt returns the LFDIs of the devices whose EndDevice is at href,
// sorted.
func (s *Server) devicesAt(href string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var at []string
	for lfdi, d := range s.devices {
		if d.EndDevice == href {
			at = append(at, lfdi)
		}
	}
	slices.Sort(at)
	return at
}

// reserveDevices reserves the registrations of the devices lfdis, and
// reconciles first those whose state is uncertain (reconcileDevice): when
// that fails, the reservation is refused with ieee20305.ErrUnavailable.
func (s *Server) reserveDevices(ctx context.Context, lfdis ...string) (context.Context, *hold, error) {
	keys := make([]rkey, len(lfdis))
	for i, l := range lfdis {
		keys[i] = rkey{classRegistration, l}
	}
	ctx, h, err := s.res.reserve(ctx, keys...)
	if err != nil {
		return ctx, nil, err
	}
	for _, k := range keys {
		if !s.res.isUncertain(k) {
			continue
		}
		if err := s.reconcileDevice(ctx, k.name); err != nil {
			h.release()
			return ctx, nil, fmt.Errorf("%w: server: %s is uncertain since a change of it did not finish, and reading it back failed: %w", ieee20305.ErrUnavailable, k, err)
		}
		s.res.settled(k)
	}
	return ctx, h, nil
}

// reconcileDevice makes what the server knows of the device lfdi what the
// store holds, after a change of its registration did not finish (it
// failed, or the code of the application panicked or ended the goroutine,
// and the store may have made all of it, part of it or none of it): as a
// start does (loadDevices). The EndDevice of the device is the one the
// server knew of, or else the first in the store, and the record says
// whether an aggregator manages it; a record without an EndDevice is
// deleted. An operator's provisioning of the device stays.
func (s *Server) reconcileDevice(ctx context.Context, lfdi string) error {
	rec, err := s.store.Get(ctx, recordPrefix+lfdi)
	if errors.Is(err, ErrNoNode) {
		rec, err = nil, nil
	}
	if err != nil {
		return err
	}
	hrefs, err := s.store.Hrefs(ctx)
	if err != nil {
		return err
	}
	d, known := s.knownDevice(lfdi)
	if !known {
		d = deviceInfo{Edition: s.cfg.DefaultEdition}
	}
	was := d.EndDevice
	d.EndDevice = ""
	for _, h := range hrefs {
		n, err := s.store.Get(ctx, h)
		if err != nil && !errors.Is(err, ErrNoNode) {
			return err
		}
		if err == nil && n.Resource == "EndDevice" && n.Owner == lfdi && (d.EndDevice == "" || h == was) {
			d.EndDevice = h
		}
	}
	if d.EndDevice == "" && rec != nil {
		if err := s.deleteRecord(ctx, lfdi); err != nil {
			return err
		}
	}
	d.Unrecorded = d.EndDevice != "" && rec == nil
	if rec != nil {
		d.ManagedBy = rec.Owner
		if rec.Resource != recordOwn {
			d.Provisioned = rec.Resource == recordAssigned
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if d.EndDevice == "" && !d.Provisioned {
		s.forgetDeviceLocked(lfdi)
		return nil
	}
	s.setDeviceLocked(lfdi, d)
	return nil
}

// operatorOnly refuses a change of a resource the server maintains for the
// device, such as its Registration, to all but an operator.
func (s *Server) operatorOnly(ctx context.Context, r *Request) error {
	if r.Principal.Role != RoleOperator {
		return httpError(http.StatusForbidden, "%s is the server's to change", r.Node.Href)
	}
	if r.Method.Method == http.MethodDelete {
		return s.store.Delete(ctx, r.Node.Href)
	}
	return s.replace(ctx, r)
}

// updateEndDevice is the PUT of an EndDevice: its sFDI and lFDI stay.
func (s *Server) updateEndDevice(ctx context.Context, r *Request) error {
	if ed := baseEndDevice(r.Doc); ed != nil && r.Principal.Role != RoleOperator {
		if old := baseEndDevice(r.Node.Value); old != nil {
			ed.SFDI, ed.LFDI = old.SFDI, old.LFDI
		}
	}
	return s.replace(ctx, r)
}

// loadDevices learns the devices of the EndDevices of the store, after a
// restart with a persistent store: their editions and roles are the
// defaults until provisioned again. The record of a device (recordOf)
// says whether an aggregator manages it; a device without one is
// Unrecorded. A record without an EndDevice, left by a registration or a
// deletion that did not finish, is deleted.
func (s *Server) loadDevices(ctx context.Context) error {
	hrefs, err := s.store.Hrefs(ctx)
	if err != nil {
		return err
	}
	for _, h := range hrefs {
		s.noteHref(h)
	}
	records := map[string]*Node{}
	var eds []*Node
	for _, h := range hrefs {
		n, err := s.store.Get(ctx, h)
		switch {
		case err != nil:
		case isRecord(n.Resource):
			records[strings.TrimPrefix(h, recordPrefix)] = n
		case n.Resource == "EndDevice" && n.Owner != "":
			eds = append(eds, n)
		}
	}
	for _, n := range eds {
		lfdi, err := security.ParseLFDI(n.Owner)
		if err != nil {
			continue
		}
		rec, ok := records[n.Owner]
		delete(records, n.Owner)
		d := deviceInfo{EndDevice: n.Href, Edition: s.cfg.DefaultEdition, Unrecorded: !ok}
		if ok && rec.Resource != recordOwn {
			d.ManagedBy, d.Provisioned = rec.Owner, rec.Resource == recordAssigned
		}
		if s.device(n.Owner).EndDevice == "" {
			s.setDevice(lfdi, d)
		}
	}
	for lfdi := range records {
		if err := s.deleteRecord(ctx, lfdi); err != nil {
			return err
		}
	}
	return nil
}
