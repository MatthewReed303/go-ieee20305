// SPDX-License-Identifier: MIT

package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
)

// The server serializes the changes of one domain, and only of that
// domain, with a reservation of the domain's key. A key is a class and a
// name, and the classes are taken in this order, the names of one class
// in the order of their strings:
//
//   - registration: the registration of a device, by LFDI: its record, its
//     EndDevice and its Registration, and what the server knows of it;
//   - list: the creations of one device in a list that deduplicate
//     (Responses), and the creation of the EndDeviceList;
//   - mirror: the mirrors of a device and their readings, by LFDI;
//   - owner: the resources counted against a budget (budgetOf);
//   - node: the write of a resource whose EventStatus the server keeps.
//
// Code that holds a reservation takes another of a later key only. The
// code of the application (the Store, the Logger) runs under them, and
// waits for none: a reservation is waited for within the context of the
// work that wants it, and at most reservationWait, after which the work
// fails with ieee20305.ErrUnavailable. The context of the work that holds reservations
// carries them (the Store gets it): a call of Admin with that context that
// wants a reservation it holds, or one before it in the order, fails at
// once with ieee20305.ErrConflict instead of waiting for itself.
const (
	classRegistration = iota
	classList
	classMirror
	classBudget
	classNode
)

// classNames name the classes of keys in errors.
var classNames = [...]string{"the registration of device", "the list", "the mirrors of device", "the resources of", "the resource"}

// reservationWait bounds the wait for one reservation, whatever the
// context of the work: a domain that stays held, by a Store that does not
// return, holds its own changes only, each for that long at most.
var reservationWait = 30 * time.Second

// errReservationWait is matched by the error of work that waited
// reservationWait for a domain.
var errReservationWait = errors.New("server: the domain stayed held")

// rkey is the key of a domain.
type rkey struct {
	class int
	name  string
}

func (k rkey) String() string { return classNames[k.class] + " " + k.name }

// compareKeys orders keys as they are reserved.
func compareKeys(a, b rkey) int {
	return cmp.Or(cmp.Compare(a.class, b.class), strings.Compare(a.name, b.name))
}

// reservations are the reservations of the keys of a server. The zero
// value is ready.
type reservations struct {
	mu   sync.Mutex
	keys map[rkey]*reservation
	// uncertain are the keys of the domains whose state in the store is
	// not known since a change that did not finish (hold.begin); the next
	// holder reconciles it first (Server.settle).
	uncertain map[rkey]struct{}
}

// reservation is the reservation of one key: token has a value while no
// one holds it. users counts its holder and its waiters; the last one
// removes it.
type reservation struct {
	token chan struct{}
	users int
}

// heldKey is the key of the context value of the keys a context's work
// holds: the greatest of them, as each was taken after those before.
type heldKey struct{}

// lastHeld returns the greatest key the work of ctx holds, if any.
func lastHeld(ctx context.Context) (rkey, bool) {
	k, ok := ctx.Value(heldKey{}).(rkey)
	return k, ok
}

// hold is the reservation of keys, in their order, by one piece of work.
type hold struct {
	r    *reservations
	keys []rkey
	res  []*reservation
	// changing is set from begin to done: the work is changing the store.
	changing bool
}

// reserve reserves keys for the work of ctx, waiting within ctx, and
// returns the hold and the context that carries it.
func (r *reservations) reserve(ctx context.Context, keys ...rkey) (context.Context, *hold, error) {
	if len(keys) == 0 {
		return ctx, &hold{r: r}, nil
	}
	slices.SortFunc(keys, compareKeys)
	keys = slices.Compact(keys)
	if last, ok := lastHeld(ctx); ok && compareKeys(keys[0], last) <= 0 {
		return ctx, nil, fmt.Errorf("%w: server: %s is wanted by code that holds %s (a Store that calls Admin with its context for the change it is making)", ieee20305.ErrConflict, keys[0], last)
	}
	h := &hold{r: r, keys: keys}
	var expired <-chan time.Time
	for _, k := range keys {
		e := r.join(k)
		select {
		case <-e.token:
		default:
			if expired == nil {
				timer := time.NewTimer(reservationWait)
				defer timer.Stop()
				expired = timer.C
			}
			select {
			case <-e.token:
			case <-expired:
				r.leave(k, e)
				h.release()
				return ctx, nil, fmt.Errorf("%w: server: waiting for %s: %w after %v", ieee20305.ErrUnavailable, k, errReservationWait, reservationWait)
			case <-ctx.Done():
				r.leave(k, e)
				h.release()
				return ctx, nil, fmt.Errorf("%w: server: waiting for %s: %w", ieee20305.ErrUnavailable, k, ctx.Err())
			}
		}
		h.res = append(h.res, e)
	}
	return context.WithValue(ctx, heldKey{}, keys[len(keys)-1]), h, nil
}

// join returns the reservation of key, counting the caller as a user.
func (r *reservations) join(key rkey) *reservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.keys == nil {
		r.keys = map[rkey]*reservation{}
	}
	e := r.keys[key]
	if e == nil {
		e = &reservation{token: make(chan struct{}, 1)}
		e.token <- struct{}{}
		r.keys[key] = e
	}
	e.users++
	return e
}

// leave stops counting a user of the reservation e of key.
func (r *reservations) leave(key rkey, e *reservation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.users--; e.users == 0 {
		delete(r.keys, key)
	}
}

// begin notes that the work starts to change the store: until done, a
// release leaves the domains of the hold uncertain.
func (h *hold) begin() { h.changing = true }

// done notes that the changes of the work are made, or undone.
func (h *hold) done() { h.changing = false }

// release gives the keys back, the last first. Between begin and done, as
// when a change failed, panicked or ended its goroutine, their domains
// become uncertain.
func (h *hold) release() {
	if h.changing {
		h.r.mu.Lock()
		if h.r.uncertain == nil {
			h.r.uncertain = map[rkey]struct{}{}
		}
		for _, k := range h.keys {
			h.r.uncertain[k] = struct{}{}
		}
		h.r.mu.Unlock()
	}
	for i := len(h.res) - 1; i >= 0; i-- {
		h.res[i].token <- struct{}{}
		h.r.leave(h.keys[i], h.res[i])
	}
}

// isUncertain reports whether the domain of key is uncertain.
func (r *reservations) isUncertain(key rkey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.uncertain[key]
	return ok
}

// settled notes that the domain of key is known again.
func (r *reservations) settled(key rkey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.uncertain, key)
}

// later is what code under a reservation logs, written once it released
// it: a Logger that blocks holds no reservation.
type later []func()

func (l *later) add(f func()) { *l = append(*l, f) }

// flush writes what l holds.
func (l *later) flush() {
	for _, f := range *l {
		f()
	}
	*l = nil
}
