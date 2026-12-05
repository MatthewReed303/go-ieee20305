// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// ctxIgnoringStore holds every Put of a status write, whatever its
// context, until open closes, and keeps the most writes in it at once.
// Released, it fails a Put whose context ended.
type ctxIgnoringStore struct {
	Store
	in, most atomic.Int32
	open     chan struct{}
}

func (s *ctxIgnoringStore) Put(ctx context.Context, n *Node) error {
	if onWriter(0) {
		k := s.in.Add(1)
		for {
			m := s.most.Load()
			if k <= m || s.most.CompareAndSwap(m, k) {
				break
			}
		}
		<-s.open
		s.in.Add(-1)
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return s.Store.Put(ctx, n)
}

// C6. A status write keeps its slot until it returns: with a Store that
// ignores the context of every status write, at most statusWriters writes
// are in it at once, however long they take; the other transitions wait,
// and are written once the Store returns. Before v0.17.0 a write freed its
// slot after statusWriteWait, while still in the Store, and another write
// started in its place.
func TestStatusWritesInTheStoreStayWithinTheirSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &ctxIgnoringStore{Store: NewMemStore(nil), open: make(chan struct{})}
		s, err := New(Config{Store: st})
		if err != nil {
			t.Fatal(err)
		}
		const events = 4 * statusWriters
		var hrefs []string
		for i := range events {
			hrefs = append(hrefs, activeEvent(t, s, 1+i))
		}
		synctest.Wait()
		for range 4 {
			time.Sleep(statusWriteWait)
			synctest.Wait()
		}
		if n := st.most.Load(); n > statusWriters {
			t.Errorf("%d status writes in the Store at once after %v, of at most %d (statusWriters) (EventStatusWriteTimeouts %d)",
				n, 4*statusWriteWait, statusWriters, s.Stats().EventStatusWriteTimeouts)
		}
		if n := s.Stats().EventStatusWriteTimeouts; n != statusWriters {
			t.Errorf("EventStatusWriteTimeouts = %d, want %d", n, statusWriters)
		}
		close(st.open)
		synctest.Wait()
		for _, href := range hrefs {
			if !active(t, s, href) {
				t.Errorf("%s is not Active once the Store returned", href)
			}
		}
		_ = s.Close()
		synctest.Wait()
	})
}
