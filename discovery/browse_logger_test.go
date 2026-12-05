// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/internal/dnsmsg"
	"github.com/otfabric/go-ieee20305/internal/lane"
)

// failingWrites delivers the packets of in; its first write (Browse's
// first query) succeeds, the later ones fail.
type failingWrites struct {
	in     chan packet
	writes atomic.Int64
	closed chan struct{}
	once   sync.Once
}

func (f *failingWrites) ReadPacket() ([]byte, netip.AddrPort, error) {
	select {
	case p := <-f.in:
		return p.data, p.src, nil
	case <-f.closed:
		return nil, netip.AddrPort{}, net.ErrClosed
	}
}

func (f *failingWrites) WritePacket([]byte, netip.AddrPort) error {
	if f.writes.Add(1) == 1 {
		return nil
	}
	return errors.New("no route")
}

func (f *failingWrites) Close() error {
	f.once.Do(func() { close(f.closed) })
	return nil
}

// heldLogger holds every record until open is closed.
type heldLogger struct {
	entered chan struct{}
	first   sync.Once
	open    chan struct{}
	records atomic.Int64
}

func (h *heldLogger) hold() {
	h.first.Do(func() { close(h.entered) })
	<-h.open
	h.records.Add(1)
}
func (h *heldLogger) Debugf(string, ...any) { h.hold() }
func (h *heldLogger) Infof(string, ...any)  { h.hold() }
func (h *heldLogger) Warnf(string, ...any)  { h.hold() }
func (h *heldLogger) Errorf(string, ...any) { h.hold() }

// noAbandonedBrowsing waits, in real time and for 10 s at most, until the
// goroutines of the browsers of earlier tests have left their transport
// and Logger: BrowseAbandonedCallbacks counts those of every Browse, and
// a test that checks it in a synctest bubble cannot wait for goroutines
// outside it.
func noAbandonedBrowsing(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for BrowseAbandonedCallbacks() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("BrowseAbandonedCallbacks = %d after the earlier tests", BrowseAbandonedCallbacks())
		}
		time.Sleep(time.Millisecond)
	}
}

// C1, C4, C8. A Logger of Browse that blocks while the queries cannot be
// written: the responses are still read and the services delivered, the
// records beyond browseLogQueue are dropped and counted
// (BrowseDroppedLogRecords), and once the context ends the channel is
// closed, with the goroutine in the Logger counted by
// BrowseAbandonedCallbacks until it returns. Before v0.17.0 the Logger ran
// on the goroutines that write the queries and read the responses, and
// the channel was not closed while it blocked.
func TestBrowseLoggerThatBlocksHoldsNoBrowsing(t *testing.T) {
	noAbandonedBrowsing(t)
	synctest.Test(t, func(t *testing.T) {
		tr := &failingWrites{in: make(chan packet, 64), closed: make(chan struct{})}
		lg := &heldLogger{entered: make(chan struct{}), open: make(chan struct{})}
		var released sync.Once
		release := func() { released.Do(func() { close(lg.open) }) }
		defer release()
		abandoned, dropped := BrowseAbandonedCallbacks(), BrowseDroppedLogRecords()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		out, err := Browse(ctx, BrowseOptions{Transport: tr, Logger: lg})
		if err != nil {
			t.Fatal(err)
		}
		// Each PTR to a new instance asks for its SRV and TXT: one query
		// message each, more than browseQueue and browseLogQueue of them.
		n := browseQueue + browseLogQueue + 8
		for i := range n {
			data, err := (&dnsmsg.Message{Header: responseHeader, Answers: []dnsmsg.Resource{
				rec(typeName, 120, false, &dnsmsg.PTR{Target: fmt.Sprintf("meter%d.%s", i, typeName)}),
			}}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			tr.in <- packet{data, peer}
		}
		synctest.Wait()
		select {
		case <-lg.entered:
		default:
			t.Fatal("nothing was logged")
		}
		if left := len(tr.in); left != 0 {
			t.Errorf("%d of %d responses not read while the Logger blocks", left, n)
		}
		if d := BrowseDroppedLogRecords() - dropped; d == 0 {
			t.Error("BrowseDroppedLogRecords did not count the records beyond browseLogQueue")
		}
		cancel()
		closed := make(chan struct{})
		go func() {
			for range out {
			}
			close(closed)
		}()
		synctest.Wait()
		select {
		case <-closed:
		default:
			release()
			<-closed
			t.Fatal("the channel of Browse is not closed after its context ended while the Logger blocks")
		}
		if a := BrowseAbandonedCallbacks() - abandoned; a != 1 {
			t.Errorf("BrowseAbandonedCallbacks went up by %d while the Logger blocks after the end, want 1", a)
		}
		release()
		synctest.Wait()
		if a := BrowseAbandonedCallbacks() - abandoned; a != 0 {
			t.Errorf("BrowseAbandonedCallbacks went up by %d once the Logger returned, want 0", a)
		}
		if lg.records.Load() == 0 {
			t.Error("the Logger got no record")
		}
	})
}

// levels is a Logger that keeps the level of each record.
type levels struct {
	mu   sync.Mutex
	seen []string
}

func (l *levels) add(level string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, level)
}
func (l *levels) Debugf(string, ...any) { l.add("debug") }
func (l *levels) Infof(string, ...any)  { l.add("info") }
func (l *levels) Warnf(string, ...any)  { l.add("warn") }
func (l *levels) Errorf(string, ...any) { l.add("error") }

// The browser's Logger gets each level from its lane, in order.
func TestBrowseLoggerLevels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &levels{}
		b := &browser{}
		b.logs = lane.New(lane.Options{Size: browseLogQueue, Start: b.startLogger})
		g := browseLogger{b.logs, l}
		g.Debugf("d")
		g.Infof("i")
		g.Warnf("w")
		g.Errorf("e")
		b.logs.Stop()
		synctest.Wait()
		if got := fmt.Sprint(l.seen); got != "[debug info warn error]" {
			t.Errorf("the Logger got %s", got)
		}
	})
}

// C10. A Logger of Browse that ends its goroutine loses that record; the
// browser reports it from the goroutine that takes over, and logs on.
func TestBrowseLoggerGoexitIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &failingWrites{in: make(chan packet, 64), closed: make(chan struct{})}
		log := &goexitOnce{}
		ctx, cancel := context.WithCancel(context.Background())
		out, err := Browse(ctx, BrowseOptions{Transport: tr, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			data, err := (&dnsmsg.Message{Header: responseHeader, Answers: []dnsmsg.Resource{
				rec(typeName, 120, false, &dnsmsg.PTR{Target: fmt.Sprintf("meter%d.%s", i, typeName)}),
			}}).Encode()
			if err != nil {
				t.Fatal(err)
			}
			tr.in <- packet{data, peer}
			synctest.Wait()
		}
		if !log.has("runtime.Goexit") || !log.has("sending a query") {
			t.Errorf("the Goexit of the Logger and the next record: %q", log.entries)
		}
		cancel()
		for range out {
		}
		synctest.Wait()
	})
}
