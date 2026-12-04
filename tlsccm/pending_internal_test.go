// SPDX-License-Identifier: MIT

package tlsccm

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/security"
)

// stepWait bounds each wait of these tests for a step of the listener: a
// step that does not come fails the test, it is not retried.
const stepWait = 10 * time.Second

// receive returns the next value of ch, and fails the test after stepWait.
func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(stepWait):
		t.Fatalf("no %s within %v", what, stepWait)
		panic("unreachable")
	}
}

type testCerts struct {
	roots          *x509.CertPool
	server, device tls.Certificate
}

func newTestCerts(t *testing.T) testCerts {
	t.Helper()
	ca, key, err := security.TestCA("tlsccm internal test CA")
	if err != nil {
		t.Fatal(err)
	}
	hmn := func(serial string) security.HMN {
		return security.HMN{Type: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 99999, 1}, SerialNumber: []byte(serial)}
	}
	srv, srvKey, err := security.TestServerCertHMN(ca, key, hmn("server-1"))
	if err != nil {
		t.Fatal(err)
	}
	dev, devKey, err := security.TestDeviceCertHMN(ca, key, hmn("device-1"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return testCerts{roots: roots,
		server: tls.Certificate{Certificate: [][]byte{srv.Raw}, PrivateKey: srvKey, Leaf: srv},
		device: tls.Certificate{Certificate: [][]byte{dev.Raw}, PrivateKey: devKey, Leaf: dev}}
}

// listenWith returns a listener of NewListener on a loopback port, its
// address, and the connections it accepts.
func listenWith(t *testing.T, c testCerts, o Options) (net.Listener, string, <-chan net.Conn) {
	t.Helper()
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l, err := NewListener(inner, c.server, c.roots, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	accepted := make(chan net.Conn, 16)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	return l, inner.Addr().String(), accepted
}

// dialDevice completes a CCM_8 handshake of the device with addr.
func dialDevice(t *testing.T, c testCerts, addr string) net.Conn {
	t.Helper()
	dial := NewHTTPClient(c.device, c.roots, Options{}).Transport.(*http.Transport).DialTLSContext
	ctx, cancel := context.WithTimeout(context.Background(), stepWait)
	defer cancel()
	conn, err := dial(ctx, "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// dialTCP opens a TCP connection to addr that says nothing.
func dialTCP(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, stepWait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// closedByServer reports whether the server closed conn: a read ends with
// an error that is not the deadline.
func closedByServer(t *testing.T, conn net.Conn) bool {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(stepWait))
	buf := make([]byte, 512)
	for {
		if _, err := conn.Read(buf); err != nil {
			return !errors.Is(err, os.ErrDeadlineExceeded)
		}
	}
}

// failHandshake sends what is no TLS and waits until the server closed the
// connection.
func failHandshake(t *testing.T, addr string) {
	t.Helper()
	conn := dialTCP(t, addr)
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	if !closedByServer(t, conn) {
		t.Fatal("the failed handshake was not closed")
	}
}

// panickingLog is a Logger whose first Warnf panics; it passes on the
// entries after it.
type panickingLog struct {
	once    sync.Once
	entries chan string
}

func (*panickingLog) Debugf(string, ...any) {}
func (*panickingLog) Infof(string, ...any)  {}
func (*panickingLog) Errorf(string, ...any) {}
func (l *panickingLog) Warnf(format string, args ...any) {
	first := false
	l.once.Do(func() { first = true })
	if first {
		panic("the Logger failed")
	}
	l.entries <- fmt.Sprintf(format, args...)
}

// C10: a Logger that panics on a handshake failure loses that entry; the
// listener goes on, logs the next failure and accepts the device.
func TestListenerLoggerFailureContained(t *testing.T) {
	c := newTestCerts(t)
	log := &panickingLog{entries: make(chan string, 4)}
	l, addr, accepted := listenWith(t, c, Options{Logger: log, HandshakeTimeout: stepWait})
	failHandshake(t, addr)
	failHandshake(t, addr)
	if e := receive(t, log.entries, "logged handshake failure"); !strings.Contains(e, "TLS handshake error from 127.0.0.1:") {
		t.Errorf("logged %q", e)
	}
	if failed, _, _ := laneOf(l); failed != 1 {
		t.Errorf("counted %d failed Logger calls", failed)
	}
	dialDevice(t, c, addr)
	_ = receive(t, accepted, "accepted device").Close()
}

// blockingLog is a Logger whose Warnf passes on its entry and returns once
// release is closed.
type blockingLog struct {
	entered chan string
	release chan struct{}
}

func (*blockingLog) Debugf(string, ...any) {}
func (*blockingLog) Infof(string, ...any)  {}
func (*blockingLog) Errorf(string, ...any) {}
func (l *blockingLog) Warnf(format string, args ...any) {
	select {
	case l.entered <- fmt.Sprintf(format, args...):
	default:
	}
	<-l.release
}

// C5, C1, C11: the listener holds at most maxPending connections before
// Accept; one more is closed at once and counted. A Logger that blocks
// holds no connection and no place: the places of failed handshakes are
// released, and a device is accepted, while it blocks. Close returns
// within logCloseWait; the one goroutine left is the abandoned call of the
// Logger, counted, which ends when the Logger returns; no goroutine of the
// listener itself is left.
func TestListenerPendingHandshakeBound(t *testing.T) {
	savedMax, savedWait := maxPending, logCloseWait
	maxPending, logCloseWait = 4, 50*time.Millisecond
	released := make(chan struct{}, 64)
	testHookReleased = func() { released <- struct{}{} }
	defer func() { maxPending, logCloseWait, testHookReleased = savedMax, savedWait, nil }()

	c := newTestCerts(t)
	log := &blockingLog{entered: make(chan string, 1), release: make(chan struct{})}
	defer func() {
		select {
		case <-log.release:
		default:
			close(log.release)
		}
	}()
	l, addr, accepted := listenWith(t, c, Options{Logger: log, HandshakeTimeout: time.Minute})

	// Four peers that say nothing hold the four places; the listener
	// accepts in order, so the fifth finds none and is closed.
	var silent []net.Conn
	for range 4 {
		silent = append(silent, dialTCP(t, addr))
	}
	if !closedByServer(t, dialTCP(t, addr)) {
		t.Fatal("the connection over the bound was not closed")
	}
	if n := refusedOf(l); n != 1 {
		t.Errorf("refused %d", n)
	}
	if e := receive(t, log.entered, "refusal entry"); !strings.Contains(e, "refused a connection from 127.0.0.1:") {
		t.Errorf("logged %q", e)
	}

	// The Logger now blocks. The silent peers go away: their handshakes
	// fail, and their places are released all the same.
	for _, conn := range silent {
		_ = conn.Close()
	}
	for range 4 {
		receive(t, released, "released place")
	}
	for _, g := range workersOf(l) {
		if strings.Contains(g, "(*blockingLog).Warnf") {
			t.Errorf("a goroutine of the listener waits for the Logger:\n%s", g)
		}
	}
	dialDevice(t, c, addr)
	_ = receive(t, accepted, "accepted device").Close()

	// Close returns, with the Logger still blocked.
	closed := make(chan error, 1)
	go func() { closed <- l.Close() }()
	if err := receive(t, closed, "return of Close"); err != nil {
		t.Errorf("Close: %v", err)
	}
	_, abandoned, done := laneOf(l)
	if abandoned != 1 {
		t.Errorf("abandoned %d", abandoned)
	}
	if g := workersOf(l); len(g) != 0 {
		t.Errorf("goroutines of the listener after Close:\n%s", strings.Join(g, "\n\n"))
	}
	if g := loggerOf(l); len(g) != 1 || !strings.Contains(g[0], "(*blockingLog).Warnf") {
		t.Errorf("the goroutine of the Logger after Close:\n%s", strings.Join(g, "\n\n"))
	}
	close(log.release)
	receive(t, done, "end of the Logger's goroutine")
}

// C1, C6 (control): without a Logger, failed handshakes leave no goroutine
// and hold no place, and Close returns at once; a new listener has its own
// places.
func TestListenerFailedHandshakesWithoutLogger(t *testing.T) {
	savedMax := maxPending
	maxPending = 2
	released := make(chan struct{}, 64)
	testHookReleased = func() { released <- struct{}{} }
	defer func() { maxPending, testHookReleased = savedMax, nil }()
	c := newTestCerts(t)
	for range 2 {
		l, addr, _ := listenWith(t, c, Options{HandshakeTimeout: stepWait})
		for range 8 {
			failHandshake(t, addr)
			receive(t, released, "released place")
		}
		if n := refusedOf(l); n != 0 {
			t.Errorf("refused %d", n)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		if g := workersOf(l); len(g) != 0 {
			t.Errorf("goroutines of the listener after Close:\n%s", strings.Join(g, "\n\n"))
		}
	}
}

// lineLog is a Logger that keeps its Warn entries; its Warnf waits for
// gate when gate is set, and calls runtime.Goexit for an entry "goexit".
type lineLog struct {
	mu    sync.Mutex
	lines []string
	gate  chan struct{}
}

func (*lineLog) Debugf(string, ...any) {}
func (*lineLog) Infof(string, ...any)  {}
func (*lineLog) Errorf(string, ...any) {}
func (l *lineLog) Warnf(format string, args ...any) {
	if l.gate != nil {
		<-l.gate
	}
	if format == "goexit" {
		runtime.Goexit()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *lineLog) got() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// The lane never waits: entries that find it full are dropped, counted,
// and their number logged after the next entry.
func TestLogLaneDrops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &lineLog{gate: make(chan struct{})}
		q := newLogLane(log)
		q.warnf("first")
		synctest.Wait() // the lane waits in the Logger with "first"
		for i := range logLaneSize + 3 {
			q.warnf("entry %d", i)
		}
		if n := q.dropped.Load(); n != 3 {
			t.Errorf("dropped %d", n)
		}
		close(log.gate)
		q.close()
		got := log.got()
		if len(got) != logLaneSize+2 || got[0] != "first" || got[1] != "3 entries were not logged: the Logger did not keep up" ||
			got[2] != "entry 0" || got[len(got)-1] != fmt.Sprintf("entry %d", logLaneSize-1) {
			t.Errorf("logged %d entries: %q ... %q", len(got), got[:min(3, len(got))], got[len(got)-1])
		}
		if n := q.abandoned.Load(); n != 0 {
			t.Errorf("abandoned %d", n)
		}
	})
}

// A Logger that calls runtime.Goexit loses its entry; the lane goes on, on
// a new goroutine, and counts it.
func TestLogLaneGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &lineLog{}
		q := newLogLane(log)
		q.warnf("goexit")
		q.warnf("after")
		q.close()
		if got := log.got(); len(got) != 1 || got[0] != "after" {
			t.Errorf("logged %q", got)
		}
		if n := q.failed.Load(); n != 1 {
			t.Errorf("failed %d", n)
		}
	})
}

// close waits for a Logger that blocks for logCloseWait, then abandons it
// and counts that; the goroutine ends when the Logger returns. A nil lane
// logs and waits for nothing.
func TestLogLaneCloseAbandons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &lineLog{gate: make(chan struct{})}
		q := newLogLane(log)
		q.warnf("blocked")
		start := time.Now()
		q.close()
		if d := time.Since(start); d != logCloseWait {
			t.Errorf("close waited %v", d)
		}
		if n := q.abandoned.Load(); n != 1 {
			t.Errorf("abandoned %d", n)
		}
		q.close() // again: waits again, at most as long
		close(log.gate)
		<-q.done
		if got := log.got(); len(got) != 1 {
			t.Errorf("logged %q", got)
		}
	})
	var none *logLane
	none.warnf("nothing")
	none.close()
}
