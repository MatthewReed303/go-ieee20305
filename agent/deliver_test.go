// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/leakcheck"
)

// goexitOnceLogger ends the goroutine of its first record, and keeps the
// others.
type goexitOnceLogger struct {
	once sync.Once
	entries
}

func (l *goexitOnceLogger) exitOnce() {
	exit := false
	l.once.Do(func() { exit = true })
	if exit {
		runtime.Goexit()
	}
}

func (l *goexitOnceLogger) Infof(f string, a ...any)  { l.exitOnce() }
func (l *goexitOnceLogger) Warnf(f string, a ...any)  { l.exitOnce(); l.entries.Warnf(f, a...) }
func (l *goexitOnceLogger) Errorf(f string, a ...any) { l.exitOnce(); l.entries.Errorf(f, a...) }

// C10. A Logger that ends its goroutine loses that record; the agent
// reports it on the observation goroutine that takes over, and logs on.
func TestLoggerGoexitIsReported(t *testing.T) {
	leakcheck.Check(t)
	f := newFake(t)
	log := &goexitOnceLogger{}
	a := newTestAgent(t, f, Config{Logger: log})
	a.log.Infof("lost")
	waitFor(t, "the report of the Goexit", func() bool {
		log.mu.Lock()
		defer log.mu.Unlock()
		return len(log.errors) == 1 && strings.Contains(log.errors[0], "runtime.Goexit")
	})
	a.log.Warnf("kept")
	waitFor(t, "the next record", func() bool {
		log.mu.Lock()
		defer log.mu.Unlock()
		return len(log.warns) == 1 && log.warns[0] == "kept"
	})
}

// C10. OnAssignments that ends its goroutine fails its poll with an error
// that names it; the delivery goes on, and the next poll succeeds.
func TestPollCallbackGoexit(t *testing.T) {
	leakcheck.Check(t)
	f := newFake(t)
	var calls atomic.Int32
	a := newTestAgent(t, f, Config{OnAssignments: func(context.Context, []*ieee20305.FunctionSetAssignments) error {
		if calls.Add(1) == 1 {
			runtime.Goexit()
		}
		return nil
	}})
	if err := a.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "Config.OnAssignments") || !strings.Contains(err.Error(), "runtime.Goexit") {
		t.Fatalf("Start = %v, want the Goexit of Config.OnAssignments", err)
	}
	if err := a.Start(context.Background()); err != nil {
		t.Fatalf("Start again: %v", err)
	}
	if n := calls.Load(); n != 2 {
		t.Errorf("%d calls, want 2", n)
	}
}

// A poll that gave up waiting for OnAssignments leaves its error to the
// log; a poll after Close delivers nothing.
func TestLateErrorIsLoggedAndClosedDelivers(t *testing.T) {
	leakcheck.Check(t)
	defer func(d time.Duration) { pollCallbackWait = d }(pollCallbackWait)
	pollCallbackWait = time.Millisecond
	f := newFake(t)
	log := &entries{}
	open := make(chan struct{})
	a := newTestAgent(t, f, Config{Logger: log, OnAssignments: func(context.Context, []*ieee20305.FunctionSetAssignments) error {
		<-open
		return errors.New("assignments refused")
	}})
	if err := a.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v, want nil: the poll does not wait for OnAssignments", err)
	}
	close(open)
	waitFor(t, "the late error in the log", func() bool {
		log.mu.Lock()
		defer log.mu.Unlock()
		for _, w := range log.warns {
			if strings.Contains(w, "Config.OnAssignments: assignments refused") {
				return true
			}
		}
		return false
	})
	a.Close()
	if err := a.deliverAssignments(context.Background(), nil); !errors.Is(err, ieee20305.ErrClosed) {
		t.Errorf("a delivery after Close: %v, want ErrClosed", err)
	}
}

// A File queued behind a held OnFile that the server no longer lists is
// not delivered.
func TestQueuedFileNoLongerListed(t *testing.T) {
	leakcheck.Check(t)
	defer func(d time.Duration) { pollCallbackWait = d }(pollCallbackWait)
	pollCallbackWait = time.Millisecond
	f := newFake(t)
	f.set("/file", fileList("/file/1", "/file/2"))
	open := make(chan struct{})
	var mu sync.Mutex
	var got []string
	a := newTestAgent(t, f, Config{OnFile: func(_ context.Context, file *ieee20305.File) error {
		mu.Lock()
		got = append(got, file.GetHref())
		first := len(got) == 1
		mu.Unlock()
		if first {
			<-open
		}
		return nil
	}})
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.set("/file", fileList("/file/1"))
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(open)
	waitFor(t, "OnFile of /file/1 returned", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return !a.fileCalls.busy
	})
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || got[0] != "/file/1" {
		t.Errorf("OnFile got %v, want /file/1 alone", got)
	}
}
