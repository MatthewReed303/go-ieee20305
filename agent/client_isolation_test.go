// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/client"
	"github.com/otfabric/go-ieee20305/schedule"
)

// heldClientMetrics holds every OnRequest of the client, once armed.
type heldClientMetrics struct {
	client.NopMetrics
	g     *gate
	armed chan struct{}
}

func (m *heldClientMetrics) OnRequest(string, string) {
	select {
	case <-m.armed:
		m.g.hold()
	default:
	}
}

// C1. The Metrics of the agent's Client, held: Run's polls go on, and a
// new event reaches its handler. Before v0.18.0 the client called them
// on the goroutine of the request, the poll loop, which stopped.
func TestPollsGoOnWhileTheClientMetricsBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeDocs()
		g := newGate()
		m := &heldClientMetrics{g: g, armed: make(chan struct{})}
		c, err := client.New(client.Config{Server: "https://fake.example", HTTPClient: &http.Client{Transport: fakeTransport{f}}, Metrics: m})
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 16)
		a := newBubbleAgent(t, f, Config{PollRate: time.Second, Client: c,
			OnDERControl: func(_ context.Context, tr schedule.Transition) error {
				if tr.Received() {
					got <- tr.Event.MRID
				}
				return nil
			}})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		close(m.armed)
		polls := f.count("GET /edev/1/fsa")
		f.set("/derp/1/derc", derControls(derControl("B1", "")))
		time.Sleep(10 * time.Second)
		synctest.Wait()
		n := f.count("GET /edev/1/fsa") - polls
		b1 := len(got) > 0 && <-got == "B1"
		close(g.open)
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("Run: %v, want the end of its context", err)
		}
		a.Close()
		synctest.Wait()
		if n < 5 || !b1 {
			t.Fatalf("the client's Metrics held: %d polls in 10s (PollRate 1s); B1 reached its handler: %v", n, b1)
		}
	})
}
