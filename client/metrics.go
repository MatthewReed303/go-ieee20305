// SPDX-License-Identifier: MIT

package client

import "time"

// Metrics receives the requests of a client, to count and time them: set
// it as Config.Metrics. Each method is called once per call of the client
// (a Get, a Post, ...), whatever its retries: OnRequest when it starts, and
// OnResponse or OnError when it ends, with its duration including retries.
// path is the path of the request, an href of the server; aggregate it
// (by WADL resource, say) before using it as a label.
//
// The methods are called on the client's observation goroutine, one at a
// time and in order, with the Logger: the call of the client queues them
// and does not wait. observeQueue (64) calls and records wait at most; one
// that finds them all waiting is dropped and counted
// (Client.DroppedObservations). A method may thus run after the call of
// the client returned. A method that does not return normally is stopped
// there, and the client logs that at Error level with the stack. Embed
// NopMetrics to implement only some. Before v0.18.0 the methods ran on the
// goroutine of the call, which waited for them.
type Metrics interface {
	OnRequest(method, path string)
	OnResponse(method, path string, status int, d time.Duration)
	OnError(method, path string, d time.Duration, err error)
}

// AttemptMetrics is a Metrics that is also told of each retry of a call:
// the attempt that failed (from 0), its error, and the wait before the
// next.
type AttemptMetrics interface {
	Metrics
	OnRetry(method, path string, attempt int, err error, wait time.Duration)
}

// NopMetrics implements Metrics and AttemptMetrics with methods that do
// nothing; embed it.
type NopMetrics struct{}

func (NopMetrics) OnRequest(string, string)                          {}
func (NopMetrics) OnResponse(string, string, int, time.Duration)     {}
func (NopMetrics) OnError(string, string, time.Duration, error)      {}
func (NopMetrics) OnRetry(string, string, int, error, time.Duration) {}

// MetricsExtensions are the optional interfaces of Metrics the client
// found on Config.Metrics, by type assertion.
type MetricsExtensions struct {
	Attempt bool // AttemptMetrics
}

// MetricsExtensions returns which optional interfaces of Metrics the
// Config.Metrics of c implements, and so which of their methods the client
// calls. A wrapper of a Metrics must implement (and forward) them itself:
// a struct that embeds the Metrics interface implements none.
func (c *Client) MetricsExtensions() MetricsExtensions {
	return c.extensions
}
