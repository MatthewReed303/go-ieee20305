// SPDX-License-Identifier: MIT

package tlsccm

import (
	"fmt"
	"net"
	"runtime"
	"strings"
)

// refusedOf returns the connections a listener of NewListener closed at
// its bound.
func refusedOf(nl net.Listener) uint64 { return nl.(*listener).refused.Load() }

// refusedSourceOf returns the connections a listener of NewListener closed
// at the share of their source.
func refusedSourceOf(nl net.Listener) uint64 { return nl.(*listener).refusedSource.Load() }

// sourcesOf returns the places each source holds in a listener of
// NewListener.
func sourcesOf(nl net.Listener) map[string]int {
	l := nl.(*listener)
	l.sourceMu.Lock()
	defer l.sourceMu.Unlock()
	out := make(map[string]int, len(l.sources))
	for p, n := range l.sources {
		out[p.String()] = n
	}
	return out
}

// laneOf returns, for a listener of NewListener with a Logger, the calls of
// its Logger that did not return normally, the closes that abandoned one,
// and a channel closed when the goroutine of its Logger has ended.
func laneOf(nl net.Listener) (failed, abandoned uint64, done <-chan struct{}) {
	q := nl.(*listener).log
	return q.failed.Load(), q.abandoned.Load(), q.done
}

// workersOf returns the stacks of the goroutines of a listener of
// NewListener: its accept loop and its handshakes.
func workersOf(nl net.Listener) []string {
	l := nl.(*listener)
	return goroutinesWith(fmt.Sprintf("tlsccm.(*listener).acceptLoop(%p", l),
		fmt.Sprintf("tlsccm.(*listener).handshake(%p", l))
}

// loggerOf returns the stacks of the goroutines that call the Logger of a
// listener of NewListener.
func loggerOf(nl net.Listener) []string {
	return goroutinesWith(fmt.Sprintf("tlsccm.(*logLane).run(%p", nl.(*listener).log))
}

// goroutinesWith returns the stacks of the goroutines that have one of the
// frames.
func goroutinesWith(frames ...string) []string {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, f := range frames {
			if strings.Contains(g, f) {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

// failedOf returns the calls of a method of a connection that a listener
// of NewListener counted as failed: a panic, or runtime.Goexit.
func failedOf(nl net.Listener) uint64 { return nl.(*listener).failed.Load() }
