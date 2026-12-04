# go-ieee20305/tlsccm Releases

Releases of the module `github.com/otfabric/go-ieee20305/tlsccm`, tagged
`tlsccm/vX.Y.Z` with the `Release` workflow (input `module: tlsccm`). The
section of the version below, up to the `---` that ends it, is the
release's notes. The notes of tlsccm v0.1.0 to v0.4.1 are in the sections
of the go-ieee20305 releases they came with ([../RELEASE.md](../RELEASE.md)).

## v0.6.0

**Date:** 2026-12-04
**Previous release:** v0.5.0

Requires **Go 1.26.8+**, [go-ieee20305 v0.10.0](../RELEASE.md#v0100), `golang.org/x/crypto` v0.58.0. `Close` of the listener no longer waits for code of the application without a bound, and leaves only the goroutines still in that code, counted (otfabric/engineering policy 1.9, CONC-R01 and CONC-R02, row C11 of the callback isolation tests). One addition to the API (gorelease against v0.5.0: compatible); six behaviours change, under Breaking.

### Breaking

- **`Close` returns after at most a second when the inner listener or a connection does not return.** Before, `Close` waited for the listener's goroutines without a bound: an inner `Accept` that its `Close` does not end, an inner `Close` that does not return, or a connection in its handshake whose `Read` its `Close` does not end held `Close`, and the goroutine that called it, for as long. `Close` now closes the inner listener and the connections in their handshake on a goroutine of its own, waits at most a second for that and for the listener's goroutines, and then returns an error matching `ieee20305.ErrTimeout`. The goroutines still in that code are counted by `AbandonedCallbacks` and end when it returns; no goroutine of the listener waits for them. The wait for a call of the `Logger` (a second at most, no error) is as before. A listener on a `net.Listener` of package `net` is not affected.
- **A panic in the inner listener's `Close` is an error of `Close`.** It matches the error the callback isolation of go-ieee20305 reports (`net.Listener.Close` and the value); before, it went up the stack of the caller of `Close`. A `Close` that ends its goroutine (`runtime.Goexit`) is an error too.
- **A second `Close` returns an error matching `net.ErrClosed` at once.** Before, it closed the inner listener again, returned its error and waited again.
- **`Accept` after `Close` returns `net.ErrClosed` at once**, also while the inner `Accept` has not returned. Before, it returned once the accept loop had ended, which `Close` waited for.
- **The handshake timeout is a timer that closes the connection**, instead of a context of the handshake. The handshake runs without a context, so that no goroutine of the TLS copy waits for the `Close` of a connection. The failure is logged as `TLS handshake error from <address>: no handshake within <timeout>`, where it was `context deadline exceeded`. `Close` closes the connections in their handshake, as the end of the context did. A handshake that returns as its timer fires has failed, whatever it returned: its connection is closed and never reaches `Accept`. A timer stopped before it fires never closes its connection. The bound of 1024 connections and the share of a source are unchanged: each handshake holds its place, and its timer, until it ends.
- **A panic in a connection during its handshake fails that handshake** and is logged at Warn with the other handshake failures (`TLS handshake error from <address>: net.Conn: …`). Before, it ended the process. A connection that ends the goroutine of its handshake (`runtime.Goexit`) is closed, and its place released.

### Added

- `AbandonedCallbacks(l net.Listener) int`: for a listener of `NewListener` that was closed, the goroutines still in code of the application (the inner listener's `Accept` or `Close`, a connection's read, write or `Close`, a call of the `Logger`); 0 before `Close` and for another listener.

### Tests

- `lastout_internal_test.go` (`testing/synctest`; an inner listener and connections that hold their calls): `TestCloseWithHeldApplicationCode` (C11: the inner `Accept`, the inner `Close`, a handshake's `Read`, its `Close` by the timer and by `Close`, and the `Logger`. `Close` returns at its bound; after it, the goroutines started by the test are exactly the held ones, each in the held code, and none once it returns; `AbandonedCallbacks` counts them); `TestAnInnerCloseThatFails` (C10: a panic and `runtime.Goexit` in the inner `Close`; a second `Close`); `TestConnectionsAcceptedAsCloseBegins` (a connection accepted after `Close`, and one whose handshake starts after it, are closed without a handshake); `TestAHandshakeAndItsTimer` (a handshake that returns as its timer fires, and one whose timer is stopped first: the first is closed and never accepted, the second is accepted and never closed by its timer); `TestStalledPeersAndTheirTimers` (C5, C6: peers that send nothing hold their places and timers within the bound; one more is closed at once; the timers close them at the timeout and are released); `TestAConnectionThatFailsInItsHandshake` (C10: a panic and `runtime.Goexit` in a connection's `Read`); `TestAHandshakenConnectionAtClose`. The verification of the client's certificate (`serverConfig`) is unchanged; `TestListenerHandshakes` refuses a device of another CA. On v0.5.0, `TestCloseWithHeldApplicationCode` deadlocks in `Close`; with the handshake context of v0.5.0 it finds a goroutine of the TLS copy in a connection's `Close` that nothing counts.

---

## v0.5.0

**Date:** 2026-12-04
**Previous release:** v0.4.1

Requires **Go 1.26.8+**, [go-ieee20305 v0.10.0](../RELEASE.md#v0100) (a tagged release, no longer the repository's working tree through a `replace`), `golang.org/x/crypto` v0.58.0. The listener gives each source a share of the connections it holds in their opening (otfabric/engineering policy 1.8, CONC-R02). One addition to the API (gorelease against v0.4.1: compatible); one behaviour changes, under Breaking.

Closes GHSA-f5jv-2ghv-r823: one source could hold every place of the listener for connections in their opening, so that the connections of other clients were closed at once. A source now holds at most a sixteenth of the places, IPv6 addresses grouped by their /64, and a connection holds its place for `HandshakeTimeout` at most.

### Breaking

- **The connections of one source have a share of the places.** Of the 1024 connections the listener holds before `Accept` returns them (in their handshake, or handshaken and waiting for `Accept`), at most `Options.MaxPendingPerSource` (64 by default, a sixteenth) are from one source: an IPv4 address, or the /64 prefix of an IPv6 address, since one IPv6 host commonly has a whole /64. An IPv4 address mapped into IPv6 counts as the IPv4 address. A connection over the share is closed as soon as it is accepted and logged at Warn ("refused a connection from … connections from <source> are in their handshake or waiting for Accept"), as one over the bound of 1024 is. Before, one source could hold all 1024, and every other client was closed at once until those connections ended. It now takes 16 sources to hold every place.

  Who notices: a server whose clients reach it through one address (a NAT, a proxy) and open more than 64 connections within one handshake time. It sets a larger share:

  ```go
  l, err := tlsccm.NewListener(inner, serverCert, deviceCAs, tlsccm.Options{MaxPendingPerSource: 256})
  ```

  The servers of ieee20305ctl and of the ieee20305-interop adapter call `NewListener` with neither field set and need no code change.

### Added

- `Options.MaxPendingPerSource`: the share of one source; 64 when zero, `ErrConfiguration` when negative, at most 1024.

### Changed

- The module requires go-ieee20305 v0.10.0, a tagged release, instead of the repository's working tree (`replace ../`, with v0.5.4 as the nominal requirement). Its tests and its API check run against that release.
- The comments of `NewListener` and the README state how long a connection holds its place: in its handshake, `Options.HandshakeTimeout` at most (10 s by default). The handshake runs no code of the application (certificates are verified by package `security`), and the timeout closes the connection, whatever the peer sends or does not send. This was already so; it is now documented and tested.

### Tests

- `source_internal_test.go` (the test gives its peers several addresses, IPv4 and IPv6, on loopback): `TestListenerOneAddressLeavesPlacesForOthers` (C5: 1024 connections from one address that send nothing; a device of another address completes its handshake and is accepted); `TestListenerOneSourceCappedAtItsShare` (C5: 64 connections of an IPv4 address, in both its forms, and of three addresses of one /64; one more of each is closed at once); `TestListenerSixteenSourcesFillThePlaces` (C5: 16 sources, IPv4 addresses and IPv6 /64s, each holding its share, fill the 1024 places; a device of a 17th source finds none). All three fail on tlsccm v0.4.1.
- `share_internal_test.go`: `TestSourceOf` (IPv4 addresses are sources of their own, IPv6 addresses share their /64, mapped and zoned addresses); `TestListenerShareOfASource` (C5: refusals counted and logged; devices of other sources accepted while the shares are taken; no place held after `Close`); `TestListenerBoundBeforeShare` (C5: the bound of the listener counted before the share); `TestListenerShareReleasedAtHandshakeTimeout` (C6: connections that send nothing hold their source's share for `HandshakeTimeout` at most, then a device of that source is accepted); `TestListenerShareOption`.

---
