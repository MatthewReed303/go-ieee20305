# go-ieee20305/tlsccm Releases

Releases of the module `github.com/otfabric/go-ieee20305/tlsccm`, tagged
`tlsccm/vX.Y.Z` with the `Release` workflow (input `module: tlsccm`). The
section of the version below, up to the `---` that ends it, is the
release's notes. The notes of tlsccm v0.1.0 to v0.4.1 are in the sections
of the go-ieee20305 releases they came with ([../RELEASE.md](../RELEASE.md)).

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
