# Limitations

What go-ieee20305 does not do, and what has not been verified. Function sets
and their test evidence are in [docs/FEATURES.md](docs/FEATURES.md), decisions
and verification in [INTEROPERABILITY.md](INTEROPERABILITY.md).

## Scope not implemented

- The server keeps its resources in memory unless a `Store` is given; there is
  no database adapter in this module. It keeps no history beyond its `Store`:
  ended events are pruned from its scheduler (not from the store) after
  `EventRetention`, and capped lists drop each device's oldest items.

## Decisions and facts

- `server.Config.Authorizer` is asked once per request, about its target:
  for a GET of a list, about the list. The items of a list are filtered by
  the server's own access control (what is shared with the client and
  what it owns), not asked of the Authorizer one by one; to hide an item,
  refuse the list or keep the item out of what the device may read.
- What the operator does through `Admin`, and a `Store` itself, are not
  asked: they are the application's own.
- `Config.Hooks` replace the server's handling of a request, and its
  built-in checks of writes; a hook decides for itself. The Authorizer is
  asked before any hook, and a hook cannot be asked to restrict further.
- Admission of a TLS connection is the application's `tls.Config`
  (`security.ServerTLSConfig`): a handshake that fails never reaches the
  server, and is reported by net/http (`http.Server.ErrorLog`), not by
  this library.
- The facts carry no connection key: net/http does not give one. Join a
  request to its connection with `http.Server.ConnContext` and the
  request's `RemoteAddr`.
- The CCM_8 listener of `tlsccm` holds at most 1024 connections in their
  handshake or waiting for `Accept`, and at most
  `tlsccm.Options.MaxPendingPerSource` (64) of one source: an IPv4
  address, or the /64 prefix of an IPv6 address. The residual is bounded:
  it takes 16 sources (16 IPv4 addresses, or 16 IPv6 /64s) whose
  connections say nothing to hold every place, each for
  `HandshakeTimeout` (10 s) at most; a host with more /64s than that (an
  IPv6 /56 or /48) can do so. Raising `MaxPendingPerSource` lowers the
  number of sources it takes.
- The notification workers are shared by owner: an aggregator with every
  device it manages, a device no aggregator manages, or the operator,
  each with at most `Config.NotificationWorkersPerOwner` (an eighth of
  `NotificationWorkers`). The residual is bounded: it takes 8 owners whose
  listeners do not answer to hold every worker, each attempt for one
  minute at most. With `AggregatorFirstClaim`, the devices an aggregator
  registers share its owner; with `InBandRegistration`, every certificate
  the client CAs issue is an owner of its own, so the number of owners is
  only as bounded as the TLS trust configuration.
- With `AggregatorFirstClaim`, an aggregator registers at most
  `Config.MaxManagedDevices` (1000) devices the server was not given, and it and every device it manages
  own at most `Config.MaxDeviceResources` together. The residual is
  bounded: each aggregator, a certificate the operator gave
  `RoleAggregator`, holds one budget, as a device does. The server keeps
  in its store a record of whether an aggregator manages each device it
  creates an EndDevice for, so both bounds hold across restarts with a
  persistent store. A device found in the store without a record (stored
  by v0.10.0 or before) creates no resources and is sent no notifications
  until the operator provisions it or it posts its EndDevice itself.
- The delivery of notifications is reported in aggregate
  (`server.NotificationMetrics`, by resource), not as a fact per
  notification.

## Verification

- Tested against Envoy, GridAPPS-D (server and client), py20305 and EPRI, through
  [ieee20305-interop](https://github.com/otfabric/ieee20305-interop) v0.4.5.
  The matrix per feature is in [docs/FEATURES.md](docs/FEATURES.md).
- Not verified across implementations:
  - Prepayment, billing and files: no other stack implements them, so they are
    tested end to end between this module's own client and server only.
  - DNS-SD: the containers run on Docker networks without multicast, so interop
    reaches servers by URL. `discovery` is tested against an in-memory network
    and this module's own peer.
- Not tested against certified test equipment (such as the SunSpec or UL
  harnesses) or field devices.
- Certification: none. IEEE 2030.5 or CSIP certification has not been attempted.

## Known deviations

- The standard's cipher suite TLS_ECDHE_ECDSA_WITH_AES_128_CCM_8 is not in the
  core module, which offers the ECDHE-ECDSA AES-GCM suites on `crypto/tls`.
  CCM_8 needs the module `tlsccm`, on a copy of Go 1.22's `crypto/tls` (TLS 1.2
  only).
- DNS-SD uses the link-local mDNS groups (224.0.0.251, ff02::fb, port 5353).
  IEEE 2030.5 specifies xmDNS, whose site-local scope `discovery` does not join.
- DNS-SD takes packets from on-link sources only (a link-local address or an
  address of an interface's prefix, RFC 6762 section 11): on a host whose
  addresses are /32 or point-to-point, only link-local peers are heard.
  `Browse` caps cached TTLs at 75 minutes, and keeps the TXT keys the
  standard defines and at most 16 others, within 1300 bytes.
