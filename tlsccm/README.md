# tlsccm

The cipher suite IEEE 2030.5 requires, TLS_ECDHE_ECDSA_WITH_AES_128_CCM_8, for
the clients and servers of [go-ieee20305](../README.md). Go's `crypto/tls` does
not implement it ([golang/go#27484](https://github.com/golang/go/issues/27484)),
so this module carries a copy of `crypto/tls` with CCM_8 added
(`internal/gotls`), and is a module of its own: the library itself has no
dependencies.

```go
// A client
hc := tlsccm.NewHTTPClient(deviceCert, serverCAs, tlsccm.Options{})
c, err := client.New(client.Config{Server: "https://utility.example:8443", HTTPClient: hc})

// A server
srv, err := server.New(server.Config{PeerCertificates: tlsccm.PeerCertificates})
inner, err := net.Listen("tcp", ":8443")
hs := &http.Server{Handler: srv}
tlsccm.ConfigureServer(hs)
l, err := tlsccm.NewListener(inner, serverCert, deviceCAs, tlsccm.Options{})
err = hs.Serve(l)
```

Connections are TLS 1.2 on P-256 with CCM_8 only; `Options.AllowGCM` also
offers TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 for peers without CCM_8, such as
clients on `crypto/tls`. Certificates are verified by the library's `security`
package, which accepts the HardwareModuleName names of IEEE 2030.5
certificates.
Handshake signatures use SHA-256 or stronger (ECDSA P-256 with SHA-256 for
IEEE 2030.5 certificates): as in Go 1.25 and RFC 9155, SHA-1 signatures are
not used and a peer must send `signature_algorithms`. The client refuses a
server that picks a curve other than P-256.

Handshakes are bounded by `Options.HandshakeTimeout` (10 s), and their
failures go to `Options.Logger` at Warn. The listener holds at most 1024
connections before `Accept` returns them, in their handshake or waiting for
`Accept`, and at most `Options.MaxPendingPerSource` (64) of them from one
source, so that it takes 16 sources to hold every place. A source is an
IPv4 address, or the /64 prefix of an IPv6 address (one IPv6 host commonly
has a whole /64; an IPv4 address mapped into IPv6 counts as the IPv4
address). Raise `MaxPendingPerSource` for clients behind one address (a
NAT, a proxy) that open more connections at once.

The goroutine that accepts calls no method of a connection. Each connection
given a place has a goroutine of its own, which calls its `RemoteAddr`,
then takes the share of its source, then runs the handshake. A connection
over the share is closed there, and one over the 1024 on one of at most 64
goroutines that close refused connections; both are logged. A connection
holds its place for `HandshakeTimeout` at most, its `RemoteAddr` included:
the handshake runs no code of the application but the methods of the
connection (certificates are verified by `security`), and the timeout
closes the connection whatever the peer does. A panic in a method of a
connection, or `runtime.Goexit` in one, ends that connection only, and is
logged. The `Logger` is called on a goroutine of the listener's own, after
the connection is closed: no connection waits for it. When it does not keep
up, an entry that finds 64 waiting is dropped, and the number dropped is
logged after the next entry; an entry whose call panics is lost.

`Close` closes the inner listener and the connections in their handshake,
and waits at most a second for them and the listener's goroutines, then at
most a second for a call of the `Logger` in progress. When the inner
listener's `Accept` or `Close`, a method of a connection (`RemoteAddr`, a
read, write or `Close`), or the `Logger` does not return, `Close` returns an error matching
`ieee20305.ErrTimeout` (the `Logger` alone: no error), and
`tlsccm.AbandonedCallbacks(l)` counts the goroutines still in that code
until they return. No goroutine of the listener waits for them.

## The copy of crypto/tls

`internal/gotls` is `crypto/tls` of Go 1.22.0 with the CCM_8 cipher suite, and
`internal/ccm` the AES-CCM of Pion. Only tlsccm can use them, always with
TLS 1.2, P-256, no session resumption and verification by `security`.

The copy is kept byte for byte as upstream, except for what
[internal/gotls/UPSTREAM.md](internal/gotls/UPSTREAM.md) records, so that it
can be checked and fixed:

```sh
go run ./internal/upstream -diff    # the copy against crypto/tls of go1.22.0
go run ./internal/upstream -vulns   # crypto/tls vulnerabilities since, reviewed or not
```

Every `crypto/tls` vulnerability Go publishes after Go 1.22.0 is reviewed in
[internal/gotls/SECURITY.md](internal/gotls/SECURITY.md): whether the settings
of tlsccm reach it, and the fix ported when they do. A weekly workflow opens
an issue for one not yet reviewed.

The module requires a tagged release of go-ieee20305 (`go.mod`, no
`replace`), so its tests run against that release, not against the
repository's working tree; a change to tlsccm that needs new library code
lands after that library release. It is released on its own, as
`tlsccm/vX.Y.Z`, with the notes in [RELEASE.md](RELEASE.md).

The module needs Go 1.26.8 or later. See
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for the licenses of the copies
(Go, Battelle Memorial Institute, Pion).
