// SPDX-License-Identifier: MIT

package tlsccm_test

import (
	"crypto/tls"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-ieee20305/tlsccm"
)

// headerWait is how long a headerConn waits for its header.
const headerWait = 2 * time.Second

// headerConn is a connection whose RemoteAddr, and first Read, read a
// header line "FROM <ip>\n" first, for headerWait at most, as the
// connections of some inner listeners do.
type headerConn struct {
	net.Conn
	once   sync.Once
	remote net.Addr
}

func (c *headerConn) header() {
	c.once.Do(func() {
		c.remote = c.Conn.RemoteAddr()
		_ = c.SetReadDeadline(time.Now().Add(headerWait))
		defer func() { _ = c.SetReadDeadline(time.Time{}) }()
		var line []byte
		b := make([]byte, 1)
		for {
			if _, err := c.Conn.Read(b); err != nil {
				return
			}
			if b[0] == '\n' {
				break
			}
			line = append(line, b[0])
		}
		if f := strings.Fields(string(line)); len(f) == 2 && f[0] == "FROM" {
			c.remote = &net.TCPAddr{IP: net.ParseIP(f[1]), Port: 40000}
		}
	})
}

func (c *headerConn) RemoteAddr() net.Addr       { c.header(); return c.remote }
func (c *headerConn) Read(p []byte) (int, error) { c.header(); return c.Conn.Read(p) }

// pipes is an inner listener of the server ends of pipes, as headerConns.
type pipes struct {
	conns  chan net.Conn
	once   sync.Once
	closed chan struct{}
}

func (p *pipes) Accept() (net.Conn, error) {
	select {
	case c := <-p.conns:
		return &headerConn{Conn: c}, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}

func (p *pipes) Close() error {
	p.once.Do(func() { close(p.closed) })
	return nil
}

func (p *pipes) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443} }

// dial returns the client end of a new pipe to p.
func (p *pipes) dial() net.Conn {
	server, client := net.Pipe()
	p.conns <- server
	return client
}

// C1. The RemoteAddr of each connection runs on the connection's own
// goroutine: a connection whose RemoteAddr returns at once is handshaken
// at once, whatever the RemoteAddr of the connections before it does (here
// it waits headerWait for a header). In a testing/synctest bubble; the
// client speaks crypto/tls, without CCM_8, and any answer of the server
// shows that its handshake ran.
func TestAddressesAreTakenOnTheirConnections(t *testing.T) {
	for _, tc := range []struct {
		name   string
		silent int
	}{{"one before", 1}, {"three before", 3}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newPKI(t)
				inner := &pipes{conns: make(chan net.Conn, 8), closed: make(chan struct{})}
				l, err := tlsccm.NewListener(inner, p.server, p.roots, tlsccm.Options{})
				if err != nil {
					t.Fatal(err)
				}
				var clients []net.Conn
				for range tc.silent {
					clients = append(clients, inner.dial())
				}
				synctest.Wait()
				begin := time.Now()
				raw := inner.dial()
				clients = append(clients, raw)
				answered := make(chan time.Duration, 1)
				go func() {
					_, _ = raw.Write([]byte("FROM 192.0.2.2\n"))
					_ = tls.Client(raw, &tls.Config{InsecureSkipVerify: true}).Handshake()
					answered <- time.Since(begin)
				}()
				if d := <-answered; d != 0 {
					t.Errorf("a connection whose RemoteAddr returns at once was answered after %v, with %d before it in RemoteAddr (header wait %v)", d, tc.silent, headerWait)
				}
				for _, c := range clients {
					_ = c.Close()
				}
				if err := l.Close(); err != nil {
					t.Errorf("Close = %v", err)
				}
			})
		})
	}
}
