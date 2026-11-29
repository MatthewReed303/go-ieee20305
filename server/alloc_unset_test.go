// SPDX-License-Identifier: MIT

package server_test

import (
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/otfabric/go-ieee20305/server"
)

// unsetBudget are the allocations of ServeHTTP for a GET of /tm and of
// /dcap with nothing configured but the client certificate, measured with
// go1.26.10, go1.27.0 and go1.27.4 (darwin/arm64), without the race
// detector: the same as v0.8.0. No Authorizer, OnAuthorization or OnRequestDone, so the
// decision point and the facts of the requests cost nothing when unset.
var unsetBudget = map[string]float64{"/tm": 127, "/dcap": 100}

func TestServeHTTP_AllocationBudgetUnset(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	if v := runtime.Version(); !strings.HasPrefix(v, "go1.26") && !strings.HasPrefix(v, "go1.27") {
		t.Skipf("the budget is measured with go1.26 and go1.27; this is %s", v)
	}
	cert := testDevice(t, "dev")
	s, err := server.New(server.Config{PeerCertificates: func(*http.Request) ([]*x509.Certificate, error) {
		return []*x509.Certificate{cert}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	for path, budget := range unsetBudget {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		allocs := testing.AllocsPerRun(50, func() {
			s.ServeHTTP(httptest.NewRecorder(), r)
		})
		if allocs > budget {
			t.Errorf("GET %s: %v allocations, budget %v (%s)", path, allocs, budget, runtime.Version())
		}
		t.Logf("GET %s: %v allocations (%s)", path, allocs, runtime.Version())
	}
}
