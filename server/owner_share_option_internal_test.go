// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"net/url"
	"testing"

	ieee20305 "github.com/otfabric/go-ieee20305"
)

// NotificationWorkersPerOwner sets the share; at most NotificationWorkers;
// negative is ErrConfiguration.
func TestNotificationWorkersPerOwner(t *testing.T) {
	for _, tc := range []struct{ workers, per, want int }{{0, 0, 2}, {4, 0, 1}, {16, 6, 6}, {4, 9, 4}} {
		s, err := New(Config{NotificationWorkers: tc.workers, NotificationWorkersPerOwner: tc.per})
		if err != nil {
			t.Fatal(err)
		}
		if s.notifier.share != tc.want {
			t.Errorf("workers %d, per owner %d: a share of %d, want %d", tc.workers, tc.per, s.notifier.share, tc.want)
		}
		_ = s.Close()
	}
	if _, err := New(Config{NotificationWorkersPerOwner: -1}); !errors.Is(err, ieee20305.ErrConfiguration) {
		t.Errorf("a negative NotificationWorkersPerOwner: %v", err)
	}
}

// NotificationURIAllowed and NotificationURIAllowedContext are one
// decision: New refuses both.
func TestNotificationURIAllowedTwice(t *testing.T) {
	_, err := New(Config{
		NotificationURIAllowed:        func(*url.URL) bool { return true },
		NotificationURIAllowedContext: func(context.Context, *url.URL) bool { return true },
	})
	if !errors.Is(err, ieee20305.ErrConfiguration) {
		t.Errorf("New with both = %v, want ErrConfiguration", err)
	}
}
