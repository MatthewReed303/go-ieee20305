// SPDX-License-Identifier: MIT

package clocks

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestOffset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o Offset
		if d := time.Until(o.Now()); d != 0 {
			t.Fatalf("zero Offset is %v off", d)
		}
		o.Set(time.Now().Add(-time.Hour))
		time.Sleep(time.Minute)
		if d := time.Since(o.Now()); d != time.Hour {
			t.Fatalf("Offset set an hour back is %v behind a minute later", d)
		}
		fired := make(chan struct{})
		o.AfterFunc(time.Second, func() { close(fired) })
		time.Sleep(time.Second)
		<-fired
	})
}
