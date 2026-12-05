// SPDX-License-Identifier: MIT

package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	ieee20305 "github.com/otfabric/go-ieee20305"
	"github.com/otfabric/go-ieee20305/internal/clamp"
	"github.com/otfabric/go-ieee20305/internal/track"
)

// Mirror creates the MirrorUsagePoint mup of the device in the server's
// MirrorUsagePointList, or updates the one of its mRID, and returns its
// href. The agent sets its deviceLFDI.
func (a *Agent) Mirror(ctx context.Context, mup *ieee20305.MirrorUsagePoint) (string, error) {
	dc := a.State().DeviceCapability
	if dc == nil {
		return "", ErrNotStarted
	}
	if dc.MirrorUsagePointListLink == nil {
		return "", fmt.Errorf("%w: the server has no MirrorUsagePointList", ieee20305.ErrProtocol)
	}
	mup.DeviceLFDI = ieee20305.HexBinary160(a.cfg.Identity.LFDI[:])
	href, err := a.c.Post(ctx, dc.MirrorUsagePointListLink.Href, mup)
	if err == nil && href == "" {
		err = fmt.Errorf("%w: the server sent no Location for the MirrorUsagePoint", ieee20305.ErrProtocol)
	}
	return href, err
}

// PostReadings posts MirrorMeterReadings to the MirrorUsagePoint at mup.
func (a *Agent) PostReadings(ctx context.Context, mup string, readings ...ieee20305.MirrorMeterReading) error {
	switch len(readings) {
	case 0:
		return nil
	case 1:
		_, err := a.c.Post(ctx, mup, &readings[0])
		return err
	}
	l := &ieee20305.MirrorMeterReadingList{MirrorMeterReading: readings}
	n := ieee20305.UInt32(clamp.Uint32(len(readings)))
	l.All, l.Results = n, n
	_, err := a.c.Post(ctx, mup, l)
	return err
}

// mirror runs the metering of the agent: it creates its MirrorUsagePoint
// and posts the readings of Config.Readings at the postRate, until ctx
// ends.
//
// Except while it sleeps between posts, the mirror counts as running
// application code (t.Enter): Readings, the client's HTTP transport for the
// MirrorUsagePoint and its readings, Metrics and the Logger. Run does not
// wait for it then (see Agent.Close).
func (a *Agent) mirror(ctx context.Context, t *track.Goroutine) {
	if a.cfg.MirrorUsagePoint == nil || a.cfg.Readings == nil {
		return
	}
	t.Enter()
	attempt := 0
	var href string
	for href == "" {
		h, err := a.Mirror(ctx, a.cfg.MirrorUsagePoint.Clone())
		if err == nil {
			href = h
			break
		}
		delay := a.cfg.Backoff.Delay(attempt)
		attempt++
		a.log.Warnf("creating the MirrorUsagePoint failed; again in %v: %v", delay, err)
		if sleepTracked(ctx, t, delay) != nil {
			return
		}
	}
	a.mu.Lock()
	a.state.MirrorUsagePoint = href
	a.mu.Unlock()
	rate := a.cfg.PostRate
	if rate <= 0 {
		rate = 900 * time.Second
		if pr := a.cfg.MirrorUsagePoint.PostRate; pr != nil && *pr > 0 {
			rate = time.Duration(*pr) * time.Second
		}
	}
	// Readings that could not be posted go with the next post, up to
	// maxPendingReadings of them, the oldest dropped first.
	var pending []ieee20305.MirrorMeterReading
	for {
		var readings []ieee20305.MirrorMeterReading
		err := a.call("Config.Readings", func() (err error) {
			readings, err = a.cfg.Readings(ctx)
			return err
		})
		if err != nil {
			a.log.Warnf("reading the meter: %v", err)
		}
		batch := append(pending, readings...)
		if len(batch) > 0 {
			err = a.PostReadings(ctx, href, batch...)
		}
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			pending = nil
			a.mu.Lock()
			a.state.Posts++
			a.mu.Unlock()
		case rejected(err):
			pending = nil
			a.log.Warnf("the server refused %d readings, dropped: %v", len(batch), err)
		default:
			if over := len(batch) - maxPendingReadings; over > 0 {
				a.log.Warnf("dropping the %d oldest readings not posted", over)
				batch = batch[over:]
			}
			pending = batch
			a.log.Warnf("posting readings failed, %d kept for the next post: %v", len(pending), err)
		}
		if sleepTracked(ctx, t, rate) != nil {
			return
		}
	}
}

// sleepTracked sleeps as sleep does, counted as library code: Close waits
// for it, and ctx, which Close ends, ends it.
func sleepTracked(ctx context.Context, t *track.Goroutine, d time.Duration) error {
	t.Leave()
	defer t.Enter()
	return sleep(ctx, d)
}

// maxPendingReadings bounds the readings the agent keeps to post again.
const maxPendingReadings = 1000

// rejected reports whether the server refused a request for good: a 4xx
// other than 408 (timeout) and 429 (too many requests).
func rejected(err error) bool {
	var se *ieee20305.StatusError
	return errors.As(err, &se) && se.StatusCode >= 400 && se.StatusCode < 500 &&
		se.StatusCode != http.StatusRequestTimeout && se.StatusCode != http.StatusTooManyRequests
}

// pollFiles passes the Files of the assignments the agent has not seen to
// OnFile.
func (a *Agent) pollFiles(ctx context.Context, fsas []*ieee20305.FunctionSetAssignments) error {
	if a.cfg.OnFile == nil {
		return nil
	}
	lists := map[string]bool{}
	current := map[string]bool{}
	for _, fsa := range fsas {
		if fsa.FileListLink == nil || lists[fsa.FileListLink.Href] {
			continue
		}
		lists[fsa.FileListLink.Href] = true
		var files []*ieee20305.File
		if err := a.c.Iterate(ctx, fsa.FileListLink.Href, 0, func(it any) error {
			if f, ok := it.(*ieee20305.File); ok {
				files = append(files, f)
			}
			return nil
		}); err != nil {
			return err
		}
		for _, f := range files {
			key := f.GetHref() + "|" + string(f.MfVer)
			current[key] = true
			a.mu.Lock()
			if !a.files[key] && a.nextFiles[key] == nil {
				// Queued for OnFile, unless queued or being delivered.
				a.nextFiles[key] = f
			}
			a.mu.Unlock()
		}
	}
	// The agent remembers the Files the server still lists, no more.
	a.mu.Lock()
	for key := range a.files {
		if !current[key] {
			delete(a.files, key)
		}
	}
	for key := range a.nextFiles {
		if !current[key] {
			delete(a.nextFiles, key)
		}
	}
	queued := len(a.nextFiles) > 0
	a.mu.Unlock()
	if !queued {
		return nil
	}
	return a.deliverFiles(ctx)
}

// PutFileStatus puts the FileStatus of the device.
func (a *Agent) PutFileStatus(ctx context.Context, st *ieee20305.FileStatus) error {
	ed := a.State().EndDevice
	if ed == nil {
		return ErrNotStarted
	}
	if ed.FileStatusLink == nil {
		return fmt.Errorf("%w: the device has no FileStatus", ieee20305.ErrProtocol)
	}
	return a.c.Put(ctx, ed.FileStatusLink.Href, st)
}

// RequestFlowReservation posts a FlowReservationRequest of the device and
// returns its href. The server's FlowReservationResponse comes as an event
// of the FlowReservation function set (OnFlowReservation).
func (a *Agent) RequestFlowReservation(ctx context.Context, req *ieee20305.FlowReservationRequest) (string, error) {
	ed := a.State().EndDevice
	if ed == nil {
		return "", ErrNotStarted
	}
	if ed.FlowReservationRequestListLink == nil {
		return "", fmt.Errorf("%w: the device has no FlowReservationRequestList", ieee20305.ErrProtocol)
	}
	return a.c.Post(ctx, ed.FlowReservationRequestListLink.Href, req)
}
