/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package installed

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// -partition-engine-logs is a diagnostic, off by default: it keeps the
// engine capture of captureS07EngineLogs for the cut-off member only, once
// while the cut holds and the member's server is registered_and_to_be_active,
// and again at the end when the cluster settled. In the lower-ranked cut,
// while it was a control that must not quarantine, the
// cut-off slave became to-be-active in every VM-lab run and active in only
// some, and the capture made only when the cluster does not settle could not
// say why (#115, #126). Nothing here is judged: it changes no verdict, limit
// or step of the fault.

// s07CutEngineLogs is the capture of the cut-off member taken while the cut
// holds. It runs beside the sweeps, so that the sweeps, the hold and the
// fault keep their own timing, and writes only its own result, which wait
// puts in the record. A nil s07CutEngineLogs, the flag off, does nothing.
type s07CutEngineLogs struct {
	h   *haRun
	ctx context.Context
	rec *s07Record
	// mu guards done and closed: a check that was given up on may call start
	// while wait runs.
	mu sync.Mutex
	// done receives the capture once it ended; nil until it was started.
	done chan *s07EngineLogs
	// closed is set by wait; no capture starts afterwards.
	closed bool
}

// s07CutEngineLogs returns the capture of rec's cut-off member while the cut
// holds, nil unless -partition-engine-logs is set. ctx is the scenario's,
// not a single check's, so that the capture outlives the check that starts
// it; it bounds itself by s07EngineLogCaptureBound.
func (h *haRun) s07CutEngineLogs(ctx context.Context, rec *s07Record) *s07CutEngineLogs {
	if !h.cfg.PartitionEngineLogs {
		return nil
	}
	return &s07CutEngineLogs{h: h, ctx: ctx, rec: rec}
}

// start starts the capture, once, when the last sweep read the cut-off
// member's server registered_and_to_be_active. It is called after each
// sweep made while the cut holds.
func (c *s07CutEngineLogs) start() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.done != nil || len(c.rec.Sweeps) == 0 {
		return
	}
	sweep := c.rec.Sweeps[len(c.rec.Sweeps)-1]
	pod := c.rec.Target.Pod
	state := sweep.States[pod]
	if !s07ServerToBeActive(state) {
		return
	}
	reason := fmt.Sprintf("the sweep at %s, while the cut held, read the cut-off member %s as %s",
		sweep.T.Format(time.RFC3339), pod, state)
	dir := c.rec.dir() + "/engine-logs-during-cut"
	c.done = make(chan *s07EngineLogs, 1)
	go func() {
		logs := c.h.readS07EngineLogs(c.ctx, dir, []string{pod})
		logs.Reason = reason
		c.done <- logs
	}()
}

// wait waits for a capture that was started to end and puts it in the
// record, or records why none was taken.
func (c *s07CutEngineLogs) wait() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.closed = true
	done := c.done
	c.mu.Unlock()
	var logs *s07EngineLogs
	if done != nil {
		logs = <-done
	}
	// A step of the fault flow that is still running may write the record.
	c.rec.mu.Lock()
	defer c.rec.mu.Unlock()
	if logs == nil && c.rec.FaultConfirmedAt == nil {
		c.rec.CutEngineLogsNotTaken = "the cut was never confirmed, so there was no sweep during it"
		return
	}
	if logs == nil {
		pod := c.rec.Target.Pod
		if i := slices.IndexFunc(c.rec.Sweeps, func(s s07Sweep) bool {
			return slices.Contains(s.Unreachable, pod) && s07ServerToBeActive(s.States[pod])
		}); i >= 0 {
			// The check that made the sweep ended before it could start the
			// capture, as when its limit passed during the later reads.
			c.rec.CutEngineLogsNotTaken = fmt.Sprintf("the sweep at %s, while the cut held, read the cut-off "+
				"member %s as %s, but the check that made it ended before the capture could start",
				c.rec.Sweeps[i].T.Format(time.RFC3339), pod, c.rec.Sweeps[i].States[pod])
			return
		}
		c.rec.CutEngineLogsNotTaken = "no sweep while the cut held read the cut-off member " + pod +
			" with its server registered_and_to_be_active"
		return
	}
	c.rec.CutEngineLogs = logs
	if end := c.rec.HoldEndedAt; end != nil && !logs.At.Before(*end) {
		// Started by the check that ended the hold, the capture may have read
		// nothing before the cut was removed.
		c.rec.CutEngineLogsAfterHold = fmt.Sprintf("the capture started at %s, after the hold ended at %s: "+
			"the cut may have been removed before any of its readings, which then show no state during the cut",
			logs.At.Format(time.RFC3339Nano), end.Format(time.RFC3339Nano))
	}
}

// s07ServerToBeActive reports whether a member's state, as heartbeatState
// gives it, names the member's own node state with a server
// registered_and_to_be_active among its servers. An answer without the
// member's node line, or one that could not be read, does not count, whatever
// its text quotes.
func s07ServerToBeActive(state string) bool {
	if strings.HasPrefix(state, "no node state: ") || strings.HasPrefix(state, "unread: ") {
		return false
	}
	_, servers, ok := strings.Cut(state, " (server ")
	if !ok {
		return false
	}
	return slices.Contains(strings.Split(strings.TrimSuffix(servers, ")"), ", "), "registered_and_to_be_active")
}

// captureS07SettledEngineLogs keeps, with -partition-engine-logs, the
// cut-off member's capture again at the end of a cut after which the cluster
// settled; when it did not settle, captureS07EngineLogs reads every member.
func (h *haRun) captureS07SettledEngineLogs(ctx context.Context, rec *s07Record) {
	if !h.cfg.PartitionEngineLogs {
		return
	}
	logs := h.readS07EngineLogs(ctx, rec.dir()+"/engine-logs", []string{rec.Target.Pod})
	logs.Reason = "the cluster settled; read at the end with -partition-engine-logs"
	rec.SettledEngineLogs = logs
}
