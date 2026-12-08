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
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// The tests in this file cover -partition-engine-logs, a diagnostic first
// made for the lower-ranked cut of the network partition lane, when that cut
// was a control that must not quarantine: on the VM lab the cut-off slave
// reported itself heartbeat master with its server
// registered_and_to_be_active in every run, and became active in only some of
// them. The engine's applier state, sockets and HA logs that could say why
// were kept only when the cluster did not settle (#115, #126). With the flag,
// the run keeps them for the cut-off member once while the cut holds and the
// member is to-be-active, and again at the end when the cluster settled.

// s07CutLogsRecord is a slave-isolated record whose last sweep while the cut
// held read the cut-off member m1 in state.
func s07CutLogsRecord(state string) *s07Record {
	confirmed := time.Now().UTC()
	rec := &s07Record{Variant: s07SlaveIsolated, Target: imageIdentity{Pod: m1}, FaultConfirmedAt: &confirmed}
	rec.Sweeps = []s07Sweep{{T: time.Now().UTC(), States: map[string]string{
		m0: "master (server " + testActive + ")", m1: state, m2: "slave (server " + testStandby + ")"}}}
	return rec
}

// The flag is refused without a partition fault, and its captures count in
// the -timeout check: the one taken during the cut may still be running when
// the scenario ends, and the one at the end follows the data check.
func TestValidateS07PartitionEngineLogs(t *testing.T) {
	cfg := keepaliveConfig(t)
	cfg.PartitionKeepalive = 0
	off := cfg
	cfg.PartitionEngineLogs = true
	if err := cfg.validate(); err != nil {
		t.Fatalf("the flag with a partition fault is refused: %v", err)
	}
	if got, want := cfg.s07StepBounds()-off.s07StepBounds(), 2*s07EngineLogCaptureBound(); got != want {
		t.Errorf("-partition-engine-logs adds %s to the steps' bounds, want %s", got, want)
	}
	documented := testHAConfig(t)
	documented.NamespaceMode, documented.Level, documented.StablePeriod = FreshNamespace, evidence.LevelVMLab,
		time.Second
	documented.Fault, documented.PartitionHold = FaultPartitionSlaveIsolated, 2*time.Minute
	documented.PartitionEngineLogs, documented.Timeout = true, 45*time.Minute
	if err := documented.validate(); err != nil {
		t.Errorf("the documented command is refused: %v", err)
	}
	if got := documented.s07StepBounds(); got != 24*time.Minute {
		t.Errorf("the documented command's own bounds are %s, the guide says 24m", got)
	}
	cfg.Timeout = cfg.s07StepBounds()
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "-timeout") {
		t.Errorf("a timeout that only covers the steps' bounds: %v", err)
	}
	none := keepaliveConfig(t)
	none.PartitionKeepalive, none.Fault, none.PartitionEngineLogs = 0, "", true
	if err := none.validate(); err == nil || !strings.Contains(err.Error(), "-partition-engine-logs") {
		t.Errorf("the flag without a partition fault: %v", err)
	}
}

// Off, the default, nothing is started or recorded, and the record's JSON
// has no key of the flag: existing runs are unchanged.
func TestS07CutEngineLogsOffRecordsNothing(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
	rec := s07CutLogsRecord("to-be-master (server " + testToBeActive + ")")
	logs := h.s07CutEngineLogs(context.Background(), rec)
	logs.start()
	logs.wait()
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"cutEngineLogs", "cutEngineLogsNotTaken", "settledEngineLogs"} {
		if strings.Contains(string(data), key) {
			t.Errorf("the record has %s with the flag off", key)
		}
	}
	if len(h.files) != 0 {
		t.Errorf("files %v were written with the flag off", h.files)
	}
}

// While the cut holds, the first sweep that reads the cut-off member's server
// registered_and_to_be_active starts the capture of that member only, once:
// both applyinfo readings, its sockets and its HA logs, including the
// copylogdb, applylogdb and cub_master logs, under engine-logs-during-cut.
func TestS07CutEngineLogsTakenOnceWhileTheMemberIsToBeActive(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
	h.cfg.PartitionEngineLogs = true
	rec := s07CutLogsRecord("slave (server " + testStandby + ")")
	logs := h.s07CutEngineLogs(context.Background(), rec)
	logs.start()
	rec.Sweeps = append(rec.Sweeps, s07CutLogsRecord("to-be-master (server "+testToBeActive+")").Sweeps...)
	logs.start()
	logs.start()
	logs.wait()
	c := rec.CutEngineLogs
	if c == nil || c.At.IsZero() || !strings.Contains(c.Reason, testToBeActive) {
		t.Fatalf("capture %+v, want one with the reason it was taken", c)
	}
	if rec.CutEngineLogsNotTaken != "" {
		t.Errorf("not taken %q next to a capture", rec.CutEngineLogsNotTaken)
	}
	if len(c.Members) != 1 || c.Members[m1] == nil {
		t.Fatalf("members %v, want only the cut-off member %s", c.Members, m1)
	}
	m := c.Members[m1]
	dir := "/var/lib/cubrid/databases/" + databaseName + "_ha-1"
	for _, origin := range []string{s07OriginHeartbeat, s07ApplyInfoOrigin(dir, "first"),
		s07ApplyInfoOrigin(dir, "second"), s07OriginHAMode, s07OriginSockets, s07OriginListing,
		"$CUBRID/log/" + m1 + "_master.err", "$CUBRID/log/" + databaseName + "@ha-1_copylogdb.err",
		"$CUBRID/log/" + databaseName + "@localhost_applylogdb_ha-2.err"} {
		s := s07Source(m, origin)
		if s == nil || s.Status != evidence.LogCollected {
			t.Errorf("%s: %+v, want collected", origin, s)
			continue
		}
		if !strings.HasPrefix(s.File, "S07/slave-isolated/engine-logs-during-cut/"+m1+"/") {
			t.Errorf("%s is stored at %s, outside engine-logs-during-cut", origin, s.File)
		}
	}
	if n := len(slices.DeleteFunc(slices.Clone(m.Sources), func(s s07EngineLogSource) bool {
		return s.Origin != s07OriginHeartbeat
	})); n != 1 {
		t.Errorf("the heartbeat status was read %d times, want one capture", n)
	}
}

// Only the member's own server state starts the capture: an answer without
// the member's node line, whose first line quotes a server
// registered_and_to_be_active, does not, and a member whose node lists that
// server among others does. A sweep that qualified but whose check ended
// before the capture could start is named, not reported as never seen.
func TestS07CutEngineLogsStartOnTheMembersOwnServerState(t *testing.T) {
	for name, tc := range map[string]struct {
		state   string
		started bool
	}{
		"no node line": {"no node state: Server appdb (pid 72, state " + testToBeActive + ")", false},
		"unread":       {"unread: Server appdb (pid 72, state " + testToBeActive + ") exit status 1", false},
		"two servers":  {"to-be-master (server " + testStandby + ", " + testToBeActive + ")", true},
	} {
		t.Run(name, func(t *testing.T) {
			h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
			h.cfg.PartitionEngineLogs = true
			rec := s07CutLogsRecord(tc.state)
			logs := h.s07CutEngineLogs(context.Background(), rec)
			logs.start()
			logs.wait()
			if started := rec.CutEngineLogs != nil; started != tc.started {
				t.Errorf("capture started %t, want %t (not taken %q)", started, tc.started,
					rec.CutEngineLogsNotTaken)
			}
		})
	}
	h := s07EngineRun(t, s07EngineFake{})
	h.cfg.PartitionEngineLogs = true
	rec := s07CutLogsRecord("to-be-master (server " + testToBeActive + ")")
	rec.Sweeps[0].Unreachable = []string{m1}
	h.s07CutEngineLogs(context.Background(), rec).wait()
	if !strings.Contains(rec.CutEngineLogsNotTaken, "ended before the capture could start") {
		t.Errorf("not taken %q, want the qualifying sweep named", rec.CutEngineLogsNotTaken)
	}
}

// A capture started only after the hold ended may hold no reading made during
// the cut, and the record says so.
func TestS07CutEngineLogsStartedAfterTheHoldAreMarked(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
	h.cfg.PartitionEngineLogs = true
	rec := s07CutLogsRecord("to-be-master (server " + testToBeActive + ")")
	ended := time.Now().UTC().Add(-time.Second)
	rec.HoldEndedAt = &ended
	logs := h.s07CutEngineLogs(context.Background(), rec)
	logs.start()
	logs.wait()
	if rec.CutEngineLogs == nil || !strings.Contains(rec.CutEngineLogsAfterHold, "after the hold ended") {
		t.Errorf("capture %v, after hold %q", rec.CutEngineLogs != nil, rec.CutEngineLogsAfterHold)
	}
}

// A cut during which the cut-off member was never read to-be-active records
// why nothing was taken, rather than leaving the capture silently absent.
func TestS07CutEngineLogsRecordsWhyNothingWasTaken(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
	h.cfg.PartitionEngineLogs = true
	rec := s07CutLogsRecord("slave (server " + testStandby + ")")
	logs := h.s07CutEngineLogs(context.Background(), rec)
	logs.start()
	logs.wait()
	if rec.CutEngineLogs != nil || !strings.Contains(rec.CutEngineLogsNotTaken, testToBeActive) {
		t.Errorf("capture %+v, not taken %q", rec.CutEngineLogs, rec.CutEngineLogsNotTaken)
	}
}

// A cut that was never confirmed, because preparing or injecting it failed,
// is not described as one during which the member was not read to-be-active.
func TestS07CutEngineLogsNotTakenWhenTheCutWasNeverConfirmed(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{})
	h.cfg.PartitionEngineLogs = true
	rec := &s07Record{Variant: s07SlaveIsolated, Target: imageIdentity{Pod: m1}}
	h.s07CutEngineLogs(context.Background(), rec).wait()
	if !strings.Contains(rec.CutEngineLogsNotTaken, "never confirmed") {
		t.Errorf("not taken %q", rec.CutEngineLogsNotTaken)
	}
}

// A check that was given up on may return a sweep after the scenario ended.
// It must not start a capture then: nothing would wait for it, and the record
// already says that none was taken.
func TestS07CutEngineLogsDoNotStartAfterWait(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
	h.cfg.PartitionEngineLogs = true
	rec := s07CutLogsRecord("slave (server " + testStandby + ")")
	logs := h.s07CutEngineLogs(context.Background(), rec)
	logs.wait()
	rec.Sweeps = append(rec.Sweeps, s07CutLogsRecord("to-be-master (server "+testToBeActive+")").Sweeps...)
	logs.start()
	if logs.done != nil || rec.CutEngineLogs != nil {
		t.Errorf("a capture started after wait: record %+v", rec.CutEngineLogs)
	}
}

// A cut-off member the exec does not reach has every source recorded
// unavailable with its error: a collection failure is never hidden.
func TestS07CutEngineLogsRecordsCollectionFailures(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{failing: m1})
	h.cfg.PartitionEngineLogs = true
	rec := s07CutLogsRecord("to-be-master (server " + testToBeActive + ")")
	logs := h.s07CutEngineLogs(context.Background(), rec)
	logs.start()
	logs.wait()
	m := s07Members(rec.CutEngineLogs)[m1]
	if m == nil || len(m.Sources) == 0 {
		t.Fatalf("capture %+v, want the failed sources recorded", rec.CutEngineLogs)
	}
	for _, s := range m.Sources {
		if s.Status != evidence.LogUnavailable || s.Reason == "" || s.File != "" {
			t.Errorf("%s: %+v, want unavailable with its reason", s.Origin, s)
		}
	}
}

// When the cluster settled, the flag keeps the cut-off member's sources again
// at the end, under engine-logs, as settledEngineLogs; off, nothing is read.
func TestS07SettledEngineLogs(t *testing.T) {
	h := s07EngineRun(t, s07EngineFake{files: map[string][][2]string{m1: s07AllHALogs(m1)}})
	rec := s07CutLogsRecord("slave (server " + testStandby + ")")
	h.captureS07SettledEngineLogs(context.Background(), rec)
	if rec.SettledEngineLogs != nil || len(h.files) != 0 {
		t.Fatalf("flag off: capture %+v, files %v", rec.SettledEngineLogs, h.files)
	}
	h.cfg.PartitionEngineLogs = true
	h.captureS07SettledEngineLogs(context.Background(), rec)
	c := rec.SettledEngineLogs
	if c == nil || len(c.Members) != 1 || c.Members[m1] == nil || c.Reason == "" {
		t.Fatalf("capture %+v, want the cut-off member %s only, with its reason", c, m1)
	}
	s := s07Source(c.Members[m1], s07OriginSockets)
	if s == nil || s.Status != evidence.LogCollected ||
		!strings.HasPrefix(s.File, "S07/slave-isolated/engine-logs/"+m1+"/") {
		t.Errorf("sockets %+v, want collected under engine-logs", s)
	}
	if rec.UnsettledEngineLogs != nil {
		t.Errorf("the settled capture was recorded as unsettled")
	}
}
