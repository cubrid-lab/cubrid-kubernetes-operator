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

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// minimumEvidence is the table "Minimum evidence of each required result" in
// docs/testing/scenario-contract.md: for each registered result a v0.1
// candidate requires, the files its evidence must list. A file is in the table
// only when the contract names it as evidence of that result and the current
// runner lists it on every result that can count as Go. The logs, the cluster
// snapshots, the manager's memory and the files the contract calls optional
// decide no verdict and are never required here; a file the contract names but
// the runner does not list is left out too, and the contract lists it among
// the places where it and the runners differ. Change the table there and here
// together.
var minimumEvidence = map[string][]string{
	"standalone-database-sql": {"S00/record.json", "S00/timeline.jsonl", "S00/conditions.jsonl",
		"S00/agreement.txt"},
	"ha-broker-access": {"S01/history.jsonl", "S01/data-check.json"},
	"ha-replication":   {"S02/history.jsonl", "S02/data-check.json", "S02/timeline.jsonl"},
	"ha-primary-pod-recovery-abrupt-first-member": haFault("S03/abrupt-first-member", "roles.jsonl",
		"conditions.jsonl", "agreement.txt", "replication-state.txt"),
	"ha-primary-pod-recovery-abrupt-later-master": haFault("S03/abrupt", "roles.jsonl", "conditions.jsonl",
		"agreement.txt", "replication-state.txt"),
	gracefulKey:                           haFault("S03/graceful", "roles.jsonl", "conditions.jsonl", "agreement.txt"),
	"broker-failure-recovery-process":     haFault("S05/broker-process", "conditions.jsonl", "agreement.txt"),
	"broker-failure-recovery-one-pod":     haFault("S05/one-broker-pod", "conditions.jsonl", "agreement.txt"),
	"broker-failure-recovery-all-rw-pods": haFault("S05/all-rw-brokers", "conditions.jsonl", "agreement.txt"),
	"operator-failure-recovery-restart": haFault("S06/restart", "roles.jsonl", "conditions.jsonl",
		"agreement.txt"),
	"operator-failure-recovery-absent-during-failover": haFault("S06/absent-during-failover", "roles.jsonl",
		"conditions.jsonl", "agreement.txt"),
	// The Kind member rebuild step writes S10 under member-rebuild/.
	"ha-pvc-loss-rebuild": {"member-rebuild/history.jsonl", "member-rebuild/data-check.json",
		"member-rebuild/new-volume-before-rebuild.txt", "member-rebuild/rebuilt-member-health.jsonl"},
	"cluster-deletion-retention-retain": {"S13/retain/record.json", "S13/retain/timeline.jsonl"},
	"cluster-deletion-retention-delete": {"S13/delete/record.json", "S13/delete/timeline.jsonl"},
	"instance-manager-access-and-secret-protection": {"S14/history.jsonl", "S14/data-check.json",
		"S14/rbac.txt"},
	"ha-token-rotation": {"S14/token-rotation/history.jsonl", "S14/token-rotation/data-check.json",
		"S14/token-rotation/result.txt"},
	"ha-legacy-token-migration": {"S14/token-migration/history.jsonl", "S14/token-migration/data-check.json",
		"S14/token-migration/result.txt"},

	// The installed commands (docs/testing/installed-ha.md, "Evidence";
	// installed-smoke.md). Every client's operations are in LAB01's history,
	// which only LAB01 lists, and every lab lane requires LAB01.
	"installed-standalone-sql-smoke":              {"LAB00/record.json"},
	"installed-preallocated-standalone-smoke":     {"LAB00/record.json"},
	"installed-ha-sql-smoke":                      {"LAB01/record.json", "LAB01/history.jsonl", "LAB01/data-check.json"},
	powerOffKey:                                   labFault("S04/power-off", "timeline.jsonl", "data-check.json"),
	"installed-operator-failure-recovery-restart": labFault("S06/restart", "timeline.jsonl", "data-check.json"),
	"installed-node-drain-slave-node": labFault("S15/drain-slave-node", "cordon.json", "timeline.jsonl",
		"data-check.json"),
	"installed-node-drain-master-node": labFault("S15/drain-master-node", "cordon.json", "timeline.jsonl",
		"data-check.json"),
	masterIsolatedKey: labFault("S07/master-isolated", "cut.json", "timeline.jsonl",
		"data-check.json"),
	slaveIsolatedKey: labFault("S07/slave-isolated", "cut.json", "timeline.jsonl",
		"data-check.json"),
	higherRankKey: labFault("S07/higher-rank-isolated", "cut.json", "timeline.jsonl",
		"data-check.json"),
	"installed-ha-pvc-loss-rebuild": labFault("S10", "new-volume-before-rebuild.txt", "data-check.json",
		"rebuilt-member-health.jsonl"),
	"installed-backup-complete":            labFault("S11/complete", "manifest.json"),
	"installed-backup-missing-destination": labFault("S11/missing-destination", sourceDataCheck),
	"installed-backup-denied-credentials":  labFault("S11/denied-credentials", sourceDataCheck),
	"installed-backup-signature-mismatch":  labFault("S11/signature-mismatch", sourceDataCheck),
	"installed-backup-interrupted-upload":  labFault("S11/interrupted-upload", sourceDataCheck),
	"installed-backup-operator-restart": labFault("S11/operator-restart", "timeline.jsonl", "manifest.json",
		sourceDataCheck),
	"installed-backup-instance-manager-restart": labFault("S11/instance-manager-restart", "timeline.jsonl",
		sourceDataCheck),
	"installed-backup-overlapping": labFault("S11/overlapping", "manifest-a.json", "manifest-b.json",
		sourceDataCheck),
	"installed-backup-operation-store-loss": labFault("S11/operation-store-loss", "timeline.jsonl",
		sourceDataCheck),
	"installed-backup-graceful-stop": labFault("S11/graceful-stop", "sampler.jsonl", memberLog,
		sourceDataCheck),
	"installed-restore-new-cluster-exact": labFault("S12/exact", "data-check.json", sourceDataCheck,
		"expected-history.jsonl", "post-backup-history.jsonl"),
	"installed-restore-new-cluster-tampered":     labFault("S12/tampered", sourceDataCheck),
	"installed-restore-new-cluster-wrong-target": labFault("S12/wrong-target", sourceDataCheck),
	"installed-restore-new-cluster-operator-restart": labFault("S12/operator-restart", "timeline.jsonl",
		"data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-instance-manager-restart-restoring": labFault(
		"S12/instance-manager-restart", "timeline.jsonl", "data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-instance-manager-restart-preparing": labFault(
		"S12/instance-manager-restart-preparing", "timeline.jsonl", "data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-instance-manager-restart-seeding": labFault(
		"S12/instance-manager-restart-seeding", "timeline.jsonl", "data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-instance-manager-restart-starting": labFault(
		"S12/instance-manager-restart-starting", "timeline.jsonl", "data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-instance-manager-restart-seed-backup": labFault(
		"S12/instance-manager-restart-seed-backup", "timeline.jsonl", "data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-graceful-stop-restoring": labFault("S12/graceful-stop", "sampler.jsonl",
		memberLog, "data-check.json", sourceDataCheck),
	"installed-restore-new-cluster-graceful-stop-seeding": labFault("S12/graceful-stop-seeding",
		"sampler.jsonl", memberLog, "data-check.json", sourceDataCheck),
}

const (
	sourceDataCheck = "source-data-check.json"
	// memberLog is a graceful-stop variant's followed container log as it
	// was read, cut at the run's byte limit: its lines need not be JSON, so
	// it is checked as text despite its name.
	memberLog = "member-log.jsonl"
)

// labFault is the record of a result of the installed HA command under dir,
// and the other files it names there.
func labFault(dir string, more ...string) []string {
	return under(dir, append([]string{"record.json"}, more...))
}

// haFault is the history, data check and timeline of a fault scenario of the
// Kind HA group under dir, and the other files it names there.
func haFault(dir string, more ...string) []string {
	return under(dir, append([]string{"history.jsonl", "data-check.json", "timeline.jsonl"}, more...))
}

func under(dir string, names []string) []string {
	files := make([]string, 0, len(names))
	for _, name := range names {
		files = append(files, dir+"/"+name)
	}
	return files
}

// goEligible reports whether a result could count as Go for the candidate: a
// pass, or a must-measure result its runner marked as a disclosed measurement.
// Any other result, a must-pass fail marked timeLimitOnly among them, is No-Go
// for its raw verdict, which stays its reason; its evidence is not judged
// again here.
func goEligible(result evidence.RecordedResult) bool {
	sc := result.Scenario
	if result.Judged == evidence.Pass {
		return true
	}
	return (sc.TimeLimitOnly || sc.NoPromotion || sc.NoTriggerMasterKept) &&
		scopeOf(scenario{ID: sc.ID, Variant: sc.Variant}) == scopeMustMeasure
}

// minimumProblem is why a result's evidence lacks a file the table requires,
// or holds one that is malformed, truncated or stale, or "". Each listed file
// has already been checked against the index (evidenceProblem), so a file
// named here exists, is not empty and is the indexed one.
//
// What can be decided from the bundle alone: a JSON file must hold one JSON
// object and nothing after it, so a file cut short does not parse; a JSON
// lines file must hold one JSON object per line, so a file cut inside a line
// is refused, while one cut exactly at the end of a line cannot be told from
// a complete one. A text file, and a graceful-stop variant's followed log, is
// only required to be there and not empty: where a text ends cannot be told,
// and that log may be cut at the run's limit inside a line. A timeline is the
// runner's own clock, as the run's start and finish are, so a line timed
// outside the run is from another run; on Kind the clients share that clock
// (the contract's "Measurements"), so the same holds for a history. On the VM
// lab a client's clock is another machine's, and a history is not judged by
// time.
func minimumProblem(root *os.Root, run evidence.RecordedRun, result evidence.RecordedResult) string {
	for _, file := range minimumEvidence[result.Key] {
		if !slices.Contains(result.Scenario.Evidence, file) {
			return "required evidence " + file + ": " + missing
		}
		data, err := root.ReadFile(file)
		if err != nil {
			return "required evidence " + file + ": UNREADABLE EVIDENCE"
		}
		if problem := formatProblem(file, data, run); problem != "" {
			return "required evidence " + file + ": " + problem
		}
	}
	return ""
}

// staleSlack allows for a run's start or finish recorded in whole seconds.
const staleSlack = time.Second

// formatProblem is what makes a required file malformed, truncated or stale,
// or "".
func formatProblem(file string, data []byte, run evidence.RecordedRun) string {
	switch {
	case path.Base(file) == memberLog:
		return ""
	case path.Ext(file) == ".json":
		decoder := json.NewDecoder(bytes.NewReader(data))
		var object map[string]any
		if err := decoder.Decode(&object); err != nil || object == nil {
			return "MALFORMED EVIDENCE: not one JSON object"
		}
		if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
			return "MALFORMED EVIDENCE: more than one JSON value"
		}
	case path.Ext(file) == ".jsonl":
		return linesProblem(file, data, run)
	}
	return ""
}

// linesProblem is what makes a JSON lines file malformed, truncated, stale or
// empty, or "". A blank line is skipped, as the history reader in
// test/workload skips it, but a file without a single JSON object records
// nothing. A rebuilt member's health step is timed by its start and end,
// which the S10 observer (test/faults/rebuildhealth.go) takes in the
// runner's process on the clock that records the run's start and finish, on
// Kind and on the VM lab alike.
func linesProblem(file string, data []byte, run evidence.RecordedRun) string {
	timed := path.Base(file) == "timeline.jsonl" ||
		(path.Base(file) == "history.jsonl" && run.Summary.Environment.Level == evidence.LevelKind)
	health := path.Base(file) == "rebuilt-member-health.jsonl"
	s := run.Summary
	outside := func(t time.Time) bool {
		return t.Before(s.StartedAt.Add(-staleSlack)) || t.After(s.FinishedAt.Add(staleSlack))
	}
	records := 0
	lines := bytes.Split(data, []byte("\n"))
	for i, text := range lines {
		n := i + 1
		if len(bytes.TrimSpace(text)) == 0 {
			continue
		}
		var object map[string]any
		if json.Unmarshal(text, &object) != nil || object == nil {
			if i == len(lines)-1 {
				return fmt.Sprintf("TRUNCATED EVIDENCE: the last line, %d, ends without a whole JSON object", n)
			}
			return fmt.Sprintf("MALFORMED EVIDENCE: line %d is not a JSON object", n)
		}
		records++
		if health {
			var step struct {
				Start *time.Time `json:"start"`
				End   *time.Time `json:"end"`
			}
			switch {
			case json.Unmarshal(text, &step) != nil || step.Start == nil || step.End == nil:
				return fmt.Sprintf("MALFORMED EVIDENCE: line %d has no start and end time", n)
			case step.End.Before(*step.Start):
				return fmt.Sprintf("MALFORMED EVIDENCE: line %d ends before it starts", n)
			case outside(*step.Start) || outside(*step.End):
				return fmt.Sprintf("STALE EVIDENCE: line %d is timed %s to %s, outside the run (%s to %s)", n,
					step.Start.UTC().Format(time.RFC3339Nano), step.End.UTC().Format(time.RFC3339Nano),
					s.StartedAt.UTC().Format(time.RFC3339Nano), s.FinishedAt.UTC().Format(time.RFC3339Nano))
			}
		}
		if !timed {
			continue
		}
		var line struct {
			T *time.Time `json:"t"`
		}
		if json.Unmarshal(text, &line) != nil || line.T == nil {
			return fmt.Sprintf("MALFORMED EVIDENCE: line %d has no time", n)
		}
		if outside(*line.T) {
			return fmt.Sprintf("STALE EVIDENCE: line %d is timed %s, outside the run (%s to %s)", n,
				line.T.UTC().Format(time.RFC3339Nano), s.StartedAt.UTC().Format(time.RFC3339Nano),
				s.FinishedAt.UTC().Format(time.RFC3339Nano))
		}
	}
	if records == 0 {
		return "EMPTY EVIDENCE: no JSON records"
	}
	return ""
}
