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
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// Every registered result a v0.1 candidate requires has a row in the table
// of minimum evidence, so a result added to the registry is not left without
// one by mistake, and the table names no other result.
func TestMinimumEvidenceCoversEveryRequiredResult(t *testing.T) {
	var required []string
	for _, level := range []string{evidence.LevelKind, evidence.LevelVMLab} {
		for _, key := range evidence.RegisteredKeys(level) {
			entry, err := evidence.ResolveKey(key)
			if err != nil || len(entry.Aliases) == 0 {
				t.Fatalf("key %s does not resolve: %v", key, err)
			}
			id, variant, _ := strings.Cut(entry.Aliases[0], "/")
			if scope := scopeOf(scenario{ID: id, Variant: variant}); scope == scopeMustPass ||
				scope == scopeMustMeasure {
				required = append(required, key)
			}
		}
	}
	for _, key := range required {
		if _, ok := minimumEvidence[key]; !ok {
			t.Errorf("required result %s has no row in the table of minimum evidence", key)
		}
	}
	for key, files := range minimumEvidence {
		if !slices.Contains(required, key) {
			t.Errorf("the table of minimum evidence names %s, which no v0.1 candidate requires", key)
		}
		for _, file := range files {
			if !slices.Contains([]string{".json", ".jsonl", ".txt"}, filepath.Ext(file)) {
				t.Errorf("%s: %s has no format the verifier can check", key, file)
			}
		}
	}
}

// The table in docs/testing/scenario-contract.md, section "Minimum evidence
// of each required result", is the one the verifier applies: the same keys,
// each with the same files in the same order.
func TestMinimumEvidenceMatchesTheContract(t *testing.T) {
	data, err := os.ReadFile("../../../../docs/testing/scenario-contract.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, found := strings.Cut(string(data), "\n### Minimum evidence of each required result\n")
	if !found {
		t.Fatal("the contract has no section \"Minimum evidence of each required result\"")
	}
	section, _, _ = strings.Cut(section, "\n### ")
	documented := map[string][]string{}
	for line := range strings.SplitSeq(section, "\n") {
		cells := strings.Split(line, " | ")
		if len(cells) != 2 || !strings.HasPrefix(cells[0], "| `") {
			continue
		}
		key := strings.Trim(strings.TrimPrefix(cells[0], "| "), "`")
		var files []string
		for file := range strings.SplitSeq(strings.TrimSuffix(cells[1], " |"), ", ") {
			files = append(files, strings.Trim(file, "`"))
		}
		if _, seen := documented[key]; seen {
			t.Errorf("the contract lists %s twice", key)
		}
		documented[key] = files
	}
	for key, files := range minimumEvidence {
		if !slices.Equal(documented[key], files) {
			t.Errorf("%s: the contract lists %v, the verifier requires %v", key, documented[key], files)
		}
	}
	for key := range documented {
		if _, ok := minimumEvidence[key]; !ok {
			t.Errorf("the contract lists %s, which the verifier does not", key)
		}
	}
}

// A result that counts as Go needs every file the table requires of it,
// listed in its evidence, well formed and from the run. Each wrong form is
// No-Go with the file and what is wrong with it named, whatever the raw
// verdict says.
func TestVerifierRequiresTheMinimumEvidence(t *testing.T) {
	const (
		s01Key       = "ha-broker-access"
		s03Key       = "ha-primary-pod-recovery-abrupt-later-master"
		s01Data      = "S01/data-check.json"
		s03Timeline  = "S03/abrupt/timeline.jsonl"
		s01History   = "S01/history.jsonl"
		brokerAgreed = "S05/one-broker-pod/agreement.txt"
		kindHealth   = "member-rebuild/rebuilt-member-health.jsonl"
		labHealth    = "S10/rebuilt-member-health.jsonl"
	)
	kindStart := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)
	tests := []struct {
		name, key, file string
		runID           string
		mutate          func([]evidence.Summary)
		content         func() []byte
		want            string
	}{
		{name: "a required file not listed", key: s01Key, file: s01Data,
			mutate: func(runs []evidence.Summary) {
				sc := scenarioOf(runs, kindRunID, "S01")
				sc.Evidence = slices.DeleteFunc(sc.Evidence, func(p string) bool { return p == s01Data })
			}, want: "required evidence " + s01Data + ": MISSING EVIDENCE"},
		{name: "a required text file not listed", key: oneBrokerPodKey, file: brokerAgreed,
			mutate: func(runs []evidence.Summary) {
				sc := scenarioOf(runs, kindRunID, "S05/one-broker-pod")
				sc.Evidence = slices.DeleteFunc(sc.Evidence, func(p string) bool { return p == brokerAgreed })
			}, want: "required evidence " + brokerAgreed + ": MISSING EVIDENCE"},
		{name: "only an unrelated file listed", key: s01Key,
			mutate: func(runs []evidence.Summary) {
				scenarioOf(runs, kindRunID, "S01").Evidence = []string{"S01/evidence.txt"}
			}, want: "required evidence S01/history.jsonl: MISSING EVIDENCE"},
		{name: "a data check cut short", key: s01Key, file: s01Data,
			content: func() []byte { return []byte("{\n  \"ok\": true,\n  \"members\": {") },
			want:    "required evidence " + s01Data + ": MALFORMED EVIDENCE"},
		{name: "a data check that is not an object", key: s01Key, file: s01Data,
			content: func() []byte { return []byte("[]\n") },
			want:    "required evidence " + s01Data + ": MALFORMED EVIDENCE"},
		{name: "a data check that is JSON null", key: s01Key, file: s01Data,
			content: func() []byte { return []byte("null\n") },
			want:    "required evidence " + s01Data + ": MALFORMED EVIDENCE: not one JSON object"},
		{name: "a role sweep that is JSON null", key: s03Key, file: "S03/abrupt/roles.jsonl",
			content: func() []byte { return []byte("{\"roles\":{}}\nnull\n{\"roles\":{}}\n") },
			want:    "required evidence S03/abrupt/roles.jsonl: MALFORMED EVIDENCE: line 2 is not a JSON object"},
		{name: "a data check followed by more", key: s01Key, file: s01Data,
			content: func() []byte { return []byte("{\"ok\": true}\n{\"ok\": false}\n") },
			want:    "required evidence " + s01Data + ": MALFORMED EVIDENCE"},
		{name: "a timeline cut inside a line", key: s03Key,
			file: s03Timeline, content: func() []byte {
				return fmt.Appendf(nil, "{\"t\":%q,\"kind\":\"fault_issued\"}\n{\"t\":\"2026-12",
					kindStart.Add(time.Minute).Format(time.RFC3339Nano))
			}, want: "required evidence " + s03Timeline + ": TRUNCATED EVIDENCE"},
		{name: "a timeline line that is not JSON", key: s03Key,
			file: s03Timeline, content: func() []byte { return []byte("fault issued\n") },
			want: "required evidence " + s03Timeline + ": MALFORMED EVIDENCE: line 1"},
		{name: "a timeline line without a time", key: s03Key,
			file: s03Timeline, content: func() []byte { return []byte("{\"kind\":\"fault_issued\"}\n") },
			want: "required evidence " + s03Timeline + ": MALFORMED EVIDENCE: line 1 has no time"},
		{name: "a timeline of an earlier run", key: s03Key,
			file: s03Timeline, content: func() []byte {
				return fmt.Appendf(nil, "{\"t\":%q,\"kind\":\"fault_issued\"}\n",
					kindStart.Add(-time.Hour).Format(time.RFC3339Nano))
			}, want: "required evidence " + s03Timeline + ": STALE EVIDENCE: line 1"},
		{name: "a timeline timed after the run finished", key: s03Key,
			file: s03Timeline, content: func() []byte {
				return fmt.Appendf(nil, "{\"t\":%q,\"kind\":\"fault_issued\"}\n",
					kindStart.Add(2*time.Hour).Format(time.RFC3339Nano))
			}, want: "required evidence " + s03Timeline + ": STALE EVIDENCE: line 1"},
		{name: "a Kind history of an earlier run", key: s01Key, file: s01History,
			content: func() []byte {
				return fmt.Appendf(nil, "{\"t\":%q,\"client\":\"c1\",\"event\":\"attempted\"}\n",
					kindStart.Add(-24*time.Hour).Format(time.RFC3339Nano))
			}, want: "required evidence " + s01History + ": STALE EVIDENCE: line 1"},
		// The installed command writes its timeline on its own clock, as it
		// writes the run's start and finish.
		{name: "a VM-lab timeline of an earlier run", key: powerOffKey, runID: powerOffRunID,
			file: "S04/power-off/timeline.jsonl", content: func() []byte {
				return []byte("{\"t\":\"2026-12-01T01:00:00Z\",\"kind\":\"fault_issued\"}\n")
			}, want: "required evidence S04/power-off/timeline.jsonl: STALE EVIDENCE: line 1"},
		{name: "a VM-lab record cut short", key: restoreExact, runID: vmRunID,
			file: "S12/exact/record.json", content: func() []byte { return []byte("{\"knownPoint\": {") },
			want: "required evidence S12/exact/record.json: MALFORMED EVIDENCE"},
		{name: "a VM-lab result without its data check", key: labRebuildKey,
			mutate: func(runs []evidence.Summary) {
				sc := scenarioOf(runs, vmRunID, "S10")
				sc.Evidence = slices.DeleteFunc(sc.Evidence, func(p string) bool { return p == "S10/data-check.json" })
			}, want: "required evidence S10/data-check.json: MISSING EVIDENCE"},
	}
	// A file that must hold records but holds only whitespace is indexed with
	// its hash and not empty in bytes, yet records nothing.
	blank := func() []byte { return []byte("\n \t\r\n") }
	for _, f := range []struct{ key, runID, file string }{
		{rebuildKey, kindRunID, kindHealth}, {labRebuildKey, vmRunID, labHealth},
		{s01Key, kindRunID, s01History}, {s03Key, kindRunID, s03Timeline}} {
		tests = append(tests, struct {
			name, key, file string
			runID           string
			mutate          func([]evidence.Summary)
			content         func() []byte
			want            string
		}{name: "only blank lines in " + f.file, key: f.key, runID: f.runID, file: f.file, content: blank,
			want: "required evidence " + f.file + ": EMPTY EVIDENCE: no JSON records"})
	}
	// A rebuilt member's health steps are timed on the runner's clock, as the
	// run's start and finish are, at both levels.
	vmStart := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	for _, f := range []struct {
		key, runID, file string
		start            time.Time
	}{{rebuildKey, kindRunID, kindHealth, kindStart}, {labRebuildKey, vmRunID, labHealth, vmStart}} {
		for _, s := range []struct {
			name, fields, want string
		}{
			{"of an earlier run", healthTimes(f.start.Add(-time.Hour), f.start.Add(-time.Hour+time.Second)),
				staleLine1},
			{"timed after the run finished", healthTimes(f.start.Add(2*time.Hour), f.start.Add(2*time.Hour+time.Second)),
				staleLine1},
			{"ending after the run finished", healthTimes(f.start.Add(time.Minute), f.start.Add(2*time.Hour)),
				staleLine1},
			{"without a start", fmt.Sprintf("%q:%q", "end", f.start.Add(time.Minute).Format(time.RFC3339Nano)),
				"MALFORMED EVIDENCE: line 1 has no start and end time"},
			{"without an end", fmt.Sprintf("%q:%q", "start", f.start.Add(time.Minute).Format(time.RFC3339Nano)),
				"MALFORMED EVIDENCE: line 1 has no start and end time"},
			{"ending before it starts", healthTimes(f.start.Add(2*time.Minute), f.start.Add(time.Minute)),
				"MALFORMED EVIDENCE: line 1 ends before it starts"},
		} {
			line := "{\"index\":0,\"kind\":\"health\"," + s.fields + "}\n"
			tests = append(tests, struct {
				name, key, file string
				runID           string
				mutate          func([]evidence.Summary)
				content         func() []byte
				want            string
			}{name: "a health step " + s.name + " in " + f.file, key: f.key, runID: f.runID, file: f.file,
				content: func() []byte { return []byte(line) }, want: "required evidence " + f.file + ": " + s.want})
		}
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, tc.mutate)
			if tc.content != nil {
				runID := tc.runID
				if runID == "" {
					runID = kindRunID
				}
				replaceIndexed(t, root, &manifest, runID, tc.file, tc.content())
			}
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) {
				t.Fatalf("not No-Go:\n%s", out)
			}
			if row := requiredRow(t, out, tc.key); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, tc.want) {
				t.Errorf("row of %s does not say %q: %s", tc.key, tc.want, row)
			}
		})
	}
}

// healthTimes are the start and end fields of a rebuilt member's health step.
func healthTimes(start, end time.Time) string {
	return fmt.Sprintf("%q:%q,%q:%q", "start", start.Format(time.RFC3339Nano), "end", end.Format(time.RFC3339Nano))
}

// Blank lines around and between records are skipped, and a health step
// timed within the run is from it, at either level: such files leave the
// candidate Go.
func TestVerifierAcceptsRecordsBetweenBlankLinesAndHealthStepsOfTheRun(t *testing.T) {
	kindStart := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)
	vmStart := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	step := func(start time.Time) string {
		return "{\"index\":0,\"kind\":\"health\"," + healthTimes(start.Add(time.Minute),
			start.Add(time.Minute+time.Second)) + "}\n"
	}
	tests := []struct {
		name, runID, file, content string
	}{
		{"a Kind history with blank lines around its record", kindRunID, "S01/history.jsonl",
			fmt.Sprintf("\n \n{\"t\":%q,\"client\":\"c1\",\"event\":\"attempted\"}\n\n",
				kindStart.Add(time.Minute).Format(time.RFC3339Nano))},
		{"a Kind health step within the run", kindRunID, "member-rebuild/rebuilt-member-health.jsonl",
			step(kindStart)},
		{"a Kind health step within the whole-second slack", kindRunID, "member-rebuild/rebuilt-member-health.jsonl",
			"{\"index\":0,\"kind\":\"health\"," + healthTimes(kindStart.Add(-time.Second/2),
				kindStart.Add(50*time.Minute+time.Second/2)) + "}\n"},
		{"a VM-lab health step within the run", vmRunID, "S10/rebuilt-member-health.jsonl", step(vmStart)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, nil)
			replaceIndexed(t, root, &manifest, tc.runID, tc.file, []byte(tc.content))
			out, ok := runVerifier(t, root, manifest, v01Families)
			if !ok || !strings.Contains(out, overallGo) {
				t.Fatalf("not Go:\n%s", out)
			}
		})
	}
}

// A must-measure record the runner marked as a disclosed measurement could
// count as Go, so it needs the minimum evidence as a pass does: without its
// data check it is No-Go, named by the file. A must-pass fail carrying the
// same marker cannot count as Go, and keeps its raw fail as its reason.
func TestVerifierRequiresTheMinimumEvidenceOfDisclosedMeasurements(t *testing.T) {
	without := func(runID, name, file string) func([]evidence.Summary) {
		return func(runs []evidence.Summary) {
			sc := scenarioOf(runs, runID, name)
			sc.Evidence = slices.DeleteFunc(sc.Evidence, func(p string) bool { return p == file })
		}
	}
	const (
		s04Data      = "S04/power-off/data-check.json"
		s07Data      = "S07/master-isolated/data-check.json"
		brokerAgreed = "S05/one-broker-pod/agreement.txt"
	)
	tests := []struct {
		name, key string
		mutate    func([]evidence.Summary)
		want      string
	}{
		{"VM power loss over failover_limit without its data check", powerOffKey,
			then(timeLimitOnly(powerOffRunID, s04PowerOff, failoverLimit, "30s", "48.017s > 30s"),
				without(powerOffRunID, s04PowerOff, s04Data)),
			"required evidence " + s04Data + ": MISSING EVIDENCE"},
		{"master-isolated partition without a promotion and without its data check", masterIsolatedKey,
			then(noPromotion, without(vmRunID, s07MasterIsolated, s07Data)),
			"required evidence " + s07Data + ": MISSING EVIDENCE"},
		{"must-pass fail marked time-limit-only without a required file", oneBrokerPodKey,
			then(timeLimitOnly(kindRunID, "S05/one-broker-pod", "broker_recovery_limit", "1m0s", "2m0s > 1m0s"),
				without(kindRunID, "S05/one-broker-pod", brokerAgreed)),
			judgedFail},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, tc.mutate)
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) {
				t.Fatalf("not No-Go:\n%s", out)
			}
			if row := requiredRow(t, out, tc.key); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, tc.want) {
				t.Errorf("row of %s does not say %q: %s", tc.key, tc.want, row)
			}
		})
	}
}

// The raw verdict of a result that cannot count as Go stays its reason: a
// missing required file does not replace "judged fail".
func TestVerifierKeepsTheRawReasonOfAResultMissingEvidence(t *testing.T) {
	root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
		sc := scenarioOf(runs, kindRunID, "S05/one-broker-pod")
		setResult(sc, evidence.Fail, "no new connection")
		sc.Evidence = []string{"S05/one-broker-pod/evidence.txt"}
		runs[0].Passed = false
		runs[0].Problems = []string{"S05/one-broker-pod: fail: no new connection"}
	})
	out, ok := runVerifier(t, root, manifest, v01Families)
	if ok {
		t.Fatalf("a failed result was Go:\n%s", out)
	}
	if row := requiredRow(t, out, oneBrokerPodKey); !strings.Contains(row, "judged fail: no new connection") {
		t.Errorf("the raw fail is not the reason: %s", row)
	}
}

// What the contract lets be missing is never made a failure: the logs and the
// cluster snapshots (on the VM lab collected only when LAB01 did not pass),
// the manager's memory, the optional recovery observations, a required
// result's files beyond the table, and a VM-lab history timed by a client
// clock the run's own clock is not compared with.
func TestVerifierDoesNotRequireWhatTheContractLetsBeMissing(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	for _, run := range manifest.Runs {
		for _, sc := range run.Scenarios {
			for _, file := range sc.Evidence {
				// No result needs cluster snapshots, but a Kind run needs the
				// Pod snapshots its image check reads (podImageProblem).
				if run.Level == evidence.LevelKind && file == snapshotIndex {
					continue
				}
				for _, optional := range []string{"logs/index.json", "cluster/index.json", "manager-memory.txt",
					"recovery-observations.json"} {
					if strings.HasSuffix(file, optional) {
						t.Fatalf("the fixture lists the optional %s", file)
					}
				}
			}
		}
	}
	vmStart := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	for _, file := range vmHistories(manifest) {
		replaceIndexed(t, root, &manifest, vmRunID, file,
			fmt.Appendf(nil, "{\"t\":%q,\"client\":\"c1\",\"event\":\"attempted\"}\n",
				vmStart.Add(-time.Hour).Format(time.RFC3339Nano)))
	}
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("a candidate without optional files, or with a VM-lab history timed by another clock, "+
			"was not Go:\n%s", out)
	}
}

// vmHistories are the history files the VM-lab run's results list.
func vmHistories(manifest index) []string {
	var files []string
	for _, run := range manifest.Runs {
		if run.ID != vmRunID {
			continue
		}
		for _, sc := range run.Scenarios {
			for _, file := range sc.Evidence {
				if filepath.Base(file) == "history.jsonl" && !slices.Contains(files, file) {
					files = append(files, file)
				}
			}
		}
	}
	return files
}

// replaceIndexed writes data to a file of a run and indexes it again, as a
// bundle that held that file when it was indexed would be.
func replaceIndexed(t *testing.T, root string, manifest *index, runID, file string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, runID, file), data, 0o600); err != nil {
		t.Fatal(err)
	}
	for i := range manifest.Runs {
		if manifest.Runs[i].ID != runID {
			continue
		}
		for j, indexed := range manifest.Runs[i].Files {
			if indexed.Path == file {
				manifest.Runs[i].Files[j].SHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
				return
			}
		}
	}
	t.Fatalf("%s is not indexed in run %s", file, runID)
}
