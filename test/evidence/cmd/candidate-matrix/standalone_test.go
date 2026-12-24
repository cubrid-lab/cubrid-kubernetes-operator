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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	standaloneGo     = "Overall standalone profile verdict: " + candidateGo
	standaloneNoGo   = "Overall standalone profile verdict: NO-GO"
	smokeKey         = "installed-standalone-sql-smoke"
	standaloneSQLKey = "standalone-database-sql"
	retainKey        = "cluster-deletion-retention-retain"
	deleteKey        = "cluster-deletion-retention-delete"
	outsideProfile   = "outside the standalone profile"
)

// standaloneCandidate is the candidate of buildCandidate with its power-off
// run recorded as a run of the installed standalone smoke lane (LAB00), as
// TestVerifierChecksTheSmokeLaneRecord records it, changed by mutate. Only
// the runs named in keep stay indexed; the bundles of the others are removed,
// so that none is an attempt left out of the index.
func standaloneCandidate(t *testing.T, keep []string, mutate func([]evidence.Summary)) (string, index) {
	t.Helper()
	root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
		for i := range runs {
			if runs[i].RunID == powerOffRunID {
				runs[i].Lane = smokeLanes[0]
				runs[i].Scenarios = []evidence.Scenario{passed("LAB00", "")}
				runs[i].Scenarios[0].Evidence = []string{smokeRecordPath}
			}
		}
		if mutate != nil {
			mutate(runs)
		}
	})
	manifest.Runs = slices.DeleteFunc(manifest.Runs, func(r run) bool {
		if slices.Contains(keep, r.ID) {
			return false
		}
		if err := os.RemoveAll(filepath.Join(root, r.ID)); err != nil {
			t.Fatal(err)
		}
		return true
	})
	return root, manifest
}

func runProfile(t *testing.T, root string, manifest index, p candidateProfile) (string, bool) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.json")
	writeJSON(t, path, manifest)
	var buf bytes.Buffer
	ok, err := verifyProfile(&buf, path, root, p)
	if err != nil {
		t.Fatal(err)
	}
	return buf.String(), ok
}

// standaloneLaneKeys are the required results of p that a registered lane
// whose every requirement p admits records: the only runs a standalone index
// may hold.
func standaloneLaneKeys(p candidateProfile) []string {
	admitted := slices.Concat(p.required, p.allowed)
	var keys []string
	for _, key := range p.required {
		resolved, err := evidence.ResolveKey(key)
		if err != nil {
			continue
		}
		for _, lane := range resolved.Lanes {
			own := true
			for _, level := range []string{evidence.LevelKind, evidence.LevelVMLab} {
				for _, other := range evidence.RegisteredKeys(level) {
					r, err := evidence.ResolveKey(other)
					if err == nil && slices.Contains(r.Lanes, lane) && !slices.Contains(admitted, other) {
						own = false
					}
				}
			}
			if own && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

// -profile selects full or standalone; the full profile is the default and
// keeps the families of the v0.1 HA contract, and any other name is refused
// rather than read as one of them.
func TestProfileSelection(t *testing.T) {
	full, err := profileNamed(fullProfileName)
	if err != nil || full.name != fullProfileName || !slices.Equal(full.families, v01Families) {
		t.Fatalf("the full profile is %+v, %v", full, err)
	}
	standalone, err := profileNamed(standaloneProfileName)
	if err != nil || standalone.name != standaloneProfileName || len(standalone.families) != 0 {
		t.Fatalf("the standalone profile is %+v, %v: it must not filter the HA families", standalone, err)
	}
	for _, name := range []string{"", "ha", "Standalone", "standalone-ha"} {
		if _, err := profileNamed(name); err == nil {
			t.Errorf("profile %q was accepted", name)
		}
	}
}

// The full profile judges evidence exactly as the verifier did before
// profiles existed: the report of the complete candidate is the sample.
func TestFullProfileJudgesAsBefore(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	p, err := profileNamed(fullProfileName)
	if err != nil {
		t.Fatal(err)
	}
	out, ok := runProfile(t, root, manifest, p)
	want, err := os.ReadFile("testdata/verify-sample.md")
	if err != nil {
		t.Fatal(err)
	}
	if !ok || out != string(want) {
		t.Errorf("the full profile's report differs from testdata/verify-sample.md:\n%s", out)
	}
}

// The standalone profile requires S00, LAB00 and S13 by their registered
// keys, and standalone backup, restore, installer identity, isolation and
// security results that no registered runner records yet. Real evidence of
// LAB00 is accepted as Go, but the candidate stays No-Go for each requirement
// without a recorded result.
func TestStandaloneVerifierIsNoGoUntilItsRunnersExist(t *testing.T) {
	root, manifest := standaloneCandidate(t, []string{powerOffRunID}, nil)
	out, ok := runProfile(t, root, manifest, standaloneProfile())
	if ok || !strings.Contains(out, standaloneNoGo) {
		t.Fatalf("a standalone candidate without its backup and restore results was not No-Go:\n%s", out)
	}
	if row := requiredRow(t, out, smokeKey); !strings.Contains(row, "| GO |") {
		t.Errorf("the standalone smoke of the candidate is not Go: %s", row)
	}
	// The maintainer decision of 2026-12-23 UTC moves the standalone-only Kind
	// lane (S00 and S13) to v0.2 and accepts those behaviours on recorded
	// manual evidence: they are listed as manual gates, not as required rows
	// the verifier could pass or fail, and never counted as Go.
	for _, key := range []string{standaloneSQLKey, retainKey, deleteKey} {
		if strings.Contains(requiredTable(out), "| "+key+" |") {
			t.Errorf("%s is a required row of the standalone profile:\n%s", key, requiredTable(out))
		}
	}
	gates := manualGateSection(t, out)
	for _, want := range []string{standaloneSQLKey, retainKey, deleteKey, "installed-standalone-backup-complete",
		"installed-standalone-backup-denied-credentials", "installed-standalone-backup-interrupted-upload",
		"installed-standalone-restore-new-cluster-exact", "installed-standalone-restore-new-cluster-tampered",
		"installed-standalone-restore-new-cluster-occupied-target", "recorded manual evidence"} {
		if !strings.Contains(gates, want) {
			t.Errorf("the manual gates do not list %q:\n%s", want, gates)
		}
	}
	p := standaloneProfile()
	if len(p.pending) == 0 {
		t.Fatal("the standalone profile lists no requirement that waits for a runner")
	}
	for _, pending := range p.pending {
		label := pending.key
		if label == "-" {
			label = pending.id
		}
		if row := requiredRow(t, out, label); !strings.Contains(row, "| NO-GO |") {
			t.Errorf("requirement %s without a runner is not No-Go: %s", label, row)
		}
	}
	for _, key := range []string{"installed-standalone-backup-complete",
		"installed-standalone-restore-new-cluster-exact"} {
		if strings.Contains(requiredTable(out), "| "+key+" |") {
			t.Errorf("manual evidence %s is a required row: %s", key, requiredTable(out))
		}
	}
	if row := requiredRow(t, out, "Installer identity"); !strings.Contains(row, "records no installer") {
		t.Errorf("the installer row does not name the missing index field: %s", row)
	}
	for _, gate := range []string{"soak", "release approval"} {
		if !strings.Contains(out, gate) {
			t.Errorf("the report does not list the manual gate %q:\n%s", gate, out)
		}
	}
	if strings.Contains(requiredTable(out), "| S01 |") || strings.Contains(requiredTable(out), "LAB01") {
		t.Errorf("the standalone profile requires an HA result:\n%s", out)
	}
}

// The decision itself: when every requirement of the profile has a record
// and every record is Go, the candidate is Go. Of the registered required
// results, only LAB00 has a lane that records standalone results alone: S00
// and S13 come only from the full Kind lane, which also records HA results,
// so a standalone Kind lane is a missing runner as well.
func TestStandaloneVerifierIsGoWhenEveryRequirementPasses(t *testing.T) {
	p := standaloneProfile()
	if got := standaloneLaneKeys(p); !slices.Equal(got, []string{smokeKey}) {
		t.Fatalf("results a standalone lane records are %v, want only %s", got, smokeKey)
	}
	p.required, p.pending = standaloneLaneKeys(p), nil
	root, manifest := standaloneCandidate(t, []string{powerOffRunID}, nil)
	out, ok := runProfile(t, root, manifest, p)
	if !ok || !strings.Contains(out, standaloneGo) {
		t.Fatalf("a standalone candidate whose every requirement passed was not Go:\n%s", out)
	}
	if gates := manualGateSection(t, out); !strings.Contains(gates, "recorded manual evidence") ||
		!strings.Contains(gates, "installed-standalone-restore-new-cluster-exact") {
		t.Errorf("a Go verdict dropped the manual evidence gates:\n%s", gates)
	}
	// The preallocated standalone smoke is a standalone result the profile
	// admits without requiring it.
	root, manifest = standaloneCandidate(t, []string{powerOffRunID, vmRunID}, func(runs []evidence.Summary) {
		for i := range runs {
			if runs[i].RunID == vmRunID {
				runs[i].Lane = "lab-preallocated-component-smoke"
				runs[i].Scenarios = []evidence.Scenario{passed("LAB00", "preallocated")}
				runs[i].Scenarios[0].Evidence = []string{smokeRecordPath}
			}
		}
	})
	out, ok = runProfile(t, root, manifest, p)
	if !ok || !strings.Contains(out, standaloneGo) || strings.Contains(out, outsideProfile) {
		t.Fatalf("the preallocated standalone smoke was refused:\n%s", out)
	}
}

// HA, LAB01 and multi-member evidence cannot establish the standalone profile,
// whether a run carries it beside standalone results, drops LAB01 from an HA
// lane or renames an HA result into a standalone variant.
func TestStandaloneVerifierRejectsWrongProfileEvidence(t *testing.T) {
	tests := []struct {
		name   string
		keep   []string
		mutate func([]evidence.Summary)
		want   []string
	}{
		{"an HA lab run with LAB01", []string{powerOffRunID, vmRunID}, nil, []string{
			"| " + vmRunID + " | vm-lab | lab-installed-ha | NO-GO: lane lab-installed-ha requires results " +
				outsideProfile}},
		{"the full Kind lane", []string{powerOffRunID, kindRunID}, nil, []string{
			"| " + kindRunID + " | kind | kind | NO-GO: lane kind requires results " + outsideProfile}},
		{"an HA backup lane without LAB01", []string{powerOffRunID, vmRunID}, func(runs []evidence.Summary) {
			for i := range runs {
				if runs[i].RunID == vmRunID {
					runs[i].Lane = haBackupLane
					runs[i].Scenarios = slices.DeleteFunc(runs[i].Scenarios, func(sc evidence.Scenario) bool {
						return sc.Name() != "S11/complete"
					})
				}
			}
		}, []string{"lane " + haBackupLane + " requires results " + outsideProfile}},
		{"an HA result renamed into a standalone variant", []string{powerOffRunID}, func(runs []evidence.Summary) {
			for i := range runs {
				if runs[i].RunID == powerOffRunID {
					renamed := passed("S11", "standalone-complete")
					runs[i].Scenarios = append(runs[i].Scenarios, renamed)
				}
			}
		}, []string{"S11/standalone-complete", outsideProfile}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := standaloneCandidate(t, tc.keep, tc.mutate)
			p := standaloneProfile()
			p.pending = nil
			out, ok := runProfile(t, root, manifest, p)
			if ok || !strings.Contains(out, standaloneNoGo) {
				t.Fatalf("wrong-profile evidence did not make the candidate No-Go:\n%s", out)
			}
			for _, text := range tc.want {
				if !strings.Contains(out, text) {
					t.Errorf("the report does not say %q:\n%s", text, out)
				}
			}
		})
	}
	t.Run("each HA result is shown outside the profile", func(t *testing.T) {
		root, manifest := standaloneCandidate(t, []string{powerOffRunID, vmRunID}, nil)
		out, _ := runProfile(t, root, manifest, standaloneProfile())
		for _, key := range []string{haSmokeKeyName, masterIsolatedKey, restoreExact} {
			if row := recordedRow(t, out, key); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, outsideProfile) {
				t.Errorf("%s is not refused as outside the profile: %s", key, row)
			}
		}
	})
}

const (
	haSmokeKeyName = "installed-ha-sql-smoke"
	haBackupLane   = "lab-installed-ha-s11"
)

// Missing, malformed, failed and foreign-candidate standalone evidence keeps
// the candidate No-Go, with the reason in the report.
func TestStandaloneVerifierRejectsMissingMalformedFailedAndForeignEvidence(t *testing.T) {
	tests := []struct {
		name   string
		mutate func([]evidence.Summary)
		after  func(t *testing.T, root string, manifest *index)
		want   string
	}{
		{"missing bundle", nil, func(t *testing.T, root string, _ *index) {
			if err := os.RemoveAll(filepath.Join(root, powerOffRunID)); err != nil {
				t.Fatal(err)
			}
		}, "the bundle is missing"},
		{"changed summary", nil, func(t *testing.T, root string, _ *index) {
			path := filepath.Join(root, powerOffRunID, summaryPath)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(data, ' '), 0o600); err != nil {
				t.Fatal(err)
			}
		}, "DIGEST MISMATCH"},
		{"failed result", func(runs []evidence.Summary) {
			setResult(scenarioOf(runs, powerOffRunID, "LAB00"), evidence.Fail, "committed rows lost")
			failRun(runs, powerOffRunID, "LAB00: committed rows lost")
		}, nil, judgedFail},
		{"another candidate's commit", func(runs []evidence.Summary) {
			runs[1].Environment.OperatorCommit = strings.Repeat("d", 40)
		}, nil, "source commit is not the candidate's"},
		{"another candidate's image", func(runs []evidence.Summary) {
			runs[1].Environment.CubridImageDigest = "sha256:" + strings.Repeat("6", 64)
		}, nil, otherImages},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := standaloneCandidate(t, []string{powerOffRunID}, tc.mutate)
			if tc.after != nil {
				tc.after(t, root, &manifest)
			}
			p := standaloneProfile()
			p.pending = nil
			out, ok := runProfile(t, root, manifest, p)
			if ok || !strings.Contains(out, standaloneNoGo) {
				t.Fatalf("not No-Go:\n%s", out)
			}
			// A bundle that cannot be read records no result, so its reason is
			// on the run's row and the LAB00 row has no record.
			if row := requiredRow(t, out, smokeKey); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(out, tc.want) {
				t.Errorf("the LAB00 row is not No-Go or the report does not say %q: %s\n%s", tc.want, row, out)
			}
		})
	}
	t.Run("malformed index", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "index.json")
		if err := os.WriteFile(path, []byte(`{"indexVersion":"2","runs":[`), 0o600); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		ok, err := verifyProfile(&buf, path, t.TempDir(), standaloneProfile())
		if ok || err == nil {
			t.Fatalf("a malformed index was judged (%t, %v):\n%s", ok, err, buf.String())
		}
	})
}

// The planned standalone backup and restore keys are not registered: no run
// can record them yet, and the profile must be revisited when a runner
// registers them. Their variants differ from every HA variant, so an HA
// record cannot resolve to them.
func TestStandalonePlannedKeysAreNotRegistered(t *testing.T) {
	p := standaloneProfile()
	for _, pending := range slices.Concat(p.pending, p.manual) {
		if pending.key == "-" {
			continue
		}
		if _, err := evidence.ResolveKey(pending.key); err == nil {
			t.Errorf("planned key %s is registered: move it to the profile's required results", pending.key)
		}
		if registeredVariants()[pending.id][pending.variant] {
			t.Errorf("planned variant %s/%s is registered", pending.id, pending.variant)
		}
	}
}

// manualGateSection is the "Manual gates not checked" part of a report: what
// the verifier does not judge and no verdict stands for.
func manualGateSection(t *testing.T, out string) string {
	t.Helper()
	const heading = "## Manual gates not checked"
	start := strings.Index(out, heading)
	if start < 0 {
		t.Fatalf("the report has no manual gates section:\n%s", out)
	}
	rest := out[start+len(heading):]
	if end := strings.Index(rest, "\n## "); end >= 0 {
		rest = rest[:end]
	}
	return rest
}
