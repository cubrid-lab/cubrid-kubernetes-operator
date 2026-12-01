//go:build e2e
// +build e2e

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

package e2e

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const s10ListingFileForTest = "member-rebuild/new-volume-before-rebuild.txt"

// The listing of the new volume is what confirms the volume loss of the
// member rebuild step. When the run keeps evidence and the listing could not
// be written, the step must not pass; a run without an evidence directory
// keeps no file at all and is judged as before (#1182).
func TestS10ListingNotKeptOnlyWhenTheRunKeepsEvidence(t *testing.T) {
	useEvidenceDir(t, "")
	if s10EvidenceNotKept("") {
		t.Error("a run without an evidence directory reports the listing as not kept")
	}
	useEvidenceDir(t, t.TempDir())
	if !s10EvidenceNotKept("") {
		t.Error("a run with an evidence directory whose listing was not written reports it as kept")
	}
	if s10EvidenceNotKept(s10ListingFileForTest) {
		t.Error("a run that wrote the listing reports it as not kept")
	}
}

// A pass within rebuild_limit of the member rebuild step is blocked when the
// listing that confirms the volume loss was not kept, as it is when the
// fault or a write during the rebuild was not observed. A fail or a blocked
// result keeps its own result and reason.
func TestMemberRebuildPassGateBlocksAPassWithoutTheKeptListing(t *testing.T) {
	const empty = "no database files"
	pass := evidence.Scenario{ID: "S10", Result: evidence.Pass, Reason: "within rebuild_limit"}
	failed := evidence.Scenario{ID: "S10", Result: evidence.Fail, Reason: "rebuild_limit exceeded"}
	for _, tc := range []struct {
		name         string
		in           evidence.Scenario
		newVolume    string
		notKept      bool
		acknowledged int
		result       evidence.Result
		reason       string
	}{
		{"everything observed and kept", pass, empty, false, 3, evidence.Pass, "within rebuild_limit"},
		{"listing not kept", pass, empty, true, 3, evidence.Blocked,
			"the fault is not confirmed: the listing of the new volume was not kept as evidence"},
		{"volume not listed", pass, "not listed", false, 3, evidence.Blocked,
			"the fault is not confirmed: not listed"},
		{"no write during the rebuild", pass, empty, false, 0, evidence.Blocked, "no insert was acknowledged"},
		{"a fail stays a fail", failed, empty, true, 3, evidence.Fail, "rebuild_limit exceeded"},
	} {
		got := memberRebuildPassGate(tc.in, tc.newVolume, tc.notKept, tc.acknowledged)
		if got.Result != tc.result || !strings.Contains(got.Reason, tc.reason) {
			t.Errorf("%s: result = %s %q, want %s with %q", tc.name, got.Result, got.Reason, tc.result, tc.reason)
		}
	}
}

// The primary Pod termination step keeps the manager's metrics that agreed
// with the new master under S03/<variant>/metrics.txt; the stored path is
// what it lists in its result's evidence, and nothing when no file was
// stored (#1182).
func TestStoredMetricsSamplesAreListedInTheResult(t *testing.T) {
	const file = "S03/abrupt-first-member/metrics.txt"
	samples := map[string]float64{`cubrid_cluster_primary_resolved{cluster="hab"}`: 1}
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	dir := t.TempDir()
	useEvidenceDir(t, dir)
	result := evidence.Scenario{ID: "S03", Variant: "abrupt-first-member"}
	addEvidence(&result, storeMetricsSamples(file, "42", samples, at))
	if !slices.Equal(result.Evidence, []string{file}) {
		t.Fatalf("evidence = %v, want the stored metrics %s", result.Evidence, file)
	}
	data, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil || !strings.Contains(string(data), "status resourceVersion 42") ||
		!strings.Contains(string(data), `cubrid_cluster_primary_resolved{cluster="hab"} 1`) {
		t.Fatalf("metrics file = %q, %v", data, err)
	}

	useEvidenceDir(t, "")
	result = evidence.Scenario{ID: "S03", Variant: "abrupt-first-member"}
	addEvidence(&result, storeMetricsSamples(file, "42", samples, at))
	if len(result.Evidence) != 0 {
		t.Fatalf("evidence = %v, want nothing when no evidence is kept", result.Evidence)
	}
}

// When one evidence write of an S03 variant failed, its list has room left
// in its array. A file the S09 clean result adds to its own evidence, such as
// its manager memory record, must not replace a file the S03 result added to
// its list, such as its metrics.
func TestS03AndRejoinEvidenceDoNotShareAnArray(t *testing.T) {
	stored := make([]string, 1, 4)
	stored[0] = "S03/abrupt/history.jsonl" // data-check.json was not written
	s03, rejoin := s03AndRejoinEvidence(stored, "S03/abrupt/timeline.jsonl", "")
	want := []string{"S03/abrupt/history.jsonl", "S03/abrupt/timeline.jsonl"}
	if !slices.Equal(s03, want) || !slices.Equal(rejoin, want) {
		t.Fatalf("evidence = %v and %v, want %v for both", s03, rejoin, want)
	}
	s03 = append(s03, "S03/abrupt/metrics.txt")
	rejoin = append(rejoin, "S09/clean/manager-memory.txt")
	if s03[2] != "S03/abrupt/metrics.txt" || rejoin[2] != "S09/clean/manager-memory.txt" {
		t.Fatalf("S03 evidence = %v, S09 evidence = %v: one replaced the other's file", s03, rejoin)
	}
}
