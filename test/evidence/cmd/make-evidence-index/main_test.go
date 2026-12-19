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
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	testCommit = "cccccccccccccccccccccccccccccccccccccccc"
	testSource = "https://github.com/cubrid-lab/cubrid-kubernetes-operator/actions/runs/1"
	runA       = "run-a"
)

var testCandidate = candidate{Commit: testCommit,
	images:   images{Operator: "sha256:" + strings.Repeat("3", 64), CUBRID: "sha256:" + strings.Repeat("4", 64)},
	Workload: "sha256:" + strings.Repeat("6", 64)}

// writeBundle writes a finished Kind run with one smoke result and one
// evidence file, the way the harness writes a bundle.
func writeBundle(t *testing.T, root, runID string, result evidence.Result) string {
	t.Helper()
	dir := filepath.Join(root, runID)
	if err := os.MkdirAll(filepath.Join(dir, "S00"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "S00", "evidence.txt"), []byte("smoke evidence\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	rec := evidence.Summary{RunID: runID, StartedAt: start, FinishedAt: start.Add(time.Hour), Lane: "kind",
		Passed: result == evidence.Pass,
		Environment: evidence.Environment{Level: evidence.LevelKind, OperatorCommit: testCommit,
			OperatorImageDigest: testCandidate.Operator, CubridImageDigest: testCandidate.CUBRID},
		Scenarios: []evidence.Scenario{{ID: "S00", Result: result, Evidence: []string{"S00/evidence.txt"}}}}
	if result != evidence.Pass {
		rec.Scenarios[0].Reason = "recorded by the test"
		rec.Problems = []string{"S00: recorded by the test"}
	}
	if err := rec.Write(dir, evidence.NewRedactor()); err != nil {
		t.Fatal(err)
	}
	return dir
}

func writeSources(t *testing.T, dir string, sources map[string]string) string {
	t.Helper()
	path := filepath.Join(dir, "sources.json")
	data, err := json.Marshal(sources)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBuildIndexesEveryAttemptAsRecorded(t *testing.T) {
	root := t.TempDir()
	passDir := writeBundle(t, root, "run-pass", evidence.Pass)
	writeBundle(t, root, "run-fail", evidence.Fail)
	// A regular file beside the bundles is not an attempt.
	if err := os.WriteFile(filepath.Join(root, "notes.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	sources := writeSources(t, t.TempDir(), map[string]string{"run-pass": testSource, "run-fail": testSource})

	got, err := build(root, sources, testCandidate)
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != "2" || got.Candidate != testCandidate || len(got.Runs) != 2 {
		t.Fatalf("index = version %q, candidate %+v, %d runs", got.Version, got.Candidate, len(got.Runs))
	}
	byID := map[string]run{}
	for _, r := range got.Runs {
		byID[r.ID] = r
	}
	// A failed attempt stays in the index with its recorded result.
	if sc := byID["run-fail"].Scenarios; len(sc) != 1 || sc[0].Recorded != evidence.Fail || sc[0].Judged != evidence.Fail {
		t.Fatalf("failed attempt indexed as %+v", sc)
	}
	pass := byID["run-pass"]
	if pass.Source != testSource || pass.Lane != "kind" || pass.Level != evidence.LevelKind ||
		pass.Environment.Commit != testCommit || pass.Environment.Operator != testCandidate.Operator {
		t.Fatalf("run identity not copied from summary.json: %+v", pass)
	}
	if sc := pass.Scenarios; len(sc) != 1 || sc[0].Recorded != evidence.Pass || sc[0].Judged != evidence.Pass ||
		sc[0].Key == "" {
		t.Fatalf("passing attempt indexed as %+v", sc)
	}
	paths := make([]string, 0, len(pass.Files))
	for _, f := range pass.Files {
		paths = append(paths, f.Path)
		data, err := os.ReadFile(filepath.Join(passDir, f.Path))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		if f.State != "listed" || f.SHA256 != hex.EncodeToString(sum[:]) {
			t.Fatalf("file %s indexed as %+v", f.Path, f)
		}
	}
	if strings.Join(paths, ",") != "summary.json,junit.xml,S00/evidence.txt" {
		t.Fatalf("indexed files = %v", paths)
	}
}

func TestBuildRefusesAnAttemptWithoutASource(t *testing.T) {
	root := t.TempDir()
	writeBundle(t, root, runA, evidence.Pass)
	writeBundle(t, root, "run-b", evidence.Pass)
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource})
	if _, err := build(root, sources, testCandidate); err == nil || !strings.Contains(err.Error(), "run-b") {
		t.Fatalf("build without a source for run-b = %v, want a refusal naming it", err)
	}
}

func TestBuildRefusesASourceWithoutItsBundle(t *testing.T) {
	root := t.TempDir()
	writeBundle(t, root, runA, evidence.Pass)
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource, "run-gone": testSource})
	if _, err := build(root, sources, testCandidate); err == nil || !strings.Contains(err.Error(), "run-gone") {
		t.Fatalf("build with a source for a missing bundle = %v, want a refusal naming it", err)
	}
}

func TestBuildRefusesASourceThatNamesARegularFile(t *testing.T) {
	root := t.TempDir()
	writeBundle(t, root, runA, evidence.Pass)
	if err := os.WriteFile(filepath.Join(root, "run-fail"), []byte("not a bundle\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource, "run-fail": testSource})
	if _, err := build(root, sources, testCandidate); err == nil || !strings.Contains(err.Error(), "run-fail") {
		t.Fatalf("build with a source for a regular file = %v, want a refusal naming it", err)
	}
}

func TestBuildRefusesASourceThatOnlyAliasesABundle(t *testing.T) {
	root := t.TempDir()
	writeBundle(t, root, runA, evidence.Pass)
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource, runA + "/.": testSource})
	if _, err := build(root, sources, testCandidate); err == nil || !strings.Contains(err.Error(), runA+"/.") {
		t.Fatalf("build with an aliased source key = %v, want a refusal naming it", err)
	}
}

func TestBuildIgnoresARegularFileThatNoSourceNames(t *testing.T) {
	root := t.TempDir()
	writeBundle(t, root, runA, evidence.Pass)
	if err := os.WriteFile(filepath.Join(root, "README.txt"), []byte("notes\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource})
	out, err := build(root, sources, testCandidate)
	if err != nil {
		t.Fatalf("build beside an unrelated regular file: %v", err)
	}
	if len(out.Runs) != 1 || out.Runs[0].ID != runA {
		t.Fatalf("indexed runs = %+v, want only %s", out.Runs, runA)
	}
}

func TestBuildRefusesADirectoryNamedAfterAnotherRun(t *testing.T) {
	root := t.TempDir()
	dir := writeBundle(t, root, runA, evidence.Pass)
	if err := os.Rename(dir, filepath.Join(root, "renamed")); err != nil {
		t.Fatal(err)
	}
	sources := writeSources(t, t.TempDir(), map[string]string{"renamed": testSource})
	if _, err := build(root, sources, testCandidate); err == nil || !strings.Contains(err.Error(), "holds run run-a") {
		t.Fatalf("build of a renamed bundle = %v, want a refusal", err)
	}
}

func TestBuildMarksAnUnreadableFileUnavailable(t *testing.T) {
	root := t.TempDir()
	dir := writeBundle(t, root, runA, evidence.Pass)
	if err := os.Remove(filepath.Join(dir, "S00", "evidence.txt")); err != nil {
		t.Fatal(err)
	}
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource})
	got, err := build(root, sources, testCandidate)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got.Runs[0].Files {
		if f.Path == "S00/evidence.txt" {
			if f.State != "unavailable" || f.SHA256 != "unknown" || f.Reason == "" {
				t.Fatalf("missing file indexed as %+v", f)
			}
			return
		}
	}
	t.Fatal("missing file left out of the index")
}

// The verifier accepts an indexed file only when its path is local to the
// bundle and already clean. An evidence path in a summary that leaves the bundle
// directory, or is not in clean form, must therefore be refused here, instead
// of reading and hashing a file from outside the bundle into the index.
func TestBuildRefusesAnEvidencePathThatIsNotLocalAndClean(t *testing.T) {
	for _, path := range []string{"../outside.txt", "S00/../S00/evidence.txt", "./S00/evidence.txt", "/etc/hostname"} {
		t.Run(path, func(t *testing.T) {
			root := t.TempDir()
			dir := writeBundle(t, root, runA, evidence.Pass)
			if err := os.WriteFile(filepath.Join(root, "outside.txt"), []byte("not part of the bundle\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			summary := filepath.Join(dir, "summary.json")
			data, err := os.ReadFile(summary)
			if err != nil {
				t.Fatal(err)
			}
			changed := strings.Replace(string(data), `"S00/evidence.txt"`, `"`+path+`"`, 1)
			if changed == string(data) {
				t.Fatal("the summary does not list the evidence file this test replaces")
			}
			if err := os.WriteFile(summary, []byte(changed), 0o644); err != nil {
				t.Fatal(err)
			}
			sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource})
			got, err := build(root, sources, testCandidate)
			if err == nil || !strings.Contains(err.Error(), "not a clean path inside the bundle") {
				t.Fatalf("build with evidence path %q = (%d runs, %v), want a refusal naming the path", path, len(got.Runs), err)
			}
		})
	}
}

func TestBuildMarksEvidenceOutsideTheOpenedBundleUnavailable(t *testing.T) {
	root := t.TempDir()
	dir := writeBundle(t, root, runA, evidence.Pass)
	source := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(source, []byte("not included in the bundle\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	const rel = "S00/evidence.txt"
	target := filepath.Join(dir, rel)
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(source, target); err != nil {
		t.Fatal(err)
	}
	sources := writeSources(t, t.TempDir(), map[string]string{runA: testSource})
	got, err := build(root, sources, testCandidate)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range got.Runs[0].Files {
		if f.Path == rel {
			if f.State != "unavailable" || f.SHA256 != evidence.Unknown || f.Reason == "" {
				t.Fatalf("evidence outside the bundle indexed as %+v", f)
			}
			return
		}
	}
	t.Fatal("unavailable evidence was omitted from the index")
}
