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
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	refusedRunID  = "candidate-vm-power-off-refused"
	refusedReason = "the VM power workflow refused the stop; nothing was created and no fault was issued"
	notIndexed    = "## Attempts not in the index"
	noResult      = "the attempt recorded no result"
)

// addAttempt writes one more VM power-off attempt on the candidate into root,
// changed by mutate, and returns its index entry. The attempt starts from the
// fixture's power-off run, so it runs on the candidate's commit and images.
func addAttempt(t *testing.T, root string, mutate func(*evidence.Summary)) run {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "candidate", "runs.json"))
	if err != nil {
		t.Fatal(err)
	}
	var runs []evidence.Summary
	if err := json.Unmarshal(data, &runs); err != nil {
		t.Fatal(err)
	}
	var rec evidence.Summary
	for _, r := range runs {
		if r.RunID == powerOffRunID {
			rec = r
		}
	}
	rec.RunID = refusedRunID
	rec.Environment.OperatorCommit, rec.Environment.OperatorImageDigest, rec.Environment.CubridImageDigest =
		candidateCommit, candidateOperator, candidateCUBRID
	mutate(&rec)
	dir := filepath.Join(root, rec.RunID)
	for _, sc := range rec.Scenarios {
		for _, path := range sc.Evidence {
			writeFile(t, dir, path, syntheticEvidence(rec, sc, path))
		}
	}
	if err := rec.Write(dir, evidence.NewRedactor()); err != nil {
		t.Fatal(err)
	}
	return indexRun(t, dir)
}

// refusedBeforeAnything is an attempt the lab refused before it created
// anything: its only result is blocked with the refusal.
func refusedBeforeAnything(rec *evidence.Summary) {
	sc := passed("S04", "power-off")
	setResult(&sc, evidence.Blocked, refusedReason)
	rec.Scenarios = []evidence.Scenario{sc}
	rec.Passed, rec.Problems = false, []string{s04PowerOff + ": blocked: " + refusedReason}
}

// Every attempt on the candidate is indexed, also one refused before it
// created anything, and that refusal makes the variant No-Go (maintainer
// decision of 2026-12-02 on #126, item 16). The other attempts of the
// variant passing does not hide it.
func TestVerifierCountsAnIndexedRefusalAgainstTheCandidate(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	manifest.Runs = append(manifest.Runs, addAttempt(t, root, refusedBeforeAnything))
	out := requireNoGo(t, root, manifest, powerOffKey, refusedRunID+": "+judgedBlocked)
	if !strings.Contains(out, refusedReason) {
		t.Errorf("the report does not show the refusal:\n%s", out)
	}
}

// An indexed attempt that recorded no result at all, whether or not it said
// it passed, is No-Go: an attempt that proves nothing cannot leave the
// candidate as if it had not been made.
func TestVerifierBlocksAnIndexedAttemptWithoutResults(t *testing.T) {
	tests := map[string]func(*evidence.Summary){
		"claims a pass": func(rec *evidence.Summary) {
			rec.Scenarios, rec.Passed, rec.Problems = nil, true, nil
		},
		"says it did not pass": func(rec *evidence.Summary) {
			rec.Scenarios, rec.Passed, rec.Problems = nil, false, []string{"refused before anything was created"}
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			root, manifest := buildCandidate(t, nil)
			manifest.Runs = append(manifest.Runs, addAttempt(t, root, mutate))
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) || !strings.Contains(out, refusedRunID+" ") ||
				!strings.Contains(out, noResult) {
				t.Fatalf("an attempt without results did not make the candidate No-Go:\n%s", out)
			}
		})
	}
}

// A bundle under the run directory that the index leaves out is an attempt
// the index omitted: the candidate is No-Go and the report names it, even
// when the omitted attempt was refused before it created anything, is a
// link, or is an empty directory.
func TestVerifierBlocksAttemptsLeftOutOfTheIndex(t *testing.T) {
	tests := map[string]func(t *testing.T, root string){
		"a refused attempt": func(t *testing.T, root string) { addAttempt(t, root, refusedBeforeAnything) },
		"a passed attempt": func(t *testing.T, root string) {
			addAttempt(t, root, func(*evidence.Summary) {})
		},
		"an empty directory": func(t *testing.T, root string) {
			if err := os.Mkdir(filepath.Join(root, refusedRunID), 0o700); err != nil {
				t.Fatal(err)
			}
		},
		"a link to a bundle": func(t *testing.T, root string) {
			if err := os.Symlink(filepath.Join(root, vmRunID), filepath.Join(root, refusedRunID)); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, leaveOut := range tests {
		t.Run(name, func(t *testing.T) {
			root, manifest := buildCandidate(t, nil)
			leaveOut(t, root)
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) || !strings.Contains(out, notIndexed) ||
				!strings.Contains(out, "- "+refusedRunID+"\n") {
				t.Fatalf("an attempt left out of the index did not make the candidate No-Go:\n%s", out)
			}
		})
	}
}

// A regular file next to the bundles, such as the index itself, is not an
// attempt, and the manual gate still says that an attempt whose bundle was
// not given cannot be detected.
func TestVerifierIgnoresFilesBesideTheBundles(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	writeJSON(t, filepath.Join(root, "index.json"), manifest)
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) || strings.Contains(out, notIndexed) {
		t.Fatalf("a file beside the bundles changed the verdict:\n%s", out)
	}
	if !strings.Contains(out, "attempts refused before they created anything included") ||
		!strings.Contains(out, "cannot be detected here") {
		t.Errorf("the manual gate does not name every attempt:\n%s", out)
	}
}
