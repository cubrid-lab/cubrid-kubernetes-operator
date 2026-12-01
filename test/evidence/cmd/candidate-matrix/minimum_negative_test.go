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
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// A file the table requires, listed by the result but marked unavailable in
// the release evidence index, is missing evidence. The file stays in the
// bundle with its indexed content, so only its state in the index refuses it.
func TestVerifierBlocksARequiredFileTheIndexMarksUnavailable(t *testing.T) {
	const (
		key  = "ha-broker-access"
		file = "S01/data-check.json"
	)
	root, manifest := buildCandidate(t, nil)
	if !slices.Contains(minimumEvidence[key], file) {
		t.Fatalf("the table does not require %s of %s", file, key)
	}
	if !slices.Contains(listedBy(t, manifest, kindRunID, path.Dir(file)), file) {
		t.Fatalf("the S01 result does not list %s", file)
	}
	if info, err := os.Stat(filepath.Join(root, kindRunID, file)); err != nil || info.Size() == 0 {
		t.Fatalf("%s is not in the bundle: %v", file, err)
	}
	entry := indexEntry(t, &manifest, kindRunID, file)
	entry.State, entry.SHA256, entry.Reason = "unavailable", evidence.Unknown, "the artifact expired"

	requireNoGo(t, root, manifest, key, file+": "+missing)
}

// A result that lists another result's file in place of its own is No-Go and
// names its own missing file, although the listed file is indexed, present
// and not empty. Its own file is in the bundle and indexed too, so only the
// result's list refuses it.
func TestVerifierBlocksAResultThatListsAnotherResultsFile(t *testing.T) {
	tests := []struct {
		name, key, own, donorKey, other string
	}{
		{name: "another variant of S03",
			key:      "ha-primary-pod-recovery-abrupt-later-master",
			own:      "S03/abrupt/replication-state.txt",
			donorKey: "ha-primary-pod-recovery-abrupt-first-member",
			other:    "S03/abrupt-first-member/replication-state.txt"},
		{name: "another scenario",
			key: "ha-broker-access", own: "S01/data-check.json",
			donorKey: "ha-replication", other: "S02/data-check.json"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Each file lies in the directory named after its result.
			scenario, donor := path.Dir(tc.own), path.Dir(tc.other)
			var ownData []byte
			root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
				sc := scenarioOf(runs, kindRunID, scenario)
				i := slices.Index(sc.Evidence, tc.own)
				if i < 0 {
					t.Fatalf("the %s result does not list %s", scenario, tc.own)
				}
				sc.Evidence[i] = tc.other
				for _, run := range runs {
					if run.RunID == kindRunID {
						ownData = syntheticEvidence(run, *sc, tc.own)
					}
				}
			})
			entry := writeFile(t, filepath.Join(root, kindRunID), tc.own, ownData)
			for i := range manifest.Runs {
				if manifest.Runs[i].ID == kindRunID {
					// indexRun adds an entry for each listing of a file, and
					// two results now list the same one.
					seen := map[string]bool{}
					manifest.Runs[i].Files = slices.DeleteFunc(append(manifest.Runs[i].Files, entry),
						func(f indexedFile) bool {
							repeated := seen[f.Path]
							seen[f.Path] = true
							return repeated
						})
				}
			}
			if !slices.Contains(listedBy(t, manifest, kindRunID, donor), tc.other) {
				t.Fatalf("the %s result does not list %s", donor, tc.other)
			}
			indexEntry(t, &manifest, kindRunID, tc.other)
			if info, err := os.Stat(filepath.Join(root, kindRunID, tc.other)); err != nil || info.Size() == 0 {
				t.Fatalf("%s is not in the bundle: %v", tc.other, err)
			}

			out := requireNoGo(t, root, manifest, tc.key, "required evidence "+tc.own+": "+missing)
			if row := requiredRow(t, out, tc.donorKey); !strings.Contains(row, "| GO |") {
				t.Errorf("the result that owns %s is not Go: %s", tc.other, row)
			}
		})
	}
}

// S07 and S15 list open-connection.jsonl, and S03 lists metrics.txt, only when
// the runner wrote it, and the table requires neither. A complete candidate
// without them stays Go. Both are removed here, so this does not rely on the
// fixture leaving them out.
func TestVerifierAcceptsACandidateWithoutTheConditionallyListedFiles(t *testing.T) {
	conditional := func(runID string, sc evidence.Scenario) string {
		switch {
		case strings.HasPrefix(sc.Name(), "S07/") || strings.HasPrefix(sc.Name(), "S15/"):
			return sc.Name() + "/open-connection.jsonl"
		case sc.ID == "S03" && runID == kindRunID:
			return sc.Name() + "/metrics.txt"
		}
		return ""
	}
	absent := map[string][]string{}
	root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
		for i := range runs {
			for j := range runs[i].Scenarios {
				sc := &runs[i].Scenarios[j]
				if file := conditional(runs[i].RunID, *sc); file != "" {
					sc.Evidence = slices.DeleteFunc(sc.Evidence, func(p string) bool { return p == file })
					absent[runs[i].RunID] = append(absent[runs[i].RunID], file)
				}
			}
		}
	})
	for _, want := range []string{
		"S03/abrupt-first-member/metrics.txt", "S03/abrupt/metrics.txt", "S03/graceful/metrics.txt",
	} {
		if !slices.Contains(absent[kindRunID], want) {
			t.Errorf("no result stands for the absent %s", want)
		}
	}
	for _, want := range []string{
		"S07/master-isolated/open-connection.jsonl", "S07/slave-isolated/open-connection.jsonl",
		"S07/higher-rank-isolated/open-connection.jsonl", "S15/drain-slave-node/open-connection.jsonl",
		"S15/drain-master-node/open-connection.jsonl",
	} {
		if !slices.Contains(absent[vmRunID], want) {
			t.Errorf("no result stands for the absent %s", want)
		}
	}
	for _, run := range manifest.Runs {
		for _, file := range absent[run.ID] {
			for _, sc := range run.Scenarios {
				if slices.Contains(sc.Evidence, file) {
					t.Errorf("run %s: a result lists %s", run.ID, file)
				}
			}
			if slices.ContainsFunc(run.Files, func(f indexedFile) bool { return f.Path == file }) {
				t.Errorf("run %s: the index holds %s", run.ID, file)
			}
			if _, err := os.Stat(filepath.Join(root, run.ID, file)); !os.IsNotExist(err) {
				t.Errorf("run %s: the bundle holds %s: %v", run.ID, file, err)
			}
		}
	}
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("a complete candidate without the conditionally listed files was not Go:\n%s", out)
	}
}

// requireNoGo verifies that the candidate is No-Go and that the required row
// of key is No-Go for the wanted reason, and returns the report.
func requireNoGo(t *testing.T, root string, manifest index, key, want string) string {
	t.Helper()
	out, ok := runVerifier(t, root, manifest, v01Families)
	if ok || !strings.Contains(out, overallNoGo) {
		t.Fatalf("not No-Go:\n%s", out)
	}
	if row := requiredRow(t, out, key); !strings.Contains(row, "| NO-GO |") || !strings.Contains(row, want) {
		t.Errorf("row of %s does not say %q: %s", key, want, row)
	}
	return out
}

// listedBy is the evidence the indexed result of a run lists.
func listedBy(t *testing.T, manifest index, runID, name string) []string {
	t.Helper()
	for _, run := range manifest.Runs {
		for _, sc := range run.Scenarios {
			if run.ID == runID && strings.TrimSuffix(sc.ID+"/"+sc.Variant, "/") == name {
				return sc.Evidence
			}
		}
	}
	t.Fatalf("no scenario %s in run %s", name, runID)
	return nil
}

// indexEntry is the index entry of a file of a run.
func indexEntry(t *testing.T, manifest *index, runID, file string) *indexedFile {
	t.Helper()
	for i := range manifest.Runs {
		for j := range manifest.Runs[i].Files {
			if manifest.Runs[i].ID == runID && manifest.Runs[i].Files[j].Path == file {
				return &manifest.Runs[i].Files[j]
			}
		}
	}
	t.Fatalf("%s is not indexed in run %s", file, runID)
	return nil
}
