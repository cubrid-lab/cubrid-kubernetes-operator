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
	"path/filepath"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

var memberSides = []string{memberKey, "membersAfter"}

const (
	workloadRepository = "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/workload-client@"
	otherWorkload      = "sha256:7777777777777777777777777777777777777777777777777777777777777777"
	memberKey          = "members"
	notSamePods        = "not the same Pods"
	notThreeMembers    = "which are not 3 distinct members"
	labRunCheck        = "| " + powerOffRunID + " | vm-lab | lab-installed-ha-s04 | NO-GO: "
)

// labRecordJSON is the part of a VM-lab run's LAB01/record.json (LAB00 for the
// two smoke lanes) the verifier reads, for a harness built from the
// candidate's commit on a clean tree and Pods on the candidate's images. The
// other fields of the real record are not needed here.
func labRecordJSON(lane, operator, cubrid string, change func(map[string]any)) []byte {
	pod := func(name, repository, digest string) map[string]any {
		return map[string]any{"pod": name, "uid": "u-" + name, "node": "node-1", "imageID": repository + digest}
	}
	manager := func() map[string]any {
		return map[string]any{"deploymentUID": "d", "pods": []any{
			pod("controller-manager-0", managerRepository, imageDigest(operator))}}
	}
	member := func(name string) any { return pod(name, instanceRepository, imageDigest(cubrid)) }
	record := map[string]any{
		"harnessBuild": map[string]any{"revision": candidateCommit, "modified": "false", "goVersion": "go1.26.0"},
		"operator":     manager(), "operatorAfter": manager(),
	}
	if lane == "lab-installed-smoke" || lane == "lab-preallocated-component-smoke" {
		record["database"] = member("standalone-0")
	} else {
		record["expectedWorkloadImage"] = workloadRepository + candidateWorkload
		record["members"] = []any{member("hab-0"), member("hab-1"), member("hab-2")}
		record["membersAfter"] = []any{member("hab-0"), member("hab-1"), member("hab-2")}
	}
	if change != nil {
		change(record)
	}
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		panic(err)
	}
	return append(data, '\n')
}

// rewriteLabRecord replaces the power-off run's record file with the one change makes of
// the usual one and indexes the new bytes, so that only the record's content
// differs from an accepted run.
func rewriteLabRecord(t *testing.T, root string, manifest *index, file string, change func(map[string]any)) {
	t.Helper()
	const runID = powerOffRunID
	var source run
	for _, r := range manifest.Runs {
		if r.ID == runID {
			source = r
		}
	}
	entry := indexEntry(t, manifest, runID, file)
	*entry = writeFile(t, filepath.Join(root, runID), file,
		labRecordJSON(source.Lane, source.Environment.Operator, source.Environment.CUBRID, change))
}

// requireRunNoGo checks that the run's row of the report is No-Go with the
// reason, and that the candidate is No-Go.
func requireRunNoGo(t *testing.T, root string, manifest index, want ...string) {
	t.Helper()
	out, ok := runVerifier(t, root, manifest, v01Families)
	if ok || !strings.Contains(out, overallNoGo) {
		t.Fatalf("the candidate is not No-Go:\n%s", out)
	}
	if !strings.Contains(out, labRunCheck) {
		t.Fatalf("the VM-lab run is not shown as No-Go:\n%s", out)
	}
	for _, text := range want {
		if !strings.Contains(out, text) {
			t.Errorf("the report does not say %q:\n%s", text, out)
		}
	}
}

// A VM-lab run whose record holds the candidate's workload client, a clean
// harness built from the candidate's commit and Pods on the candidate's
// images stays Go, including when the Pod image IDs are bare digests.
func TestVerifierAcceptsALabRecordOfTheCandidate(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	rewriteLabRecord(t, root, &manifest, haRecordPath, func(r map[string]any) {
		r["operator"].(map[string]any)["pods"].([]any)[0].(map[string]any)["imageID"] = candidateOperator
		r[memberKey].([]any)[0].(map[string]any)["imageID"] = candidateCUBRID
	})
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("a record of the candidate is not Go:\n%s", out)
	}
}

// The same three members in another order, before and after, are accepted:
// the check compares the Pods, not their order.
func TestVerifierAcceptsReorderedLabMembers(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	rewriteLabRecord(t, root, &manifest, haRecordPath, func(r map[string]any) {
		after := r["membersAfter"].([]any)
		after[0], after[2] = after[2], after[0]
	})
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("members in another order are not Go:\n%s", out)
	}
}

// Each of these changes one observation of the record and keeps everything
// else the candidate's, so the refusal comes from that observation alone and
// names it.
func TestVerifierRefusesALabRecordThatDiffersFromTheCandidate(t *testing.T) {
	setBuild := func(key, value string) func(map[string]any) {
		return func(r map[string]any) { r["harnessBuild"].(map[string]any)[key] = value }
	}
	otherCommit := strings.Repeat("d", 40)
	tests := map[string]struct {
		change func(map[string]any)
		want   string
	}{
		"another workload client image": {func(r map[string]any) {
			r["expectedWorkloadImage"] = workloadRepository + otherWorkload
		}, "workload client image " + otherWorkload + ", expected " + candidateWorkload},
		"a workload client image by tag": {func(r map[string]any) {
			r["expectedWorkloadImage"] = "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/workload-client:main"
		}, "no workload client image digest"},
		"no workload client image": {func(r map[string]any) { delete(r, "expectedWorkloadImage") },
			"no workload client image digest"},
		"a harness built from another commit": {setBuild("revision", otherCommit),
			"harnessBuild revision " + otherCommit + ", but the candidate commit is " + candidateCommit},
		"an unknown harness revision": {setBuild("revision", "unknown"), "harnessBuild revision \"unknown\""},
		"no harness revision":         {func(r map[string]any) { delete(r, "harnessBuild") }, "harnessBuild revision \"\""},
		"a modified harness tree":     {setBuild("modified", "true"), "harnessBuild modified \"true\""},
		"an unknown modified flag":    {setBuild("modified", "unknown"), "harnessBuild modified \"unknown\""},
		"no manager observation": {func(r map[string]any) {
			r["operator"] = map[string]any{"deploymentUID": "d", "pods": []any{}}
		}, "no manager Pod observation in operator"},
		"no manager observation after": {func(r map[string]any) { delete(r, "operatorAfter") },
			"no manager Pod observation in operatorAfter"},
		"another manager image": {func(r map[string]any) {
			r["operatorAfter"].(map[string]any)["pods"].([]any)[0].(map[string]any)["imageID"] =
				managerRepository + otherDigest
		}, "manager image " + otherDigest + ", expected " + candidateOperator},
		"a manager image ID in no digest form": {func(r map[string]any) {
			r["operator"].(map[string]any)["pods"].([]any)[0].(map[string]any)["imageID"] = "docker://abc"
		}, "in no digest form"},
		"no member observation": {func(r map[string]any) { r[memberKey] = []any{} },
			"no Instance Manager Pod observation in members"},
		"no member observation after": {func(r map[string]any) { delete(r, "membersAfter") },
			"no Instance Manager Pod observation in membersAfter"},
		"another Instance Manager image on one member": {func(r map[string]any) {
			r["membersAfter"].([]any)[2].(map[string]any)["imageID"] = instanceRepository + otherDigest
		}, "Instance Manager image " + otherDigest + ", expected " + candidateCUBRID},
		"a modified flag that is a JSON boolean": {func(r map[string]any) {
			r["harnessBuild"].(map[string]any)["modified"] = false
		}, "could not be read"},
		"a key twice in different cases": {func(r map[string]any) {
			r["harnessBuild"].(map[string]any)["Revision"] = candidateCommit
		}, "twice, or in two cases"},
		"members after that are other Pods": {func(r map[string]any) {
			r["membersAfter"].([]any)[2].(map[string]any)["pod"] = "hab-9"
		}, notSamePods},
		"members after that miss a Pod": {func(r map[string]any) {
			r["membersAfter"] = r["membersAfter"].([]any)[:2]
		}, notThreeMembers},
		"a member replaced under the same name": {func(r map[string]any) {
			r["membersAfter"].([]any)[0].(map[string]any)["uid"] = "u-replaced"
		}, notSamePods},
		"one member on both sides": {func(r map[string]any) {
			r[memberKey], r["membersAfter"] = r[memberKey].([]any)[:1], r["membersAfter"].([]any)[:1]
		}, notThreeMembers},
		"two members on both sides": {func(r map[string]any) {
			r[memberKey], r["membersAfter"] = r[memberKey].([]any)[:2], r["membersAfter"].([]any)[:2]
		}, notThreeMembers},
		"a member repeated on both sides": {func(r map[string]any) {
			for _, side := range memberSides {
				pods := r[side].([]any)
				pods[1], pods[2] = pods[0], pods[0]
			}
		}, notThreeMembers},
		"a UID reused for different names on both sides": {func(r map[string]any) {
			for _, side := range memberSides {
				pods := r[side].([]any)
				pods[1].(map[string]any)["uid"] = pods[0].(map[string]any)["uid"]
			}
		}, notThreeMembers},
		"a member without a UID on both sides": {func(r map[string]any) {
			for _, side := range memberSides {
				delete(r[side].([]any)[2].(map[string]any), "uid")
			}
		}, notThreeMembers},
		"a member without a name on both sides": {func(r map[string]any) {
			for _, side := range memberSides {
				r[side].([]any)[2].(map[string]any)["pod"] = ""
			}
		}, "holds no Instance Manager Pod observation"},
		"a member without an image ID": {func(r map[string]any) {
			r[memberKey].([]any)[1].(map[string]any)["imageID"] = ""
		}, "Pod hab-1 with no image ID"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			root, manifest := buildCandidate(t, nil)
			rewriteLabRecord(t, root, &manifest, haRecordPath, tc.change)
			requireRunNoGo(t, root, manifest, tc.want, haRecordPath)
		})
	}
}

// A VM-lab run without the record, with it marked unavailable, with it
// unreadable or with it not a JSON object cannot show its harness or images.
func TestVerifierRefusesAMissingOrUnreadableLabRecord(t *testing.T) {
	tests := map[string]struct {
		change func(t *testing.T, root string, manifest *index)
		want   string
	}{
		"not indexed": {func(t *testing.T, root string, manifest *index) {
			for i := range manifest.Runs {
				if manifest.Runs[i].ID == powerOffRunID {
					for j, f := range manifest.Runs[i].Files {
						if f.Path == haRecordPath {
							manifest.Runs[i].Files = append(manifest.Runs[i].Files[:j], manifest.Runs[i].Files[j+1:]...)
							break
						}
					}
				}
			}
		}, haRecordPath + " is not indexed"},
		"unreadable": {func(t *testing.T, root string, manifest *index) {
			*indexEntry(t, manifest, powerOffRunID, haRecordPath) =
				writeFile(t, filepath.Join(root, powerOffRunID), haRecordPath, []byte("{\"harnessBuild\": {"))
		}, haRecordPath + " could not be read"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			root, manifest := buildCandidate(t, nil)
			tc.change(t, root, &manifest)
			requireRunNoGo(t, root, manifest, tc.want)
		})
	}
}

// The two smoke lanes record LAB00, which runs no workload client: the same
// harness and Pod image checks read it, and no workload client digest.
func TestVerifierChecksTheSmokeLaneRecord(t *testing.T) {
	smoke := func(t *testing.T, change func(map[string]any)) (string, index) {
		root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
			for i := range runs {
				if runs[i].RunID == powerOffRunID {
					runs[i].Lane = "lab-installed-smoke"
					runs[i].Scenarios = []evidence.Scenario{passed("LAB00", "")}
					runs[i].Scenarios[0].Evidence = []string{smokeRecordPath}
				}
			}
		})
		if change != nil {
			rewriteLabRecord(t, root, &manifest, smokeRecordPath, change)
		}
		return root, manifest
	}
	t.Run("the candidate's", func(t *testing.T) {
		root, manifest := smoke(t, nil)
		out, _ := runVerifier(t, root, manifest, v01Families)
		if !strings.Contains(out, "| "+powerOffRunID+" | vm-lab | lab-installed-smoke | MATCHING CANDIDATE |") {
			t.Fatalf("a smoke record of the candidate was refused:\n%s", out)
		}
		if row := recordedRow(t, out, "installed-standalone-sql-smoke"); !strings.Contains(row, "| GO |") {
			t.Errorf("the smoke result of the candidate is not Go: %s", row)
		}
	})
	t.Run("another database image", func(t *testing.T) {
		root, manifest := smoke(t, func(r map[string]any) {
			r["database"].(map[string]any)["imageID"] = instanceRepository + otherDigest
		})
		out, _ := runVerifier(t, root, manifest, v01Families)
		want := smokeRecordPath + " records in database Pod standalone-0 on the Instance Manager image " + otherDigest
		if !strings.Contains(out, want) {
			t.Fatalf("another database image was not named:\n%s", out)
		}
	})
	t.Run("no database observation", func(t *testing.T) {
		root, manifest := smoke(t, func(r map[string]any) { delete(r, "database") })
		out, _ := runVerifier(t, root, manifest, v01Families)
		if !strings.Contains(out, smokeRecordPath+" holds no Instance Manager Pod observation in database") {
			t.Fatalf("a smoke record without database was not refused:\n%s", out)
		}
	})
	t.Run("a modified harness", func(t *testing.T) {
		root, manifest := smoke(t, func(r map[string]any) { r["harnessBuild"].(map[string]any)["modified"] = "true" })
		out, _ := runVerifier(t, root, manifest, v01Families)
		if !strings.Contains(out, smokeRecordPath+" records harnessBuild modified \"true\"") {
			t.Fatalf("a modified harness was not named:\n%s", out)
		}
	})
}

// The index of version 2 names the workload client digest. Version 1 has none
// and is refused, so that no index can skip the comparison it drives.
func TestIndexRequiresTheWorkloadClientDigest(t *testing.T) {
	_, manifest := buildCandidate(t, nil)
	write := func(m index) string {
		path := filepath.Join(t.TempDir(), "index.json")
		writeJSON(t, path, m)
		return path
	}
	old := manifest
	old.Version = "1"
	if _, err := readIndex(write(old)); err == nil || !strings.Contains(err.Error(), "version 1") {
		t.Errorf("an index of version 1 was read: %v", err)
	}
	for name, digest := range map[string]string{"missing": "", "a tag": "workload:main", "short": "sha256:6666"} {
		changed := manifest
		changed.Candidate.Workload = digest
		if _, err := readIndex(write(changed)); err == nil || !strings.Contains(err.Error(), "workload client") {
			t.Errorf("%s workload client digest was read: %v", name, err)
		}
	}
	if _, err := readIndex(write(manifest)); err != nil {
		t.Errorf("the index of the candidate was refused: %v", err)
	}
}

// A key written twice in the record is refused, because the verifier and a
// reader of the file could take different values.
func TestVerifierRefusesADuplicateKeyInALabRecord(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	data := labRecordJSON("lab-installed-ha-s04", candidateOperator, candidateCUBRID, nil)
	text := strings.Replace(string(data), `"modified": "false"`, `"modified": "true", "modified": "false"`, 1)
	if text == string(data) {
		t.Fatal("the record has no modified flag to repeat")
	}
	*indexEntry(t, &manifest, powerOffRunID, haRecordPath) =
		writeFile(t, filepath.Join(root, powerOffRunID), haRecordPath, []byte(text))
	requireRunNoGo(t, root, manifest, "twice, or in two cases")
}

// Two spellings of one key that Go's decoder treats as the same field by
// Unicode case folding are refused even when they do not lowercase to the same
// text: the long s (U+017F) folds with s but lowercases to itself, so the
// verifier and a reader of the file could take different revisions.
func TestVerifierRefusesAUnicodeCaseEquivalentKeyInALabRecord(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	data := string(labRecordJSON("lab-installed-ha-s04", candidateOperator, candidateCUBRID, nil))
	if !strings.Contains(data, `"revision"`) {
		t.Fatal("the record has no harness build revision to repeat")
	}
	// Control: the ordinary record is accepted.
	if out, ok := runVerifier(t, root, manifest, v01Families); !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("the ordinary record is not Go:\n%s", out)
	}
	twin := "\"revi\u017fion\": \"0000000000000000000000000000000000000000\", "
	text := strings.Replace(data, `"revision"`, twin+`"revision"`, 1)
	*indexEntry(t, &manifest, powerOffRunID, haRecordPath) =
		writeFile(t, filepath.Join(root, powerOffRunID), haRecordPath, []byte(text))
	requireRunNoGo(t, root, manifest, "twice, or in two cases")
}

// A run none of whose results could count as Go holds no record to check and
// stays No-Go for its own result, with that reason and not a missing record.
func TestVerifierJudgesARunWithoutAGoResultByItsResults(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	manifest.Runs = append(manifest.Runs, addAttempt(t, root, refusedBeforeAnything))
	out := requireNoGo(t, root, manifest, powerOffKey, refusedRunID+": "+judgedBlocked)
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, refusedRunID) && strings.Contains(line, haRecordPath) {
			t.Errorf("the refused attempt is judged by a missing record: %s", line)
		}
	}
}

// The workload client pin may name a repository of one component, as the
// harness accepts it (evidence.ValidDigestImage); a tag is no pin.
func TestImagePatternReadsWhatTheHarnessPins(t *testing.T) {
	digest := strings.Repeat("a", 64)
	for _, repository := range []string{"client", "ghcr.io/org/client", "localhost:5000/client",
		"registry.example/a/b/c", "client:main", "ghcr.io/Org/client", "user:pw@host/client", "a//b", ""} {
		image := repository + "@sha256:" + digest
		if got, want := imagePattern.MatchString(image), evidence.ValidDigestImage(image); got != want {
			t.Errorf("%q: the verifier reads it as %v, the harness as %v", image, got, want)
		}
	}
	if imageDigest("client:main") != "" {
		t.Error("a tag was read as a digest")
	}
}
