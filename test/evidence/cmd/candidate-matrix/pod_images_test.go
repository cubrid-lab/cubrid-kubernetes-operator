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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	// The fixture's Kind run keeps its cluster snapshots under S02, as the
	// runner writes them: an index naming one file per source and checkpoint.
	snapshotScenario    = "S02"
	snapshotIndex       = "S02/cluster/index.json"
	operatorSnapshot    = "S02/cluster/before-fault/operator-pods.json"
	databaseSnapshot    = "S02/cluster/before-fault/pods.json"
	laterDatabase       = "S02/cluster/after-verdict/pods.json"
	managerRepository   = "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/manager@"
	instanceRepository  = "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager@"
	otherDigest         = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
	kindRunCheck        = "| " + kindRunID + " | kind | kind | "
	digestsNotCandidate = "the image digests are not the candidate's: "
)

// podContainer is a container status as a Pod snapshot stores it.
type podContainer struct {
	Name      string         `json:"name"`
	Ready     bool           `json:"ready"`
	Started   bool           `json:"started"`
	Image     string         `json:"image,omitempty"`
	ImageID   string         `json:"imageID,omitempty"`
	State     map[string]any `json:"state"`
	LastState map[string]any `json:"lastState"`
}

// startedContainer is a container status of a running container, with the
// image ID the kubelet reports once the container has started.
func startedContainer(name, imageID string) podContainer {
	return podContainer{Name: name, Ready: true, Started: true, ImageID: imageID,
		Image: "sha256:" + strings.Repeat("b", 64), LastState: map[string]any{},
		State: map[string]any{"running": map[string]any{"startedAt": "2026-12-10T01:00:00Z"}}}
}

// waitingContainer is a container that has not started yet: the kubelet
// reports no image ID for it.
func waitingContainer(name string) podContainer {
	return podContainer{Name: name, Image: instanceRepository + candidateCUBRID, LastState: map[string]any{},
		State: map[string]any{"waiting": map[string]any{"reason": "PodInitializing"}}}
}

func snapshotPodOf(name string, init []podContainer, containers ...podContainer) map[string]any {
	return map[string]any{"metadata": map[string]any{"name": name},
		"status": map[string]any{"phase": "Running", "initContainerStatuses": init, "containerStatuses": containers}}
}

// writeSnapshot writes one Pod snapshot in the form StateBundle stores it.
func writeSnapshot(t *testing.T, dir, rel, source string, pods ...map[string]any) {
	t.Helper()
	writeJSON(t, filepath.Join(dir, rel), map[string]any{"source": source, "checkpoint": "before-fault",
		"collectedAt": "2026-12-10T01:00:00Z", "clock": evidence.ClockRunner, "items": pods})
}

// writePodSnapshots writes the fixture's snapshots on the candidate's images:
// an Operator Pod running the manager, a database Pod whose init container
// finished, one running database Pod and, in a later checkpoint, a database
// Pod whose broker has not started and so has no image ID yet. The later
// checkpoint has no Operator Pod, as when it was absent, so no file.
func writePodSnapshots(t *testing.T, dir string) {
	t.Helper()
	manager, instance := managerRepository+candidateOperator, instanceRepository+candidateCUBRID
	writeSnapshot(t, dir, operatorSnapshot, evidence.StateOperatorPods,
		snapshotPodOf("controller-manager-0", nil, startedContainer("manager", manager)))
	finished := startedContainer("wait-for-peer", instance)
	finished.Started, finished.State = false, map[string]any{"terminated": map[string]any{"exitCode": 0}}
	writeSnapshot(t, dir, databaseSnapshot, evidence.StatePods,
		snapshotPodOf("hab-0", []podContainer{finished}, startedContainer("cubrid", instance),
			startedContainer("broker", instance)))
	writeSnapshot(t, dir, laterDatabase, evidence.StatePods,
		snapshotPodOf("hab-1", nil, startedContainer("cubrid", instance), waitingContainer("broker")))
	at := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	source := func(name, file string) evidence.StateSource {
		s := evidence.StateSource{Source: name, File: file, Status: evidence.LogCollected, StartedAt: at, FinishedAt: at}
		if file == "" {
			s.Status = evidence.LogEmpty
		}
		return s
	}
	writeJSON(t, filepath.Join(dir, snapshotIndex), evidence.StateIndex{SchemaVersion: "1",
		Scenario: snapshotScenario, Cluster: "hab", Namespace: "cubrid-ha", Checkpoints: []evidence.StateCheckpoint{
			{Name: "before-fault", StartedAt: at, FinishedAt: at, Sources: []evidence.StateSource{
				source(evidence.StatePods, databaseSnapshot), source(evidence.StateOperatorPods, operatorSnapshot)}},
			{Name: "after-verdict", StartedAt: at, FinishedAt: at, Sources: []evidence.StateSource{
				source(evidence.StatePods, laterDatabase), source(evidence.StateOperatorPods, "")}},
		}})
}

// A Kind run whose Pod snapshots show the candidate's images, with a
// container that had not started yet and so has no image ID, stays Go.
func TestVerifierAcceptsPodSnapshotsOfTheCandidateImages(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) || !strings.Contains(out, kindRunCheck+"MATCHING CANDIDATE |") {
		t.Fatalf("the Kind run on the candidate's images is not Go:\n%s", out)
	}
	if row := requiredRow(t, out, gracefulKey); !strings.Contains(row, "| GO |") {
		t.Errorf("S03 graceful of the Kind run is not Go: %s", row)
	}
}

// summary.json and the index can be rewritten together to name other image
// digests; the Pod snapshots of the same bundle still show what ran, so the
// Kind run is No-Go and the reason names the image with both digests. A
// snapshot the snapshot index names must be in the bundle, every started
// container must report a digest, and the run must show both images running.
func TestVerifierBlocksKindRunsWhosePodSnapshotsDisagree(t *testing.T) {
	rewrite := func(rel, source string, pods ...map[string]any) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) { writeSnapshot(t, dir, rel, source, pods...) }
	}
	tests := []struct {
		name     string
		operator string // the digest summary.json and the index name for the manager
		cubrid   string
		change   func(t *testing.T, dir string)
		want     string
	}{
		{"summary.json and index name another manager image", otherDigest, candidateCUBRID, nil,
			digestsNotCandidate + "the Pod snapshot " + operatorSnapshot + " shows container manager of Pod " +
				"controller-manager-0 on the manager image " + candidateOperator + ", expected " + otherDigest},
		{"summary.json and index name another Instance Manager image", candidateOperator, otherDigest, nil,
			digestsNotCandidate + "the Pod snapshot " + databaseSnapshot + " shows container wait-for-peer of Pod " +
				"hab-0 on the Instance Manager image " + candidateCUBRID + ", expected " + otherDigest},
		{"a snapshot the index names is missing", candidateOperator, candidateCUBRID,
			func(t *testing.T, dir string) {
				if err := os.Remove(filepath.Join(dir, laterDatabase)); err != nil {
					t.Fatal(err)
				}
			}, "the Pod snapshot " + laterDatabase + " that " + snapshotIndex + " names is missing"},
		{"a running container reports no image ID", candidateOperator, candidateCUBRID,
			rewrite(laterDatabase, evidence.StatePods, snapshotPodOf("hab-1", nil, startedContainer("cubrid", ""))),
			"the Pod snapshot " + laterDatabase + " shows container cubrid of Pod hab-1 started with no image ID, " +
				"so the Instance Manager image it ran is not recorded"},
		{"an image ID in no digest form", candidateOperator, candidateCUBRID,
			rewrite(operatorSnapshot, evidence.StateOperatorPods, snapshotPodOf("controller-manager-0", nil,
				startedContainer("manager", "docker-pullable://"+managerRepository+candidateOperator))),
			"the Pod snapshot " + operatorSnapshot + " shows container manager of Pod controller-manager-0 with an " +
				"image ID in no digest form, so the manager image it ran is not recorded"},
		{"a restarted container waiting again", candidateOperator, candidateCUBRID,
			func(t *testing.T, dir string) {
				restarted := waitingContainer("cubrid")
				restarted.LastState = map[string]any{"terminated": map[string]any{"exitCode": 1}}
				writeSnapshot(t, dir, laterDatabase, evidence.StatePods, snapshotPodOf("hab-1", nil, restarted))
			}, "the Pod snapshot " + laterDatabase + " shows container cubrid of Pod hab-1 started with no image ID"},
		{"no manager container started", candidateOperator, candidateCUBRID,
			rewrite(operatorSnapshot, evidence.StateOperatorPods,
				snapshotPodOf("controller-manager-0", nil, waitingContainer("manager"))),
			"the Pod snapshots show no started container of the manager image"},
		{"a database Pod on another image", candidateOperator, candidateCUBRID,
			rewrite(laterDatabase, evidence.StatePods,
				snapshotPodOf("hab-1", nil, startedContainer("cubrid", instanceRepository+otherDigest))),
			digestsNotCandidate + "the Pod snapshot " + laterDatabase + " shows container cubrid of Pod hab-1 on " +
				"the Instance Manager image " + otherDigest + ", expected " + candidateCUBRID},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
				for i := range runs {
					runs[i].Environment.OperatorImageDigest = tc.operator
					runs[i].Environment.CubridImageDigest = tc.cubrid
				}
			})
			manifest.Candidate.Operator, manifest.Candidate.CUBRID = tc.operator, tc.cubrid
			if tc.change != nil {
				tc.change(t, filepath.Join(root, kindRunID))
			}
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) {
				t.Fatalf("not No-Go:\n%s", out)
			}
			if !strings.Contains(out, kindRunCheck+"NO-GO: "+tc.want) {
				t.Errorf("the Kind run check does not say %q:\n%s", tc.want, out)
			}
			if row := requiredRow(t, out, gracefulKey); !strings.Contains(row, "| NO-GO |") {
				t.Errorf("S03 graceful of the Kind run is not No-Go: %s", row)
			}
			if row := requiredRow(t, out, powerOffKey); !strings.Contains(row, "| GO |") {
				t.Errorf("the VM-lab run, which has no Pod snapshots to check, changed: %s", row)
			}
		})
	}
}

// A Kind run must keep its Pod snapshots: one whose snapshot index was left
// out of the index shows no running image, and is No-Go, not skipped.
func TestVerifierBlocksKindRunsWithoutPodSnapshots(t *testing.T) {
	root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
		sc := scenarioOf(runs, kindRunID, snapshotScenario)
		sc.Evidence = sc.Evidence[:len(sc.Evidence)-1]
	})
	out, ok := runVerifier(t, root, manifest, v01Families)
	want := "the Pod snapshots show no started container of the manager image"
	if ok || !strings.Contains(out, kindRunCheck+"NO-GO: "+want) {
		t.Fatalf("a Kind run without Pod snapshots is not No-Go for that reason:\n%s", out)
	}
}

// The summary.json refusal names each image that differs, with the digest
// the candidate expects and the one recorded.
func TestVerifierNamesTheImageThatIsNotTheCandidates(t *testing.T) {
	manager := "summary.json records the manager image " + otherDigest + ", expected " + candidateOperator
	instance := "summary.json records the Instance Manager image " + otherDigest + ", expected " + candidateCUBRID
	swappedManager := "summary.json records the manager image " + candidateCUBRID + ", expected " + candidateOperator
	swappedInstance := "summary.json records the Instance Manager image " + candidateOperator + ", expected " +
		candidateCUBRID
	tests := []struct {
		name       string
		operator   string
		cubrid     string
		want, deny string
	}{
		{"manager", managerRepository + otherDigest, candidateCUBRID, manager, "Instance Manager image"},
		{"Instance Manager", candidateOperator, otherDigest, instance, "the manager image"},
		{"swapped", candidateCUBRID, candidateOperator, swappedManager + "; " + swappedInstance, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, func(runs []evidence.Summary) {
				runs[1].Environment.OperatorImageDigest, runs[1].Environment.CubridImageDigest = tc.operator, tc.cubrid
			})
			out, ok := runVerifier(t, root, manifest, v01Families)
			check := "| " + powerOffRunID + " | vm-lab | lab-installed-ha-s04 | NO-GO: " + digestsNotCandidate
			if ok || !strings.Contains(out, check+tc.want+" |") {
				t.Fatalf("the run check does not say %q:\n%s", tc.want, out)
			}
			if tc.deny != "" && strings.Contains(out, check+tc.want+"; ") {
				t.Errorf("the run check also names the %s, which matches", tc.deny)
			}
		})
	}
}
