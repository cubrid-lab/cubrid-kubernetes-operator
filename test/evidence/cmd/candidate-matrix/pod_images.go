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
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// maxSnapshotBytes bounds what the verifier reads of one cluster snapshot
// file; the runner stores far less (StateLimits.SourceBytes).
const maxSnapshotBytes = 16 << 20

const (
	managerImage         = "manager"
	instanceManagerImage = "Instance Manager"
)

// snapshotContainer is the part of a container status in a Pod snapshot the
// image check reads. A state is a map so that any recorded state counts.
type snapshotContainer struct {
	Name      string                     `json:"name"`
	Started   *bool                      `json:"started"`
	ImageID   string                     `json:"imageID"`
	State     map[string]json.RawMessage `json:"state"`
	LastState map[string]json.RawMessage `json:"lastState"`
}

// ran reports whether the container had started when the snapshot was
// taken: before that the kubelet reports no image ID yet.
func (c snapshotContainer) ran() bool {
	has := func(state map[string]json.RawMessage) bool {
		_, running := state["running"]
		_, terminated := state["terminated"]
		return running || terminated
	}
	return (c.Started != nil && *c.Started) || has(c.State) || has(c.LastState)
}

type snapshotPod struct {
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Status struct {
		InitContainerStatuses []snapshotContainer `json:"initContainerStatuses"`
		ContainerStatuses     []snapshotContainer `json:"containerStatuses"`
	} `json:"status"`
}

// podImageProblem cross-checks a Kind run's image identities against the
// image IDs the kubelet reported in the run's own Pod snapshots, or returns
// "". summary.json and the index can be rewritten together; the snapshots
// they do not list by digest still show what ran. Every snapshot of the
// Operator's Pods (operator-pods) and of the database Pods (pods) that an
// indexed snapshot index (<scenario>/cluster/index.json) names must be in
// the bundle. In it, every manager container of an Operator Pod must report
// the candidate's manager digest, and every container of a database Pod the
// candidate's Instance Manager digest, once it has started; a container that
// has not started yet reports no image ID and is skipped. The run must show
// at least one started container of each image. Only the digest part of an
// image ID is compared, as for summary.json.
func podImageProblem(root *os.Root, c candidate, files []indexedFile) string {
	seen := map[string]bool{}
	for _, file := range files {
		if file.SHA256 == evidence.Unknown || path.Base(file.Path) != "index.json" ||
			path.Base(path.Dir(file.Path)) != "cluster" {
			continue
		}
		var state evidence.StateIndex
		if err := readSnapshot(root, file.Path, &state); err != nil {
			return "the cluster snapshot index " + file.Path + " could not be read"
		}
		for _, checkpoint := range state.Checkpoints {
			for _, source := range checkpoint.Sources {
				if source.File == "" || (source.Source != evidence.StatePods &&
					source.Source != evidence.StateOperatorPods) {
					continue
				}
				if problem := snapshotImageProblem(root, c, source, file.Path, seen); problem != "" {
					return problem
				}
			}
		}
	}
	for _, image := range []string{managerImage, instanceManagerImage} {
		if !seen[image] {
			return "the Pod snapshots show no started container of the " + image + " image, so the recorded " +
				"image digests cannot be checked against what ran"
		}
	}
	return ""
}

// snapshotImageProblem checks one Pod snapshot a snapshot index names.
func snapshotImageProblem(root *os.Root, c candidate, source evidence.StateSource, indexPath string,
	seen map[string]bool) string {
	var snapshot struct {
		Items *[]snapshotPod `json:"items"`
	}
	if err := readSnapshot(root, source.File, &snapshot); err != nil || snapshot.Items == nil {
		if _, statErr := root.Stat(source.File); statErr != nil {
			return "the Pod snapshot " + source.File + " that " + indexPath + " names is missing"
		}
		return "the Pod snapshot " + source.File + " could not be read"
	}
	for _, pod := range *snapshot.Items {
		for _, container := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
			image, want := instanceManagerImage, c.CUBRID
			if source.Source == evidence.StateOperatorPods {
				if container.Name != "manager" {
					continue
				}
				image, want = managerImage, c.Operator
			}
			where := fmt.Sprintf("the Pod snapshot %s shows container %s of Pod %s", source.File, container.Name,
				pod.Metadata.Name)
			found := imageDigest(container.ImageID)
			switch {
			case container.ImageID == "" && !container.ran():
				continue
			case container.ImageID == "":
				return where + " started with no image ID, so the " + image + " image it ran is not recorded"
			case found == "":
				return where + " with an image ID in no digest form, so the " + image + " image it ran is " +
					"not recorded"
			case found != want:
				return fmt.Sprintf("the image digests are not the candidate's: %s on the %s image %s, expected %s",
					where, image, found, want)
			}
			seen[image] = true
		}
	}
	return ""
}

// readSnapshot decodes one JSON file of the bundle, up to maxSnapshotBytes.
func readSnapshot(root *os.Root, name string, v any) error {
	f, err := root.Open(name)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxSnapshotBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxSnapshotBytes {
		return fmt.Errorf("%s is larger than %d bytes", name, maxSnapshotBytes)
	}
	return json.Unmarshal(data, v)
}

// imageDifference names each image whose recorded digest is not the
// candidate's, with both digests.
func imageDifference(recorded, c images) string {
	var parts []string
	if got := imageDigest(recorded.Operator); got != c.Operator {
		parts = append(parts, fmt.Sprintf("summary.json records the %s image %s, expected %s", managerImage, got,
			c.Operator))
	}
	if got := imageDigest(recorded.CUBRID); got != c.CUBRID {
		parts = append(parts, fmt.Sprintf("summary.json records the %s image %s, expected %s", instanceManagerImage,
			got, c.CUBRID))
	}
	return strings.Join(parts, "; ")
}
