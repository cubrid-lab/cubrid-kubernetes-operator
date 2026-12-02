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
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/utils"
)

// Candidate mode runs the suite on a release candidate's registry images
// instead of images built from the checkout. It is selected by setting both
// variables, each to a repository pinned by digest
// (registry/repository@sha256:<64 lowercase hex>). Then nothing of the
// manager or the Instance Manager is built or loaded with `kind load`: the
// Kind nodes pull the images by digest, so the Pods run the registry's own
// manifest, and the summary records the image IDs the Pods report. Without
// either variable the suite builds and loads its images as before.
//
// The test-only images, the fake Instance Manager and the workload client,
// are never candidate images: they are built and loaded locally in both modes
// and never recorded as the run's images.
const (
	candidateManagerEnv         = "E2E_CANDIDATE_MANAGER_IMAGE"
	candidateInstanceManagerEnv = "E2E_CANDIDATE_INSTANCE_MANAGER_IMAGE"
)

// candidateImages are the two images of a candidate, each a repository pinned
// by digest.
type candidateImages struct{ Manager, InstanceManager string }

// candidate is set when the run is in candidate mode, before the suite starts.
var candidate *candidateImages

// candidateImagesFrom reads candidate mode from the environment. Neither
// variable set is the default mode (nil, nil). Anything else must be both
// images pinned by digest in different repositories; otherwise the error says
// what is wrong, and the run must not start: a candidate run never falls back
// to a local build or to a tag.
func candidateImagesFrom(getenv func(string) string) (*candidateImages, error) {
	manager, instanceManager := getenv(candidateManagerEnv), getenv(candidateInstanceManagerEnv)
	if manager == "" && instanceManager == "" {
		return nil, nil
	}
	if manager == "" || instanceManager == "" {
		return nil, fmt.Errorf("candidate mode needs both %s and %s; only one is set",
			candidateManagerEnv, candidateInstanceManagerEnv)
	}
	for name, ref := range map[string]string{candidateManagerEnv: manager, candidateInstanceManagerEnv: instanceManager} {
		if strings.Count(ref, "@") != 1 || !evidence.ValidDigestImage(ref) {
			return nil, fmt.Errorf("%s=%q is not an image pinned by digest: it must be "+
				"registry/repository@sha256:<64 lowercase hex>, with no tag", name, ref)
		}
	}
	managerRepo, _, _ := strings.Cut(manager, "@")
	imRepo, _, _ := strings.Cut(instanceManager, "@")
	if managerRepo == imRepo {
		return nil, fmt.Errorf("%s and %s name the same repository %q; the manager and the "+
			"Instance Manager are different images", candidateManagerEnv, candidateInstanceManagerEnv, managerRepo)
	}
	return &candidateImages{Manager: manager, InstanceManager: instanceManager}, nil
}

// useCandidateImages selects the images the suite deploys: the candidate's
// in candidate mode, the local ones otherwise.
func useCandidateImages(images *candidateImages) {
	candidate = images
	if images != nil {
		managerImage, instanceManagerImage = images.Manager, images.InstanceManager
	}
}

// cubridImageFields splits an image into the repository and tag fields of a
// CubridCluster. An image pinned by digest is the repository alone, with no
// tag, as the API requires; any other image needs a tag.
func cubridImageFields(ref string) (repository, tag string, err error) {
	if strings.Contains(ref, "@") {
		return ref, "", nil
	}
	slash := strings.LastIndex(ref, "/")
	colon := strings.LastIndex(ref, ":")
	if colon <= slash || colon == len(ref)-1 {
		return "", "", fmt.Errorf("image %q has neither a tag nor a digest", ref)
	}
	return ref[:colon], ref[colon+1:], nil
}

// instanceManagerImageFields are the CubridCluster image fields of the
// Instance Manager image the run uses.
func instanceManagerImageFields() (repository, tag string) {
	repository, tag, err := cubridImageFields(instanceManagerImage)
	ExpectWithOffset(2, err).NotTo(HaveOccurred())
	return repository, tag
}

// runningImages are the image IDs the kubelet reported for the containers
// that ran a candidate image.
type runningImages struct{ manager, instanceManager []string }

// containerImage is a container's image as its Pod spec requested it and the
// image ID the kubelet reported for it.
type containerImage struct{ Image, ImageID string }

// containerImages reads the containers, init containers included, of a
// `kubectl get pods -o json` listing. The requested image comes from the
// spec: the status's image field may name the image differently.
func containerImages(podList []byte) ([]containerImage, error) {
	type container struct {
		Name    string `json:"name"`
		Image   string `json:"image"`
		ImageID string `json:"imageID"`
	}
	var list struct {
		Items []struct {
			Spec struct {
				Containers     []container `json:"containers"`
				InitContainers []container `json:"initContainers"`
			} `json:"spec"`
			Status struct {
				ContainerStatuses     []container `json:"containerStatuses"`
				InitContainerStatuses []container `json:"initContainerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(podList, &list); err != nil {
		return nil, err
	}
	var out []containerImage
	for _, pod := range list.Items {
		for _, pair := range [][2][]container{{pod.Spec.Containers, pod.Status.ContainerStatuses},
			{pod.Spec.InitContainers, pod.Status.InitContainerStatuses}} {
			for _, spec := range pair[0] {
				for _, status := range pair[1] {
					if status.Name == spec.Name {
						out = append(out, containerImage{Image: spec.Image, ImageID: status.ImageID})
					}
				}
			}
		}
	}
	return out, nil
}

// observe adds the image IDs of the containers that run a candidate image. A
// container that has not started has no image ID and adds nothing.
func (r *runningImages) observe(images *candidateImages, containers []containerImage) {
	if images == nil {
		return
	}
	for _, c := range containers {
		id := strings.TrimSpace(c.ImageID)
		if id == "" {
			continue
		}
		switch c.Image {
		case images.Manager:
			if !slices.Contains(r.manager, id) {
				r.manager = append(r.manager, id)
			}
		case images.InstanceManager:
			if !slices.Contains(r.instanceManager, id) {
				r.instanceManager = append(r.instanceManager, id)
			}
		}
	}
}

// problems compares what ran with what was requested. Only the digest is
// compared: a node may report the repository differently. The manager must
// have been seen running; the Instance Manager only when a scenario put it on
// the nodes. In the default mode there is nothing to compare.
func (r runningImages) problems(images *candidateImages, instanceManagerUsed bool) []string {
	if images == nil {
		return nil
	}
	var problems []string
	check := func(name, requested string, ids []string, required bool) {
		_, want, _ := strings.Cut(requested, "@")
		if len(ids) == 0 {
			if required {
				problems = append(problems, fmt.Sprintf("candidate mode: no Pod was seen running the %s image %s, "+
					"so the image that ran is unknown", name, requested))
			}
			return
		}
		for _, id := range ids {
			if _, got, found := strings.Cut(id, "@"); !found || got != want || !evidence.ValidDigestImage(id) {
				problems = append(problems, fmt.Sprintf("candidate mode: the %s image requested as %s ran as %q, "+
					"not the requested digest %s", name, requested, id, want))
			}
		}
	}
	check("manager", images.Manager, r.manager, true)
	check("Instance Manager", images.InstanceManager, r.instanceManager, instanceManagerUsed)
	return problems
}

// recordedImage is the image ID to record: the one every observation agrees
// on, or "" when there was none or they differ.
func recordedImage(ids []string) string {
	if len(ids) == 0 || slices.ContainsFunc(ids, func(id string) bool { return id != ids[0] }) {
		return ""
	}
	return ids[0]
}

var (
	runningMu sync.Mutex
	running   runningImages
)

// observeCandidateImages records the image IDs of the candidate images that
// the Pods of namespace run now. It does nothing in the default mode. A read
// that fails records nothing; the run then fails if the image was never seen.
func observeCandidateImages(namespace string) {
	if candidate == nil {
		return
	}
	// Standard output only: a warning kubectl prints must not break the JSON.
	out, err := exec.Command("kubectl", "-n", namespace, "get", "pods", "--request-timeout=10s", "-o", "json").Output()
	var containers []containerImage
	if err == nil {
		containers, err = containerImages(out)
	}
	if err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "warning: could not read the image IDs of the Pods in %s: %v\n", namespace, err)
		return
	}
	runningMu.Lock()
	defer runningMu.Unlock()
	running.observe(candidate, containers)
	_, _ = fmt.Fprintf(GinkgoWriter, "candidate images running in %s: manager %v, Instance Manager %v\n",
		namespace, running.manager, running.instanceManager)
}

// pullCandidateImage pulls a candidate image by digest on every Kind node.
func pullCandidateImage(ref string) error {
	By("pulling the candidate image " + ref + " by digest on the Kind nodes")
	return utils.PullImageOnKindNodes(ref)
}
