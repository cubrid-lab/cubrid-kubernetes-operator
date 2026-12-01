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
	"strings"
	"testing"
)

const (
	testManagerDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	testIMDigest      = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	testOtherDigest   = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	testManagerRef    = "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/manager@" + testManagerDigest
	testIMRef         = "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager@" + testIMDigest
)

func envOf(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

// Without either variable the suite builds its images locally, as pull
// request CI does: candidate mode is opt-in.
func TestCandidateImagesUnsetKeepsTheLocalBuild(t *testing.T) {
	got, err := candidateImagesFrom(envOf(nil))
	if err != nil || got != nil {
		t.Fatalf("got %+v, %v; want no candidate images and no error", got, err)
	}
}

// Both images given by repository and SHA-256 digest select candidate mode.
func TestCandidateImagesBothDigestsSelectCandidateMode(t *testing.T) {
	got, err := candidateImagesFrom(envOf(map[string]string{
		candidateManagerEnv: testManagerRef, candidateInstanceManagerEnv: testIMRef}))
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.Manager != testManagerRef || got.InstanceManager != testIMRef {
		t.Fatalf("got %+v", got)
	}
}

// Candidate mode is all or nothing, and only a repository pinned by digest
// names a candidate image: anything else is refused with an error that names
// the variable, never replaced by a local build.
func TestCandidateImagesRefusesAnIncompleteOrUnpinnedSelection(t *testing.T) {
	for name, pair := range map[string][2]string{
		"only the manager":           {testManagerRef, ""},
		"only the Instance Manager":  {"", testIMRef},
		"a tag":                      {"ghcr.io/cubrid-lab/x/manager:main-abc", testIMRef},
		"a tag and a digest":         {"ghcr.io/cubrid-lab/x/manager:v1@" + testManagerDigest, testIMRef},
		"a bare digest":              {testManagerDigest, testIMRef},
		"a short digest":             {testManagerRef, testIMRef[:len(testIMRef)-1]},
		"an uppercase digest":        {testManagerRef, strings.ToUpper(testIMRef)},
		"surrounding space":          {" " + testManagerRef, testIMRef},
		"another digest algorithm":   {strings.Replace(testManagerRef, "sha256", "sha512", 1), testIMRef},
		"the same image for both":    {testManagerRef, testManagerRef},
		"the same repository twice":  {testManagerRef, strings.Replace(testManagerRef, testManagerDigest, testIMDigest, 1)},
		"text after the digest":      {testManagerRef + "x", testIMRef},
		"a second digest separator":  {testManagerRef, "ghcr.io/a@sha256:b@" + testIMDigest},
		"the local test-only images": {fakeIMImage, workloadImage},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := candidateImagesFrom(envOf(map[string]string{
				candidateManagerEnv: pair[0], candidateInstanceManagerEnv: pair[1]}))
			if err == nil || got != nil {
				t.Fatalf("got %+v, %v; want a refusal", got, err)
			}
			if !strings.Contains(err.Error(), "E2E_CANDIDATE_") {
				t.Errorf("the error does not name the variable: %v", err)
			}
		})
	}
}

// The CubridCluster manifests take the image as repository and tag. A
// candidate image is a repository pinned by digest with no tag, which the
// API accepts; a local image keeps its tag as before.
func TestCubridImageFields(t *testing.T) {
	for ref, want := range map[string][2]string{
		"example.com/cubrid-instance-manager:e2e": {"example.com/cubrid-instance-manager", "e2e"},
		"localhost:5000/instance-manager:e2e":     {"localhost:5000/instance-manager", "e2e"},
		testIMRef:                                 {testIMRef, ""},
	} {
		repository, tag, err := cubridImageFields(ref)
		if err != nil || repository != want[0] || tag != want[1] {
			t.Errorf("cubridImageFields(%q) = %q, %q, %v; want %q, %q", ref, repository, tag, err, want[0], want[1])
		}
	}
	for _, ref := range []string{"example.com/no-tag", "localhost:5000/no-tag", ""} {
		if _, _, err := cubridImageFields(ref); err == nil {
			t.Errorf("cubridImageFields(%q) gave no error for an image with neither tag nor digest", ref)
		}
	}
}

// A Pod listing pairs each container's requested image, from the spec, with
// the image ID of its status, matched by name; init containers count too.
// The status's own image field is not used: it may name the image otherwise.
func TestContainerImagesPairsTheSpecWithTheStatus(t *testing.T) {
	listing := `{"items":[{
	  "spec":{"initContainers":[{"name":"peer-wait","image":"` + testIMRef + `"}],
	          "containers":[{"name":"cubrid","image":"` + testIMRef + `"},
	                        {"name":"client","image":"` + workloadImage + `"}]},
	  "status":{"initContainerStatuses":[{"name":"peer-wait","image":"resolved:name","imageID":"id-init"}],
	            "containerStatuses":[{"name":"client","image":"x","imageID":"id-client"},
	                                 {"name":"cubrid","image":"resolved:name","imageID":"id-cubrid"}]}}]}`
	got, err := containerImages([]byte(listing))
	if err != nil {
		t.Fatal(err)
	}
	want := []containerImage{{testIMRef, "id-cubrid"}, {workloadImage, "id-client"}, {testIMRef, "id-init"}}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("container %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if _, err := containerImages([]byte("Warning: something\n{}")); err == nil {
		t.Error("a listing that is not JSON was read")
	}
}

// The containers that run a candidate image are recorded with the image ID
// the kubelet reports, whatever the requested string was; containers of other
// images, such as the test-only ones, are not.
func TestObservedCandidateImagesComeFromThePodImageID(t *testing.T) {
	images := &candidateImages{Manager: testManagerRef, InstanceManager: testIMRef}
	containers := []containerImage{
		{testManagerRef, testManagerRef},
		{testIMRef, "ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager@" + testOtherDigest},
		{workloadImage, "docker.io/library/import-2026-12-02@" + testOtherDigest},
		{testIMRef, ""}, // not started yet: no image ID
	}
	var running runningImages
	running.observe(images, containers)
	if got := running.manager; len(got) != 1 || got[0] != testManagerRef {
		t.Errorf("manager image IDs = %v", got)
	}
	if got := running.instanceManager; len(got) != 1 || !strings.HasSuffix(got[0], testOtherDigest) {
		t.Errorf("Instance Manager image IDs = %v", got)
	}
}

// Only the running digest counts: a requested digest the Pods do not run, or
// an image that was used but never observed running, fails the run.
func TestRunningImageProblems(t *testing.T) {
	images := &candidateImages{Manager: testManagerRef, InstanceManager: testIMRef}
	matching := runningImages{manager: []string{testManagerRef},
		instanceManager: []string{"other.example/mirror/instance-manager@" + testIMDigest}}
	if problems := matching.problems(images, true); len(problems) != 0 {
		t.Errorf("matching digests gave problems: %v", problems)
	}

	mismatch := runningImages{manager: []string{testManagerRef, "ghcr.io/x/manager@" + testOtherDigest},
		instanceManager: []string{testIMRef}}
	if problems := mismatch.problems(images, true); len(problems) != 1 ||
		!strings.Contains(problems[0], testOtherDigest) || !strings.Contains(problems[0], testManagerDigest) {
		t.Errorf("a running digest other than the requested one: problems = %v", problems)
	}

	unreadable := runningImages{manager: []string{"sha256:short"}, instanceManager: []string{testIMRef}}
	if problems := unreadable.problems(images, true); len(problems) != 1 {
		t.Errorf("an image ID without a digest: problems = %v", problems)
	}

	unobserved := runningImages{instanceManager: []string{testIMRef}}
	if problems := unobserved.problems(images, true); len(problems) != 1 ||
		!strings.Contains(problems[0], "manager") {
		t.Errorf("a manager never observed running: problems = %v", problems)
	}

	// The Instance Manager is required only when a scenario put it on the
	// nodes; the manager always is.
	managerOnly := runningImages{manager: []string{testManagerRef}}
	if problems := managerOnly.problems(images, false); len(problems) != 0 {
		t.Errorf("an unused Instance Manager gave problems: %v", problems)
	}
	if problems := managerOnly.problems(images, true); len(problems) != 1 {
		t.Errorf("a used but never observed Instance Manager: problems = %v", problems)
	}

	// In the default mode nothing is compared.
	if problems := (runningImages{}).problems(nil, true); len(problems) != 0 {
		t.Errorf("default mode gave problems: %v", problems)
	}
}

// The summary records the image ID the Pods ran, and only when every
// observation agrees: one that differs records nothing to compare.
func TestRecordedRunningImage(t *testing.T) {
	if got := recordedImage([]string{testIMRef, testIMRef}); got != testIMRef {
		t.Errorf("recordedImage = %q", got)
	}
	if got := recordedImage([]string{testIMRef, "ghcr.io/x@" + testOtherDigest}); got != "" {
		t.Errorf("two different image IDs recorded %q", got)
	}
	if got := recordedImage(nil); got != "" {
		t.Errorf("no observation recorded %q", got)
	}
}
