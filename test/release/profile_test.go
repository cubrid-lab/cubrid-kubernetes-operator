// Copyright 2026.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package release

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The install profile (#124, #308) picks which kustomize configuration make
// build-installer renders: full or standalone. It has no default anywhere,
// so a release cannot ship a profile nobody chose.

const (
	profileInput     = "install-profile"
	profileStepName  = "Check the install profile"
	profileCheckStep = "Check the installer profile"
	standaloneRule   = "!self.highAvailability.enabled && self.topology.promotableMembers == 1 && " +
		"self.topology.readReplicas == 0"
	standaloneMsg = "the standalone release profile requires HA disabled and exactly one member"
	profileExpr   = "${{ inputs.install-profile }}"
	versionExpr   = "${{ inputs.version }}"
	dispatch      = "workflow_dispatch"
	profileFull   = "full"
	profileAlone  = "standalone"
)

// The input is required, with no default, in every way the dry run and the
// publishing workflow start.
func TestInstallProfileInputIsRequired(t *testing.T) {
	_, dry := readWorkflow(t, dryRunFile)
	_, pub := readWorkflow(t, "publish.yml")
	for _, c := range []struct {
		file, trigger string
		on            map[string]any
	}{
		{dryRunFile, dispatch, dry.On},
		{dryRunFile, "workflow_call", dry.On},
		{"publish.yml", dispatch, pub.On},
	} {
		trigger, _ := c.on[c.trigger].(map[string]any)
		inputs, _ := trigger["inputs"].(map[string]any)
		in, ok := inputs[profileInput].(map[string]any)
		if !ok {
			t.Errorf("%s %s has no %s input", c.file, c.trigger, profileInput)
			continue
		}
		if in["required"] != true {
			t.Errorf("%s %s: %s is not required", c.file, c.trigger, profileInput)
		}
		if _, set := in["default"]; set {
			t.Errorf("%s %s: %s has a default %v", c.file, c.trigger, profileInput, in["default"])
		}
	}
	if v := pub.Jobs["verify"].With[profileInput]; v != profileExpr {
		t.Errorf("publish.yml passes the dry run %s %v; want its own input", profileInput, v)
	}
}

// Both workflows refuse an empty or unknown profile before anything is
// fetched, without echoing it.
func TestInstallProfileFormat(t *testing.T) {
	_, dry := readWorkflow(t, dryRunFile)
	_, pub := readWorkflow(t, "publish.yml")
	const injectedCmd = "::warning::injected"
	for _, c := range []struct {
		file  string
		job   anyJob
		first bool
	}{
		{dryRunFile, dry.Jobs["dev-images-run"], true},
		{dryRunFile, dry.Jobs["build-images"], false},
		{"publish.yml", pub.Jobs["release-commit"], false},
	} {
		profile, clone := -1, -1
		for k, s := range c.job.Steps {
			switch {
			case s.Name == profileStepName:
				profile = k
			case clone < 0 && (s.Uses != "" || strings.Contains(s.Run, "git ") || strings.Contains(s.Run, "gh ")):
				clone = k
			}
		}
		if profile < 0 {
			t.Errorf("%s has no step %q", c.file, profileStepName)
			continue
		}
		if c.job.Steps[profile].If != "" {
			t.Errorf("%s: step %q must run unconditionally", c.file, profileStepName)
		}
		// The job that lists workflow runs in promote mode has no earlier
		// job to stand behind, so the check must be its very first step.
		if c.first && (profile != 0 || c.job.Needs != nil) {
			t.Errorf("%s: step %q must be the first step of a job with no needs", c.file, profileStepName)
		}
		if clone >= 0 && clone < profile {
			t.Errorf("%s: step %q runs after step %q fetched something", c.file, profileStepName, c.job.Steps[clone].Name)
		}
		s := c.job.Steps[profile]
		if s.Env["INPUT_INSTALL_PROFILE"] != profileExpr || strings.Contains(s.Run, "${{") {
			t.Errorf("%s: the profile reaches the step other than through its environment", c.file)
		}
		for _, v := range []struct {
			value string
			ok    bool
		}{
			{profileFull, true},
			{profileAlone, true},
			{"", false},
			{"ha", false},
			{"Standalone", false},
			{" standalone", false},
			{"standalone ", false},
			{"standalone\n" + injectedCmd, false},
			{"full|standalone", false},
			{"*", false},
		} {
			code, out := runStep(t, t.TempDir(), s.Run, "INPUT_INSTALL_PROFILE="+v.value)
			if (code == 0) != v.ok {
				t.Errorf("%s: profile %q: exit %d, want ok=%t\n%s", c.file, v.value, code, v.ok, out)
			}
			if strings.Contains(out, injectedCmd) {
				t.Errorf("%s: profile %q was echoed\n%s", c.file, v.value, out)
			}
		}
	}
}

// publish.yml binds the v0.1 line to the standalone profile (#308): a v0.1.x
// release with the full profile stops before anything is fetched, and other
// versions keep both profiles. The dry run does not bind versions.
func TestPublishBindsVersionZeroOneToStandalone(t *testing.T) {
	_, pub := readWorkflow(t, "publish.yml")
	var script string
	for _, s := range pub.Jobs["release-commit"].Steps {
		if s.Name == profileStepName {
			script = s.Run
			if s.Env["INPUT_VERSION"] != versionExpr {
				t.Errorf("the profile step's INPUT_VERSION is %q", s.Env["INPUT_VERSION"])
			}
		}
	}
	if script == "" {
		t.Fatalf("publish.yml has no step %q", profileStepName)
	}
	for _, c := range []struct {
		version, profile string
		ok               bool
	}{
		{version, profileAlone, true},
		{version, profileFull, false},
		{"v0.1.7", profileFull, false},
		{"v0.1.12", profileAlone, true},
		{nextMinor, profileFull, true},
		{nextMinor, profileAlone, true},
		{"v1.1.0", profileFull, true},
		{"v0.10.0", profileFull, true},
		{version, "", false},
	} {
		code, out := runStep(t, t.TempDir(), script, "INPUT_INSTALL_PROFILE="+c.profile, "INPUT_VERSION="+c.version)
		if (code == 0) != c.ok {
			t.Errorf("version %s profile %q: exit %d, want ok=%t\n%s", c.version, c.profile, code, c.ok, out)
		}
	}
	_, dry := readWorkflow(t, dryRunFile)
	for _, s := range dry.Jobs["build-images"].Steps {
		if s.Name != profileStepName {
			continue
		}
		code, out := runStep(t, t.TempDir(), s.Run, "INPUT_INSTALL_PROFILE="+profileFull, "INPUT_VERSION="+version)
		if code != 0 {
			t.Errorf("the dry run refuses a full-profile v0.1.0 rehearsal: exit %d\n%s", code, out)
		}
	}
}

// The installer job renders the requested profile, checks the rendered CRD
// with the workflow's own checker before writing the record, and records
// the profile, so SHA256SUMS covers it.
func TestDryRunRendersAndChecksTheInstallProfile(t *testing.T) {
	_, _, j := readDryRun(t)
	build := j.Steps[stepIndex(t, j, "Build the installer manifest")]
	if build.Env["INSTALL_PROFILE"] != profileExpr ||
		!strings.Contains(build.Run, `make build-installer `) ||
		!strings.Contains(build.Run, ` INSTALL_PROFILE="$INSTALL_PROFILE"`) {
		t.Errorf("the installer is not rendered with the requested profile:\n%s", build.Run)
	}
	checkIdx := stepIndex(t, j, profileCheckStep)
	if checkIdx < stepIndex(t, j, "Build the installer manifest") ||
		checkIdx > stepIndex(t, j, "Record the digests and checksums") {
		t.Error("the installer profile is not checked between the build and the record")
	}
	check := j.Steps[checkIdx]
	const runChecker = `"$RUNNER_TEMP/check-installer-image" -manifest dist/install.yaml -profile "$INSTALL_PROFILE"`
	if check.Env["INSTALL_PROFILE"] != profileExpr || !strings.Contains(check.Run, runChecker) {
		t.Errorf("the profile check does not run the workflow's checker on dist/install.yaml:\n%s", check.Run)
	}
	record := j.Steps[stepIndex(t, j, "Record the digests and checksums")]
	if record.Env["INSTALL_PROFILE"] != profileExpr ||
		!strings.Contains(record.Run, "installProfile: $installProfile") {
		t.Error("the record does not name the install profile")
	}

	runnerTemp := t.TempDir()
	checker := filepath.Join(runnerTemp, "check-installer-image")
	cmd := exec.Command("go", "build", "-o", checker, "./hack/check-installer-image")
	cmd.Dir = repoRoot()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the checker: %v\n%s", err, out)
	}
	crd := func(validations string) string {
		return `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: cubridclusters.database.cubrid.io
spec:
  versions:
  - name: v1alpha1
    served: true
    schema:
      openAPIV3Schema:
        properties:
          spec:
            x-kubernetes-validations: ` + validations + "\n"
	}
	standalone := crd(`[{rule: "` + standaloneRule + `", message: "` + standaloneMsg + `"}]`)
	full := crd("[]")
	for _, c := range []struct {
		name, manifest, profile string
		ok                      bool
	}{
		{"standalone render", standalone, profileAlone, true},
		{"full render", full, profileFull, true},
		{"full render, standalone requested", full, profileAlone, false},
		{"standalone render, full requested", standalone, profileFull, false},
		{"empty profile", standalone, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			work := t.TempDir()
			if err := os.MkdirAll(filepath.Join(work, "dist"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(work, "dist", "install.yaml"), []byte(c.manifest), 0o644); err != nil {
				t.Fatal(err)
			}
			code, out := runStep(t, work, check.Run, "RUNNER_TEMP="+runnerTemp, "INSTALL_PROFILE="+c.profile)
			if (code == 0) != c.ok {
				t.Errorf("exit %d; want ok=%t\n%s", code, c.ok, out)
			}
		})
	}
}

// publish.yml repeats the profile check on its own runner with the trusted
// checker, and requires the downloaded record to name the same profile.
func TestPublishChecksTheInstallProfile(t *testing.T) {
	_, wf := readWorkflow(t, "publish.yml")
	pub := wf.Jobs["publish-production"]
	for _, s := range pub.Steps {
		if s.Name != "Check the verified files against the build outputs" {
			continue
		}
		if s.Env["INSTALL_PROFILE"] != profileExpr {
			t.Errorf("the check's INSTALL_PROFILE is %q", s.Env["INSTALL_PROFILE"])
		}
		for _, want := range []string{
			`"$checker" -manifest "$verified/install.yaml" -profile "$INSTALL_PROFILE"`,
			`.installProfile == $p`,
			`--arg p "$INSTALL_PROFILE"`,
			`jq -es --arg v "$VERSION" --arg c "$SHA" --arg p "$INSTALL_PROFILE"`,
		} {
			if !strings.Contains(s.Run, want) {
				t.Errorf("the check does not contain %q", want)
			}
		}
		return
	}
	t.Fatal("publish.yml has no step that checks the verified files")
}

// recordCheck matches the publish step's check of the dry-run record: the jq
// options and the filter it gives jq.
var recordCheck = regexp.MustCompile(
	`jq (-[a-z]+) --arg v "\$VERSION" --arg c "\$SHA" --arg p "\$INSTALL_PROFILE" \\\s*` +
		`'([^']*)'\s*\\\s*"\$verified/release-dry-run\.json"`)

// The dry run writes one record object. jq reports the status of its last
// output only, so the publish step reads the file as a whole: a record that
// holds a second object, before or after the right one, is refused, and so
// is anything but exactly one matching object.
func TestPublishRecordCheckNeedsExactlyOneRecord(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is not installed")
	}
	_, wf := readWorkflow(t, "publish.yml")
	var opts, filter string
	for _, s := range wf.Jobs["publish-production"].Steps {
		if m := recordCheck.FindStringSubmatch(s.Run); m != nil {
			opts, filter = m[1], m[2]
		}
	}
	if filter == "" {
		t.Fatal("publish.yml has no check of the dry-run record")
	}
	const (
		v = "v0.1.0"
		c = "0123456789abcdef0123456789abcdef01234567"
	)
	right := `{"version":"` + v + `","commit":"` + c + `","installProfile":"standalone"}`
	full := `{"version":"` + v + `","commit":"` + c + `","installProfile":"full"}`
	foreign := `{"version":"` + v + `","commit":"fedcba9876543210fedcba9876543210fedcba98","installProfile":"standalone"}`
	for _, tc := range []struct {
		name, record string
		ok           bool
	}{
		{"the one standalone record", right, true},
		{"a full record", full, false},
		{"the right record, then a full one", right + "\n" + full, false},
		{"a full record, then the right one", full + "\n" + right, false},
		{"another commit's record, then the right one", foreign + "\n" + right, false},
		{"the right record twice", right + "\n" + right, false},
		{"an empty file", "", false},
		{"the right record in an array", "[" + right + "]", false},
		{"the right record, then malformed input", right + "\n{", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "release-dry-run.json")
			if err := os.WriteFile(file, []byte(tc.record), 0o644); err != nil {
				t.Fatal(err)
			}
			out, err := exec.Command("jq", opts, "--arg", "v", v, "--arg", "c", c,
				"--arg", "p", "standalone", filter, file).CombinedOutput()
			if (err == nil) != tc.ok {
				t.Errorf("jq %s accepted=%t; want %t\n%s", opts, err == nil, tc.ok, out)
			}
		})
	}
}
