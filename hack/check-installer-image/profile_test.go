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

package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	sigsyaml "sigs.k8s.io/yaml"
)

// clusterCRD is a CubridCluster CRD whose versions carry the given spec
// validation lists, each one a YAML flow sequence such as "[]".
func clusterCRD(versions ...string) string {
	s := `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: cubridclusters.database.cubrid.io
spec:
  versions:
`
	for i, v := range versions {
		served := "true"
		if rest, ok := strings.CutPrefix(v, "unserved:"); ok {
			served, v = "false", rest
		}
		s += "  - name: v" + string(rune('1'+i)) + `
    served: ` + served + `
    schema:
      openAPIV3Schema:
        properties:
          spec:
            x-kubernetes-validations: ` + v + "\n"
	}
	return s
}

// notOnce is the error of a served version without exactly one standalone rule.
const notOnce = "needs it exactly once"

func rule(text, message string) string {
	return `{rule: "` + text + `", message: "` + message + `"}`
}

var (
	otherRule     = rule("self.topology.promotableMembers >= 1", "at least one member")
	exactRule     = rule(standaloneRule, standaloneMessage)
	standaloneCRD = clusterCRD("[" + otherRule + ", " + exactRule + "]")
	fullCRD       = clusterCRD("[" + otherRule + "]")
	otherCRD      = "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\n" +
		"metadata:\n  name: cubridbackups.database.cubrid.io\nspec:\n  versions: []\n"
	installerParts = func(parts ...string) string { return strings.Join(parts, "\n---\n") }
)

// The profile is read from the CubridCluster CRD the installer installs. The
// standalone profile needs the exact rule and message once on every served
// version; the full profile must not carry the rule at all. Anything missing,
// duplicated, weakened or ambiguous fails.
func TestVerifyProfile(t *testing.T) {
	cases := []struct {
		name, manifest, profile, wantErr string
	}{
		{"standalone render", installerParts(goodDeployment, otherCRD, standaloneCRD), profileStandalone, ""},
		{"full render", installerParts(goodDeployment, otherCRD, fullCRD), profileFull, ""},
		{"full render checked as standalone", installerParts(goodDeployment, fullCRD), profileStandalone,
			notOnce},
		{"standalone render checked as full", installerParts(goodDeployment, standaloneCRD), profileFull,
			"which the full profile must not"},
		{"empty profile", standaloneCRD, "", errUnknownProfile.Error()},
		{"unknown profile", standaloneCRD, "ha", errUnknownProfile.Error()},
		{"profile with a different case", standaloneCRD, "Standalone", errUnknownProfile.Error()},
		{"no CubridCluster CRD", installerParts(goodDeployment, otherCRD), profileStandalone,
			"0 cubridclusters.database.cubrid.io CustomResourceDefinitions"},
		{"two CubridCluster CRDs", installerParts(standaloneCRD, standaloneCRD), profileStandalone,
			"2 cubridclusters.database.cubrid.io CustomResourceDefinitions"},
		{"rule twice", clusterCRD("[" + exactRule + ", " + exactRule + "]"), profileStandalone,
			notOnce},
		{"rule with another message", clusterCRD("[" + rule(standaloneRule, "single member") + "]"),
			profileStandalone, notOnce},
		{"weakened rule with the message", clusterCRD("[" + rule("!self.highAvailability.enabled", standaloneMessage) + "]"),
			profileStandalone, notOnce},
		{"rule on only one of two served versions", clusterCRD("["+exactRule+"]", "["+otherRule+"]"),
			profileStandalone, `served version "v2"`},
		{"rule missing only on an unserved version", clusterCRD("["+exactRule+"]", "unserved:[]"),
			profileStandalone, ""},
		{"rule only on an unserved version", clusterCRD("unserved:[" + exactRule + "]"),
			profileStandalone, "serves no version"},
		{"full with the rule on an unserved version", clusterCRD("[]", "unserved:["+exactRule+"]"),
			profileFull, "which the full profile must not"},
		{"CRD inside a List", "apiVersion: v1\nkind: List\nitems:\n- " +
			strings.ReplaceAll(standaloneCRD, "\n", "\n  "), profileStandalone, "0 cubridclusters"},
		{"no versions", "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: " +
			clusterCRDName + "\nspec: {}\n", profileStandalone, "has no versions"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := verifyProfile(strings.NewReader(c.manifest), c.profile)
			switch {
			case c.wantErr == "" && err != nil:
				t.Errorf("unexpected error: %v", err)
			case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
				t.Errorf("error %v; want one containing %q", err, c.wantErr)
			}
		})
	}
}

// The rule the checker looks for is the one config/release-standalone adds,
// read from the overlay itself, so editing either alone fails this test.
func TestStandaloneRuleMatchesTheOverlay(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "release-standalone", "kustomization.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var k struct {
		Patches []struct {
			Target struct {
				Kind, Name string
			} `json:"target"`
			Patch string `json:"patch"`
		} `json:"patches"`
	}
	if err := sigsyaml.Unmarshal(data, &k); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, p := range k.Patches {
		if p.Target.Kind != "CustomResourceDefinition" || p.Target.Name != clusterCRDName {
			continue
		}
		var ops []struct {
			Op, Path string
			Value    struct{ Rule, Message string }
		}
		if err := sigsyaml.Unmarshal([]byte(p.Patch), &ops); err != nil {
			t.Fatal(err)
		}
		for _, op := range ops {
			if strings.HasSuffix(op.Path, "/properties/spec/x-kubernetes-validations/-") {
				found++
				if op.Value.Rule != standaloneRule || op.Value.Message != standaloneMessage {
					t.Errorf("the overlay adds rule %q with message %q; the checker looks for %q with %q",
						op.Value.Rule, op.Value.Message, standaloneRule, standaloneMessage)
				}
			}
		}
	}
	if found != 1 {
		t.Errorf("the overlay adds %d spec validations to %s; want one", found, clusterCRDName)
	}
}

// The command line: -profile alone checks only the profile, -profile with the
// image flags checks both, and an empty or unknown profile is a usage error
// before the manifest is read.
func TestProfileFlag(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "check-installer-image")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dir := t.TempDir()
	write := func(name, data string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	standalone := write("standalone.yaml", installerParts(goodDeployment, standaloneCRD))
	full := write("full.yaml", installerParts(goodDeployment, fullCRD))
	const pf = "-profile"
	const m = "-manifest"
	images := []string{"-manager", testManager, "-instance-manager", testIM}
	cases := []struct {
		name string
		args []string
		want int
	}{
		{"standalone only", []string{m, standalone, pf, profileStandalone}, 0},
		{"full only", []string{m, full, pf, profileFull}, 0},
		{"standalone and images", append([]string{m, standalone, pf, profileStandalone}, images...), 0},
		{"wrong profile", []string{m, full, pf, profileStandalone}, exitMismatch},
		{"wrong profile with good images", append([]string{m, full, pf, profileStandalone}, images...),
			exitMismatch},
		{"good profile with a wrong image", []string{m, standalone, pf, profileStandalone,
			"-manager", "example/other:1", "-instance-manager", testIM}, exitMismatch},
		{"empty profile", []string{m, standalone, pf, ""}, exitUsage},
		{"unknown profile", []string{m, standalone, pf, "ha"}, exitUsage},
		{"unknown profile and a missing file", []string{m, filepath.Join(dir, "none"), pf, "ha"},
			exitUsage},
		{"no profile and no images", []string{m, standalone}, exitMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, err := exec.Command(bin, c.args...).CombinedOutput()
			code := 0
			if exit, ok := errors.AsType[*exec.ExitError](err); ok {
				code = exit.ExitCode()
			} else if err != nil {
				t.Fatal(err)
			}
			if code != c.want {
				t.Errorf("exit %d; want %d\n%s", code, c.want, out)
			}
		})
	}
}
