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

package release

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Exercise the actual workflow block in disposable Git repositories; no
// GitHub API, registry, credentials, cluster or publication is used.
func TestV010PublicationDisclosures(t *testing.T) {
	workflow, err := os.ReadFile("../../.github/workflows/publish.yml")
	if err != nil {
		t.Fatal(err)
	}
	_, body, ok := strings.Cut(string(workflow), "          # v0.1.0's candidate is frozen")
	if !ok {
		t.Fatal("publication disclosure block missing")
	}
	block, _, ok := strings.Cut(body, "\n\n      # The main-<sha> tag")
	if !ok {
		t.Fatal("publication disclosure block ending missing")
	}
	script := "set -euo pipefail\n# v0.1.0's candidate is frozen" + block
	const candidate = "7bade1c3a3ab6ba5335613e0cd492fd3140016d5"
	const rel = "docs/releases/publication-disclosures-v0.1.0.md"
	actual, err := os.ReadFile("../../" + rel)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(actual), "<!-- candidate: "+candidate+" -->\n") {
		t.Fatal("tracked disclosures do not name the frozen candidate")
	}

	for _, tc := range []struct {
		name, tag, requested, disclosure string
		wantSuccess, wantSupplement      bool
	}{
		{"matching", version, candidate, string(actual), true, true},
		{"different candidate", version, strings.Repeat("0", 40), string(actual), false, false},
		{"wrong marker", version, candidate, "<!-- candidate: wrong -->\nbody\n", false, false},
		{"missing marker", version, candidate, "body\nmore body\n", false, false},
		{"empty body", version, candidate, "<!-- candidate: " + candidate + " -->\n \n", false, false},
		{"missing file", version, candidate, "", false, false},
		{"other version", nextMinor, candidate, "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := t.TempDir()
			git := func(args ...string) string {
				t.Helper()
				cmd := exec.Command("git", args...)
				cmd.Dir = repo
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("git %v: %v: %s", args, err, out)
				}
				return strings.TrimSpace(string(out))
			}
			git("init", "-q")
			git("config", "user.name", "Test")
			git("config", "user.email", "test@example.invalid")
			if tc.disclosure != "" {
				path := filepath.Join(repo, rel)
				if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(tc.disclosure), 0644); err != nil {
					t.Fatal(err)
				}
				git("add", rel)
			}
			git("commit", "-q", "--allow-empty", "-m", "fixture")
			sha := git("rev-parse", "HEAD")
			runner := t.TempDir()
			notes := filepath.Join(runner, "notes", "notes.md")
			if err := os.MkdirAll(filepath.Dir(notes), 0755); err != nil {
				t.Fatal(err)
			}
			const original = "original changelog\n"
			if err := os.WriteFile(notes, []byte(original), 0644); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("bash", "-c", script)
			cmd.Dir = repo
			cmd.Env = append(os.Environ(), "INPUT_VERSION="+tc.tag, "INPUT_SHA="+tc.requested,
				"workflow_sha="+sha, "RUNNER_TEMP="+runner)
			out, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantSuccess {
				t.Fatalf("success = %t, want %t: %s", err == nil, tc.wantSuccess, out)
			}
			got, err := os.ReadFile(notes)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantSupplement {
				want := strings.SplitN(tc.disclosure, "\n", 2)[1] + "\n" + original
				if string(got) != want {
					t.Fatal("combined notes differ from the reviewed supplement and original changelog")
				}
			} else if string(got) != original {
				t.Fatal("original notes changed for a rejected candidate or another version")
			}
		})
	}
}
