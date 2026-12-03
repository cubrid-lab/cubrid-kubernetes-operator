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
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// releasePrefix is the asset prefix of the evidence pre-release of the
// commit, as the contract names it.
func releasePrefix(commit string) string {
	return "https://github.com/cubrid-lab/cubrid-kubernetes-operator/releases/download/evidence-v0.1-" +
		commit[:12] + "/"
}

// A VM-lab bundle kept as an asset of this repository's pre-release
// evidence-v0.1-<commit12> of the candidate is a source the index may name
// (maintainer decision of 2026-12-02 on #126, item 3), and the candidate is
// judged as with an Actions source.
func TestVerifierAcceptsTheCandidatesEvidenceReleaseAsASource(t *testing.T) {
	root, manifest := buildCandidate(t, nil)
	for i := range manifest.Runs {
		if manifest.Runs[i].Level == evidence.LevelVMLab {
			manifest.Runs[i].Source = releasePrefix(candidateCommit) + manifest.Runs[i].ID + ".tar.gz"
		}
	}
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("a candidate with its VM-lab bundles on its evidence release is not Go:\n%s", out)
	}
}

// Only that exact prefix is accepted: another commit, repository, tag, host
// or scheme, a Kind run, anything after the asset name and any path trick is
// refused before a report is written. The release source does not excuse a
// file without its digest.
func TestCandidateMatrixRejectsOtherReleaseSources(t *testing.T) {
	root := t.TempDir()
	source, _ := fixture(t, root)
	commit := source.Environment.Commit
	good := releasePrefix(commit) + "bundle.tar.gz"
	other := strings.Repeat("b", 40)
	tests := map[string]func(*run){
		"another commit": func(r *run) { r.Source = releasePrefix(other) + "bundle.tar.gz" },
		"the full commit as tag": func(r *run) {
			r.Source = strings.Replace(good, commit[:12], commit, 1)
		},
		"a shorter commit": func(r *run) { r.Source = strings.Replace(good, commit[:12], commit[:11], 1) },
		"an upper-case commit": func(r *run) {
			r.Source = strings.Replace(good, commit[:12], strings.ToUpper(commit[:12]), 1)
		},
		"another repository": func(r *run) {
			r.Source = strings.Replace(good, "cubrid-lab/cubrid-kubernetes-operator", "someone/cubrid-kubernetes-operator", 1)
		},
		"a fork-like repository name": func(r *run) {
			r.Source = strings.Replace(good, "cubrid-kubernetes-operator/", "cubrid-kubernetes-operator-fork/", 1)
		},
		"another tag":      func(r *run) { r.Source = strings.Replace(good, "evidence-v0.1-", "evidence-v0.2-", 1) },
		"a release tag":    func(r *run) { r.Source = strings.Replace(good, "evidence-v0.1-"+commit[:12], "v0.1.0", 1) },
		"the release page": func(r *run) { r.Source = strings.Replace(good, "releases/download/", "releases/tag/", 1) },
		"another host": func(r *run) {
			r.Source = strings.Replace(good, "github.com", "objects.githubusercontent.com", 1)
		},
		"a look-alike host":   func(r *run) { r.Source = strings.Replace(good, "github.com", "github.com.example.org", 1) },
		"plain http":          func(r *run) { r.Source = strings.Replace(good, "https://", "http://", 1) },
		"credentials in host": func(r *run) { r.Source = strings.Replace(good, "https://", "https://user:secret@", 1) },
		"no asset":            func(r *run) { r.Source = releasePrefix(commit) },
		"a dot segment":       func(r *run) { r.Source = releasePrefix(commit) + "../../actions/runs/1" },
		"a hidden asset":      func(r *run) { r.Source = releasePrefix(commit) + ".bundle" },
		"an encoded slash":    func(r *run) { r.Source = releasePrefix(commit) + "a%2F..%2Fb" },
		"a nested path":       func(r *run) { r.Source = releasePrefix(commit) + "dir/bundle.tar.gz" },
		"a query":             func(r *run) { r.Source = good + "?token=secret" },
		"a fragment":          func(r *run) { r.Source = good + "#x" },
		"a trailing newline":  func(r *run) { r.Source = good + "\n" },
		"a Kind run":          func(r *run) { r.Source, r.Level = good, evidence.LevelKind },
		"a file without its digest": func(r *run) {
			r.Source = good
			r.Files[0].SHA256 = ""
		},
		"an unavailable file with a digest": func(r *run) {
			r.Source = good
			r.Files[0].State, r.Files[0].Reason = "unavailable", "lost"
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			changed := source
			changed.Files = append([]indexedFile(nil), source.Files...)
			change(&changed)
			manifest := index{Version: indexVersion, CreatedAt: source.StartedAt,
				Candidate: candidateOf(source.Environment), Runs: []run{changed}}
			path := filepath.Join(t.TempDir(), "index.json")
			writeJSON(t, path, manifest)
			var buf bytes.Buffer
			if err := generate(&buf, path, root); err == nil || buf.Len() != 0 {
				t.Fatalf("source %q produced a report: err=%v", changed.Source, err)
			}
		})
	}
	// The same bundle with the exact prefix is read.
	manifest := index{Version: indexVersion, CreatedAt: source.StartedAt, Candidate: candidateOf(source.Environment),
		Runs: []run{source}}
	manifest.Runs[0].Source = good
	path := filepath.Join(t.TempDir(), "index.json")
	writeJSON(t, path, manifest)
	var buf bytes.Buffer
	if err := generate(&buf, path, root); err != nil || !strings.Contains(buf.String(), good) {
		t.Fatalf("the candidate's evidence release was refused: err=%v\n%s", err, buf.String())
	}
}
