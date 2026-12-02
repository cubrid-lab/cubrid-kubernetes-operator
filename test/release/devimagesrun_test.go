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
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hack/release-dev-images-run.sh ties the candidate digests to the
// dev-images.yml run on main that pushed them (#126): a main-<sha> tag on
// GHCR does not show which workflow pushed it, so the digests must be the
// ones exactly one successful run of that workflow on main recorded for the
// commit. These tests run it with a stand-in gh that answers the run list and
// the artifact download.

const (
	devImagesRunScript = "release-dev-images-run.sh"
	workflowSHA        = "${{ github.workflow_sha }}"
	devImagesPath      = ".github/workflows/dev-images.yml"
	devRunID           = 46821764494
	recordCommit       = "commit"
	imManager          = "manager"
	imInstanceManager  = "instance-manager"
)

type devRunEnv struct {
	bin, runs, artifact, log string
}

// newDevRunEnv writes a stand-in gh: `gh api ...` prints the run list,
// `gh run download ... --dir D` copies the artifact directory into D.
func newDevRunEnv(t *testing.T) *devRunEnv {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is not installed")
	}
	e := &devRunEnv{bin: t.TempDir(), runs: filepath.Join(t.TempDir(), "runs.json"),
		artifact: t.TempDir(), log: filepath.Join(t.TempDir(), "gh.log")}
	gh := `#!/bin/bash
printf '%s\n' "$*" >> '` + e.log + `'
case $1 in
  api)
    if [ -n "${FAKE_API_FAIL:-}" ]; then echo 'HTTP 502' >&2; exit 1; fi
    exec cat '` + e.runs + `'
    ;;
  run)
    if [ -n "${FAKE_DOWNLOAD_FAIL:-}" ]; then echo 'no artifact matches' >&2; exit 1; fi
    exec cp -a '` + e.artifact + `/.' "${@: -1}/"
    ;;
esac
exit 1
`
	if err := os.WriteFile(filepath.Join(e.bin, "gh"), []byte(gh), 0o755); err != nil {
		t.Fatal(err)
	}
	e.setRuns(t, devRun(nil))
	e.setDigests(t, recordedDigests())
	return e
}

// recordedDigests is the digests.json a dev-images.yml run of sha uploads.
func recordedDigests() map[string]string {
	return map[string]string{recordCommit: sha, imManager: digestOf('a'),
		imInstanceManager: digestOf('b'), "workload-client": digestOf('c')}
}

// ownedBy is a repository object of the GitHub API.
func ownedBy(name string) map[string]any { return map[string]any{"full_name": name} }

// devRun is one successful push run of dev-images.yml on main for sha,
// changed by mutate.
func devRun(mutate func(map[string]any)) map[string]any {
	r := map[string]any{
		"id": devRunID, "head_sha": sha, "head_branch": "main", "path": devImagesPath,
		"status": "completed", "conclusion": "success", "event": "push",
		"repository":      ownedBy(repository),
		"head_repository": ownedBy(repository),
	}
	if mutate != nil {
		mutate(r)
	}
	return r
}

func (e *devRunEnv) setRuns(t *testing.T, runs ...map[string]any) {
	t.Helper()
	if runs == nil {
		runs = []map[string]any{}
	}
	data, err := json.Marshal(map[string]any{"total_count": len(runs), "workflow_runs": runs})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(e.runs, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func (e *devRunEnv) setDigests(t *testing.T, digests map[string]string) {
	t.Helper()
	data, err := json.Marshal(digests)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(e.artifact, "digests.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func (e *devRunEnv) run(t *testing.T, extra ...string) (code int, out, written, calls string) {
	t.Helper()
	outFile := filepath.Join(t.TempDir(), "github-output")
	env := append([]string{
		"PATH=" + e.bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + t.TempDir(), "REPOSITORY=" + repository, "SHA=" + sha,
		"MANAGER_DIGEST=" + digestOf('a'), "INSTANCE_MANAGER_DIGEST=" + digestOf('b'),
		"GITHUB_OUTPUT=" + outFile,
	}, extra...)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(repoRoot(), "hack", devImagesRunScript))
	cmd.Dir = t.TempDir()
	cmd.Env = env
	cmd.WaitDelay = time.Second
	data, err := cmd.CombinedOutput()
	w, _ := os.ReadFile(outFile)
	c, _ := os.ReadFile(e.log)
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0, string(data), string(w), string(c)
	case errors.As(err, &exit):
		return exit.ExitCode(), string(data), string(w), string(c)
	default:
		t.Fatalf("run: %v\n%s", err, data)
		return -1, "", "", ""
	}
}

// The digests that the one successful dev-images.yml run on main recorded
// for the commit are accepted, and the run is named in the output.
func TestDevImagesRunAcceptsTheRecordedDigests(t *testing.T) {
	for _, event := range []string{"push", "workflow_dispatch"} {
		t.Run(event, func(t *testing.T) {
			e := newDevRunEnv(t)
			e.setRuns(t, devRun(func(r map[string]any) { r["event"] = event }))
			code, out, written, calls := e.run(t)
			if code != 0 || written != "run-id=46821764494\n" {
				t.Fatalf("exit %d, output %q\n%s", code, written, out)
			}
			wantAPI := "api repos/" + repository + "/actions/workflows/dev-images.yml/runs?head_sha=" + sha +
				"&branch=main&status=success&per_page=100\n"
			wantDownload := "run download 46821764494 --repo " + repository + " --name dev-image-digests-" + sha + " --dir "
			if !strings.Contains(calls, wantAPI) || !strings.Contains(calls, wantDownload) {
				t.Errorf("gh was called with\n%s", calls)
			}
		})
	}
}

// A run that is not a successful run of this workflow on main for this
// commit does not count, and neither does a second one; any difference in
// the recorded digests is a refusal. Nothing is written on a refusal.
func TestDevImagesRunRefusesAnUnprovenCandidate(t *testing.T) {
	otherRun := func(key string, value any) func(e *devRunEnv, t *testing.T) []string {
		return func(e *devRunEnv, t *testing.T) []string {
			e.setRuns(t, devRun(func(r map[string]any) { r[key] = value }))
			return nil
		}
	}
	digests := func(change func(map[string]string)) func(e *devRunEnv, t *testing.T) []string {
		return func(e *devRunEnv, t *testing.T) []string {
			d := recordedDigests()
			change(d)
			e.setDigests(t, d)
			return nil
		}
	}
	const notOne = "not exactly one"
	const notCandidate = "are not the candidate digests"
	cases := []struct {
		name    string
		prepare func(e *devRunEnv, t *testing.T) []string
		wantOut string
	}{
		{"no run", func(e *devRunEnv, t *testing.T) []string { e.setRuns(t); return nil }, "Found 0 "},
		{"two successful runs", func(e *devRunEnv, t *testing.T) []string {
			e.setRuns(t, devRun(nil), devRun(func(r map[string]any) { r["id"] = devRunID + 1 }))
			return nil
		}, "Found 2 "},
		{"a run dispatched from another branch", otherRun("head_branch", "feature"), notOne},
		{"a run of another commit", otherRun("head_sha", otherSHA), notOne},
		{"a run of another workflow file", otherRun("path", ".github/workflows/other.yml"), notOne},
		{"a failed run", otherRun("conclusion", "failure"), notOne},
		{"a run still in progress", otherRun("status", "in_progress"), notOne},
		{"a pull request run", otherRun("event", "pull_request"), notOne},
		{"a run of a fork", otherRun("head_repository", ownedBy("someone/fork")), notOne},
		{"a run without a usable ID", otherRun("id", "x"), "no usable run ID"},
		{"a run list that cannot be read", func(e *devRunEnv, t *testing.T) []string {
			return []string{"FAKE_API_FAIL=1"}
		}, "Could not list"},
		{"no artifact", func(e *devRunEnv, t *testing.T) []string {
			return []string{"FAKE_DOWNLOAD_FAIL=1"}
		}, "Could not download the artifact dev-image-digests-" + sha},
		{"another manager digest", digests(func(d map[string]string) { d[imManager] = digestOf('d') }), notCandidate},
		{"another Instance Manager digest", digests(func(d map[string]string) {
			d[imInstanceManager] = digestOf('d')
		}), notCandidate},
		{"another commit in the record", digests(func(d map[string]string) { d[recordCommit] = otherSHA }), notCandidate},
		{"a malformed workload client digest", digests(func(d map[string]string) {
			d["workload-client"] = "latest"
		}), notCandidate},
		{"an unexpected field", digests(func(d map[string]string) { d["extra"] = "x" }), notCandidate},
		{"a missing field", digests(func(d map[string]string) { delete(d, "workload-client") }), notCandidate},
		{"a second file in the artifact", func(e *devRunEnv, t *testing.T) []string {
			if err := os.WriteFile(filepath.Join(e.artifact, "other.json"), []byte("{}"), 0o644); err != nil {
				t.Fatal(err)
			}
			return nil
		}, "exactly one file"},
		{"a symbolic link for the record", func(e *devRunEnv, t *testing.T) []string {
			real := filepath.Join(t.TempDir(), "real.json")
			if err := os.Rename(filepath.Join(e.artifact, "digests.json"), real); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(real, filepath.Join(e.artifact, "digests.json")); err != nil {
				t.Fatal(err)
			}
			return nil
		}, "exactly one file"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newDevRunEnv(t)
			extra := c.prepare(e, t)
			code, out, written, _ := e.run(t, extra...)
			if code != 1 || !strings.Contains(out, c.wantOut) || written != "" {
				t.Errorf("exit %d, output %q; want 1 and %q\n%s", code, written, c.wantOut, out)
			}
		})
	}
}

// Malformed input stops the script before gh is called, without being echoed.
func TestDevImagesRunRefusesMalformedInput(t *testing.T) {
	e := newDevRunEnv(t)
	const injected = "::warning::injected"
	for _, extra := range [][]string{
		{"SHA=" + strings.ToUpper(sha)},
		{"SHA=" + sha + "\n" + injected},
		{"MANAGER_DIGEST="},
		{"INSTANCE_MANAGER_DIGEST=" + digestOf('b') + "\n" + injected},
		{"REPOSITORY=" + repository + "/../x"},
	} {
		code, out, written, calls := e.run(t, extra...)
		if code != 2 || strings.Contains(out, injected) || written != "" || calls != "" {
			t.Errorf("%q: exit %d, output %q, gh calls %q; want 2 before any call\n%s", extra, code, written, calls, out)
		}
	}
}

// dev-images.yml checks that the workflow and the commit are on main by the
// full remote ref, and uploads the pushed digests only after all three
// pushes, with an upload action pinned as elsewhere in the repository.
func TestDevImagesRecordsTheDigestsItPushed(t *testing.T) {
	text, wf := readWorkflow(t, "dev-images.yml")
	j := wf.Jobs["push"]
	index := map[string]int{}
	for k, s := range j.Steps {
		index[s.Name] = k
	}
	meta := j.Steps[index[metaStepName]]
	if meta.Env["WORKFLOW_SHA"] != workflowSHA ||
		!strings.Contains(meta.Run, `git merge-base --is-ancestor "$WORKFLOW_SHA" refs/remotes/origin/main`) ||
		!strings.Contains(meta.Run, `git merge-base --is-ancestor "$sha" refs/remotes/origin/main`) ||
		strings.Contains(meta.Run, " origin/main;") {
		t.Errorf("the ancestry check is not by refs/remotes/origin/main for the workflow and the commit:\n%s", meta.Run)
	}
	const record = "Record the pushed digests for the release candidate check"
	const upload = "Upload the pushed digests"
	r, ok1 := index[record]
	u, ok2 := index[upload]
	if !ok1 || !ok2 || u != r+1 {
		t.Fatal("the digests are not recorded and then uploaded")
	}
	for _, push := range []string{"Build and push the test-only workload client image",
		"Build and push the manager image", "Build and push the Instance Manager image"} {
		if index[push] > r {
			t.Errorf("%q runs after the digests are recorded", push)
		}
	}
	if j.Steps[r].If != "" || j.Steps[u].If != "" {
		t.Error("the digests are recorded or uploaded after a failed push")
	}
	up := j.Steps[u]
	if !strings.HasPrefix(up.Uses, "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9") ||
		up.With["name"] != "dev-image-digests-${{ steps.meta.outputs.sha }}" ||
		up.With["path"] != "${{ runner.temp }}/dev-image-digests/" || up.With["if-no-files-found"] != "error" {
		t.Errorf("the upload is %q with %v", up.Uses, up.With)
	}
	if !strings.Contains(text, "IM_DIGEST: ${{ steps.instance-manager.outputs.digest }}") {
		t.Error("the record does not take the Instance Manager push digest")
	}

	// The record step as the runner runs it.
	tmp := t.TempDir()
	code, out := runStep(t, tmp, j.Steps[r].Run, "RUNNER_TEMP="+tmp, "SHA="+sha,
		"MANAGER_DIGEST="+digestOf('a'), "IM_DIGEST="+digestOf('b'), "WORKLOAD_DIGEST="+digestOf('c'))
	if code != 0 {
		t.Fatalf("exit %d\n%s", code, out)
	}
	data, err := os.ReadFile(filepath.Join(tmp, "dev-image-digests", "digests.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	want := recordedDigests()
	if len(got) != len(want) {
		t.Errorf("record %v; want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("record %s is %q; want %q", k, got[k], v)
		}
	}
	tmp = t.TempDir()
	if code, out := runStep(t, tmp, j.Steps[r].Run, "RUNNER_TEMP="+tmp, "SHA="+sha,
		"MANAGER_DIGEST="+digestOf('a'), "IM_DIGEST=", "WORKLOAD_DIGEST="+digestOf('c')); code == 0 {
		t.Errorf("a push without a digest was recorded\n%s", out)
	}
}

// The dev-images.yml ancestry step, run in a repository where the workflow
// revision or the commit is not on main, or a tag origin/main shadows the
// branch, refuses.
func TestDevImagesBuildsOnlyMainCommitsFromMainsWorkflow(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	_, wf := readWorkflow(t, "dev-images.yml")
	var script string
	for _, s := range wf.Jobs["push"].Steps {
		if s.Name == metaStepName {
			script = s.Run
		}
	}
	dir, a, b, git := gitRepo(t)
	run := func(head, workflow string) (int, string) {
		t.Helper()
		git("checkout", "-q", "--detach", head)
		tmp := t.TempDir()
		return runStep(t, dir, script, "INPUT_SHA=", "WORKFLOW_SHA="+workflow, "GITHUB_OUTPUT="+filepath.Join(tmp, "o"),
			"HOME="+tmp, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	}
	if code, out := run(a, a); code != 0 {
		t.Errorf("a main commit built by main's workflow: exit %d\n%s", code, out)
	}
	if code, out := run(a, b); code == 0 || !strings.Contains(out, "Workflow revision "+b+" is not on main") {
		t.Errorf("a workflow revision not on main: exit %d\n%s", code, out)
	}
	if code, out := run(b, a); code == 0 || !strings.Contains(out, "Commit "+b+" is not on main") {
		t.Errorf("a commit not on main: exit %d\n%s", code, out)
	}
	git("tag", "origin/main", b)
	if code, out := run(b, a); code == 0 || !strings.Contains(out, "Commit "+b+" is not on main") {
		t.Errorf("a tag origin/main shadowed the remote main ref: exit %d\n%s", code, out)
	}
}

// publish.yml ties the candidate digests to the dev-images.yml run in
// release-commit, after the release commit check; requires verify to have
// found the same run; and requires both packages to answer without
// credentials in release-commit and again right before the push.
func TestPublishRequiresTheDevImagesRun(t *testing.T) {
	_, wf := readWorkflow(t, "publish.yml")
	rc := wf.Jobs["release-commit"]
	if rc.Permissions["actions"] != permRead || rc.Permissions["contents"] != permRead || len(rc.Permissions) != 2 {
		t.Errorf("release-commit permissions %v; want contents: read and actions: read", rc.Permissions)
	}
	idx := map[string]int{}
	for k, s := range rc.Steps {
		idx[s.Name] = k
	}
	const runStepName = "Require the candidate digests to come from the dev-images.yml run on main"
	const publicStep = "Require the candidate packages to be public"
	k, ok := idx[runStepName]
	p, ok2 := idx[publicStep]
	if !ok || !ok2 || k < idx["Check that the commit is the release PR merge for this version"] {
		t.Fatal("release-commit does not check the dev-images.yml run after the release commit check")
	}
	s := rc.Steps[k]
	if s.Run != "hack/"+devImagesRunScript || s.Env["SHA"] != "${{ inputs.sha }}" ||
		s.Env["MANAGER_DIGEST"] != inputManagerDigest || s.Env["INSTANCE_MANAGER_DIGEST"] != inputIMDigest ||
		s.Env["GH_TOKEN"] != "${{ github.token }}" {
		t.Errorf("the run check runs %q with %v", s.Run, s.Env)
	}
	if rc.Outputs["dev-images-run"] != "${{ steps.dev-images-run.outputs.run-id }}" {
		t.Errorf("release-commit outputs %v", rc.Outputs)
	}
	if !strings.HasSuffix(rc.Steps[p].Run, "hack/"+candidateScript+" public") ||
		rc.Steps[p].Env["MANAGER_DIGEST"] != inputManagerDigest {
		t.Errorf("the public check runs %q", rc.Steps[p].Run)
	}

	pub := wf.Jobs["publish-production"]
	pidx := map[string]int{}
	for k, s := range pub.Steps {
		pidx[s.Name] = k
	}
	still, ok := pidx["Require the candidate packages to still be public"]
	if !ok || still < pidx["Refuse a version that already has a tag or a published release"] ||
		still+1 != pidx["Push the verified images"] {
		t.Error("the packages are not checked again right before the push")
	}
	if !strings.HasSuffix(pub.Steps[still].Run, ".release-tools/hack/"+candidateScript+" public") {
		t.Errorf("the second public check runs %q", pub.Steps[still].Run)
	}
	check := pub.Steps[pidx["Check the verified files against the build outputs"]]
	if check.Env["VERIFY_DEV_IMAGES_RUN"] != "${{ needs.verify.outputs.dev-images-run }}" ||
		check.Env["RELEASE_DEV_IMAGES_RUN"] != "${{ needs.release-commit.outputs.dev-images-run }}" ||
		!strings.Contains(check.Run, `[ "$VERIFY_DEV_IMAGES_RUN" != "$RELEASE_DEV_IMAGES_RUN" ]`) {
		t.Error("publish-production does not require verify and release-commit to name the same dev-images.yml run")
	}
}
