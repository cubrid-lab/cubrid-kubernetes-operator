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
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// hack/release-candidate-images.sh promotes the release candidate by digest
// (#126): the manager and Instance Manager images dev-images.yml pushed as
// main-<sha> are copied unchanged, never rebuilt. These tests run it against
// a stand-in registry, a stand-in skopeo and a git repository holding a
// release PR merge commit.

const (
	candidateScript = "release-candidate-images.sh"
	modeCopy        = "copy"
	modeCompare     = "compare"
	modePublic      = "public"
	ociManifestType = "application/vnd.oci.image.manifest.v1+json"
	// noRetryDelay makes a retried registry request wait no time.
	noRetryDelay = "RETRY_DELAY=0"
	// The workflow expressions of the two candidate digest inputs.
	inputManagerDigest = "${{ inputs.manager-digest }}"
	inputIMDigest      = "${{ inputs.instance-manager-digest }}"
)

var promoteImages = []string{imManager, imInstanceManager}

// devRegistry serves tags, manifests by digest and configuration blobs. It
// asks for an anonymous token when needAuth is set and refuses any request
// that carries credentials other than that token.
type devRegistry struct {
	mu       sync.Mutex
	tags     map[string]string // "<image>:<tag>" -> digest
	blobs    map[string][]byte // digest -> manifest or configuration bytes
	needAuth bool
	fail500  bool
	// plain404 answers every manifest request 404 without a registry error
	// code, as a proxy or a wrong path would.
	plain404 bool
	// realm, when set, is the token realm the registry names; otherwise
	// http://<the request's host>/token.
	realm    string
	requests int
	tokens   int
	problems []string
}

func (r *devRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests++
	auth := req.Header.Get("Authorization")
	if req.URL.Path == "/token" {
		r.tokens++
		if auth != "" {
			r.problems = append(r.problems, "the token request carried credentials")
		}
		reply(w, 200, map[string]string{"token": "anonymous-pull"})
		return
	}
	if auth != "" && auth != "Bearer anonymous-pull" {
		r.problems = append(r.problems, "a request carried credentials: "+auth)
	}
	if r.needAuth && auth != "Bearer anonymous-pull" {
		realm := r.realm
		if realm == "" {
			realm = "http://" + req.Host + "/token"
		}
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s",service="test"`, realm))
		reply(w, 401, `{"errors":[{"code":"UNAUTHORIZED"}]}`)
		return
	}
	if r.fail500 {
		reply(w, 500, "oops")
		return
	}
	m := regexp.MustCompile(`^/v2/` + repository + `/([a-z-]+)/(manifests|blobs)/(.+)$`).FindStringSubmatch(req.URL.Path)
	if m == nil {
		reply(w, 404, "{}")
		return
	}
	ref := m[3]
	isManifest := m[2] == "manifests"
	if r.plain404 && isManifest {
		reply(w, 404, "{}")
		return
	}
	if isManifest && !strings.HasPrefix(ref, "sha256:") {
		d, ok := r.tags[m[1]+":"+ref]
		if !ok {
			reply(w, 404, `{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown"}]}`)
			return
		}
		ref = d
	}
	data, ok := r.blobs[ref]
	if !ok {
		reply(w, 404, `{"errors":[{"code":"BLOB_UNKNOWN"}]}`)
		return
	}
	if isManifest {
		w.Header().Set("Docker-Content-Digest", ref)
		w.Header().Set("Content-Type", ociManifestType)
	}
	w.WriteHeader(200)
	_, _ = w.Write(data)
}

func (r *devRegistry) add(data []byte) string {
	d := fmt.Sprintf("sha256:%x", sha256.Sum256(data))
	r.blobs[d] = data
	return d
}

// image stores an image labelled with revision for os/arch and returns its
// manifest digest.
func (r *devRegistry) image(name, revision, platform string) string {
	osName, arch, _ := strings.Cut(platform, "/")
	config := r.add(fmt.Appendf(nil,
		`{"architecture":%q,"os":%q,"config":{"Labels":{"org.opencontainers.image.revision":%q,"x":%q}}}`,
		arch, osName, revision, name))
	return r.add(fmt.Appendf(nil,
		`{"schemaVersion":2,"mediaType":%q,"config":{"mediaType":"application/vnd.oci.image.config.v1+json",`+
			`"digest":%q,"size":1},"layers":[]}`, ociManifestType, config))
}

type promoteEnv struct {
	reg      *devRegistry
	srv      *httptest.Server
	repo     string
	base     string // manifest 0.0.0
	release  string // the release PR merge: manifest 0.1.0
	later    string // an ordinary commit after it, still 0.1.0
	offMain  string // a child of later, not on main
	digests  map[string]string
	bin      string
	archives string
	copyLog  string
}

// newPromoteEnv makes the git history and pushes the images of the release
// commit as main-<release>.
func newPromoteEnv(t *testing.T) *promoteEnv {
	t.Helper()
	for _, tool := range []string{"git", "jq", "curl", "sha256sum"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " is not installed")
		}
	}
	e := &promoteEnv{reg: &devRegistry{tags: map[string]string{}, blobs: map[string][]byte{}},
		repo: t.TempDir(), bin: t.TempDir(), archives: t.TempDir(), digests: map[string]string{}}
	e.srv = httptest.NewServer(e.reg)
	t.Cleanup(e.srv.Close)
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = e.repo
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	commit := func(manifestVersion, msg string) string {
		path := filepath.Join(e.repo, ".release-please-manifest.json")
		if err := os.WriteFile(path, []byte(`{".": "`+manifestVersion+`"}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		git("add", ".")
		git("commit", "-q", "--allow-empty", "-m", msg)
		return git("rev-parse", "HEAD")
	}
	git("init", "-q", "-b", "main")
	e.base = commit("0.0.0", "base")
	e.release = commit(strings.TrimPrefix(version, "v"), "chore(main): release 0.1.0")
	e.later = commit(strings.TrimPrefix(version, "v"), "an ordinary commit")
	git("update-ref", "refs/remotes/origin/main", e.later)
	e.offMain = commit(strings.TrimPrefix(version, "v"), "not on main")
	git("checkout", "-q", "--detach", e.release)
	for _, sha := range []string{e.base, e.release} {
		for _, name := range promoteImages {
			d := e.reg.image(name, sha, "linux/amd64")
			e.reg.tags[name+":main-"+sha] = d
			if sha == e.release {
				e.digests[name] = d
			}
		}
	}
	e.copyLog = filepath.Join(t.TempDir(), "copies")
	// skopeo copy [flags] docker://<host>/<repo>/<image>@<digest> oci-archive:<path>
	// writes the manifest the registry holds for that digest
	// (http://<host>/v2/<repo>/<image>/manifests/<digest>), or other bytes
	// when <path>.tamper exists; skopeo inspect --raw oci-archive:<path>
	// prints it.
	skopeo := `#!/bin/bash
if [ "$1" = inspect ]; then src=${@: -1}; exec cat "${src#oci-archive:}"; fi
printf '%s\n' "$*" >> '` + e.copyLog + `'
src=${@: -2:1}; dst=${@: -1}; dst=${dst#oci-archive:}
if [ -e "$dst.tamper" ]; then echo '{"other":1}' > "$dst"; exit 0; fi
ref=${src#docker://}; host=${ref%%/*}; path=${ref#*/}; name=${path%@*}; digest=${path##*@}
exec curl -fsS -o "$dst" -H "Authorization: Bearer anonymous-pull" "http://$host/v2/$name/manifests/$digest"
`
	if err := os.WriteFile(filepath.Join(e.bin, "skopeo"), []byte(skopeo), 0o755); err != nil {
		t.Fatal(err)
	}
	return e
}

func (e *promoteEnv) run(t *testing.T, mode string, extra ...string) (int, string, string) {
	t.Helper()
	outFile := filepath.Join(t.TempDir(), "github-output")
	env := append([]string{
		"PATH=" + e.bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME=" + t.TempDir(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
		"REGISTRY_HOST=" + strings.TrimPrefix(e.srv.URL, "http://"), "REPOSITORY=" + repository,
		"SHA=" + e.release, "VERSION=" + version, "TAG=" + version,
		"MANAGER_DIGEST=" + e.digests["manager"], "INSTANCE_MANAGER_DIGEST=" + e.digests["instance-manager"],
		"ARCHIVE_DIR=" + e.archives, "INSECURE=true", "ATTEMPTS=2", noRetryDelay,
		"GITHUB_OUTPUT=" + outFile,
	}, extra...)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", filepath.Join(repoRoot(), "hack", candidateScript), mode)
	cmd.Dir = e.repo
	cmd.Env = env
	cmd.WaitDelay = time.Second
	out, err := cmd.CombinedOutput()
	written, _ := os.ReadFile(outFile)
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0, string(out), string(written)
	case errors.As(err, &exit):
		return exit.ExitCode(), string(out), string(written)
	default:
		t.Fatalf("run: %v\n%s", err, out)
		return -1, "", ""
	}
}

func (e *promoteEnv) copies() string {
	data, _ := os.ReadFile(e.copyLog)
	return string(data)
}

func (e *promoteEnv) problems() []string {
	e.reg.mu.Lock()
	defer e.reg.mu.Unlock()
	return e.reg.problems
}

// The candidate's images are copied by digest into the archives, and the
// manifest in each archive is the candidate's.
func TestPromoteCopiesTheCandidateUnchanged(t *testing.T) {
	for _, needAuth := range []bool{false, true} {
		t.Run(fmt.Sprintf("anonymous token %t", needAuth), func(t *testing.T) {
			e := newPromoteEnv(t)
			e.reg.needAuth = needAuth
			code, out, written := e.run(t, modeCopy)
			if code != 0 {
				t.Fatalf("exit %d\n%s", code, out)
			}
			for _, name := range promoteImages {
				data, err := os.ReadFile(filepath.Join(e.archives, name+".oci.tar"))
				if err != nil || fmt.Sprintf("sha256:%x", sha256.Sum256(data)) != e.digests[name] {
					t.Errorf("the %s archive does not hold the candidate manifest: %v", name, err)
				}
				if !strings.Contains(written, name+"-digest="+e.digests[name]+"\n") ||
					!strings.Contains(written, name+"-id=sha256:") {
					t.Errorf("the output does not name the %s digest and configuration: %q", name, written)
				}
				want := "docker://" + strings.TrimPrefix(e.srv.URL, "http://") + "/" + repository + "/" + name +
					"@" + e.digests[name]
				if !strings.Contains(e.copies(), want) {
					t.Errorf("%s was not copied by digest: %q", name, e.copies())
				}
			}
			if !strings.Contains(written, "release-commit-checked=true\n") {
				t.Errorf("the output does not say the release commit was checked: %q", written)
			}
			for _, flag := range []string{"--preserve-digests", "--src-no-creds"} {
				if strings.Count(e.copies(), flag) != 2 {
					t.Errorf("skopeo copy is not given %s: %q", flag, e.copies())
				}
			}
			if p := e.problems(); len(p) > 0 {
				t.Errorf("registry problems: %v", p)
			}
		})
	}
}

// Every refusal happens before anything is copied.
func TestPromoteRefusesAnImageThatIsNotTheCandidate(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(e *promoteEnv) []string
		wantOut string
	}{
		{"a wrong candidate digest", func(e *promoteEnv) []string {
			return []string{"MANAGER_DIGEST=" + digestOf('c')}
		}, "holds " + "sha256:"},
		{"a missing development tag", func(e *promoteEnv) []string {
			delete(e.reg.tags, "instance-manager:main-"+e.release)
			return nil
		}, "instance-manager:main-"},
		{"a revision label of another commit", func(e *promoteEnv) []string {
			d := e.reg.image("manager", otherSHA, "linux/amd64")
			e.reg.tags["manager:main-"+e.release] = d
			return []string{"MANAGER_DIGEST=" + d}
		}, "labelled with revision '" + otherSHA + "'"},
		{"another platform", func(e *promoteEnv) []string {
			d := e.reg.image("manager", e.release, "linux/arm64")
			e.reg.tags["manager:main-"+e.release] = d
			return []string{"MANAGER_DIGEST=" + d}
		}, "is not a linux/amd64 image"},
		{"an image index", func(e *promoteEnv) []string {
			d := e.reg.add([]byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json"}`))
			e.reg.tags["manager:main-"+e.release] = d
			return []string{"MANAGER_DIGEST=" + d}
		}, "not a single-platform image manifest"},
		{"a registry error", func(e *promoteEnv) []string {
			e.reg.fail500 = true
			return nil
		}, "Could not read manager:main-"},
		// A 404 without MANIFEST_UNKNOWN or NAME_UNKNOWN is not proof that
		// the tag is absent: it is read as unknown, retried and refused.
		{"a 404 without a registry error code", func(e *promoteEnv) []string {
			e.reg.plain404 = true
			return nil
		}, "Could not read manager:main-"},
		// The tag answers the candidate digest, but the bytes stored under
		// that digest hash to something else.
		{"manifest bytes that do not hash to the candidate digest", func(e *promoteEnv) []string {
			d := e.digests["manager"]
			e.reg.blobs[d] = append(append([]byte(nil), e.reg.blobs[d]...), ' ')
			return nil
		}, "does not hash to that digest"},
		// The manifest names a configuration digest whose stored bytes hash
		// to something else.
		{"a configuration that does not hash to the digest the manifest names", func(e *promoteEnv) []string {
			var m struct {
				Config struct {
					Digest string `json:"digest"`
				} `json:"config"`
			}
			if err := json.Unmarshal(e.reg.blobs[e.digests["manager"]], &m); err != nil {
				panic(err)
			}
			e.reg.blobs[m.Config.Digest] = []byte(`{"architecture":"amd64","os":"linux"}`)
			return nil
		}, "does not hash to sha256:"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newPromoteEnv(t)
			e.reg.mu.Lock()
			extra := c.prepare(e)
			e.reg.mu.Unlock()
			code, out, written := e.run(t, modeCopy, extra...)
			if code != 1 || !strings.Contains(out, c.wantOut) {
				t.Errorf("exit %d, want 1 and %q in the output\n%s", code, c.wantOut, out)
			}
			if e.copies() != "" || written != "" {
				t.Errorf("something was copied or output: %q %q", e.copies(), written)
			}
		})
	}
	t.Run("a missing development tag says so", func(t *testing.T) {
		e := newPromoteEnv(t)
		delete(e.reg.tags, "manager:main-"+e.release)
		if code, out, _ := e.run(t, modeCopy); code != 1 || !strings.Contains(out, "does not exist") {
			t.Errorf("exit %d\n%s", code, out)
		}
	})
}

// Only the release PR merge commit is promoted, as publish.yml requires; the
// check comes before any registry request. A manual rehearsal may switch it
// off, and then says so.
func TestPromoteRequiresTheReleasePRMergeCommit(t *testing.T) {
	e := newPromoteEnv(t)
	cases := []struct {
		name, sha, wantOut string
	}{
		{"a commit that does not set the version", e.base, "does not set version 0.1.0"},
		{"a later commit that still names the version", e.later, "was already set before"},
		{"a commit that is not on main", e.offMain, "is not on main"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e.reg.mu.Lock()
			e.reg.requests = 0
			e.reg.mu.Unlock()
			code, out, _ := e.run(t, modeCopy, "SHA="+c.sha)
			if code != 1 || !strings.Contains(out, c.wantOut) {
				t.Errorf("exit %d, want 1 and %q\n%s", code, c.wantOut, out)
			}
			e.reg.mu.Lock()
			if e.reg.requests != 0 {
				t.Errorf("%d registry requests before the release commit was refused", e.reg.requests)
			}
			e.reg.mu.Unlock()
		})
	}
	if e.copies() != "" {
		t.Errorf("something was copied: %q", e.copies())
	}
	// A rehearsal on base, whose images exist as main-<base>.
	e.reg.mu.Lock()
	extra := []string{"SHA=" + e.base, "REQUIRE_RELEASE_COMMIT=false",
		"MANAGER_DIGEST=" + e.reg.tags["manager:main-"+e.base],
		"INSTANCE_MANAGER_DIGEST=" + e.reg.tags["instance-manager:main-"+e.base]}
	e.reg.mu.Unlock()
	code, out, written := e.run(t, modeCopy, extra...)
	if code != 0 || !strings.Contains(written, "release-commit-checked=false\n") {
		t.Errorf("a rehearsal: exit %d, output %q\n%s", code, written, out)
	}
}

// The manifest in the archive is checked after the copy. The tampered archive
// stays on disk, but the script fails and writes no output, so the workflow
// step fails and nothing is uploaded.
func TestPromoteRefusesACopyWithAnotherDigest(t *testing.T) {
	e := newPromoteEnv(t)
	if err := os.WriteFile(filepath.Join(e.archives, "instance-manager.oci.tar.tamper"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	code, out, written := e.run(t, modeCopy)
	if code != 1 || !strings.Contains(out, "The copied instance-manager holds manifest") || written != "" {
		t.Errorf("exit %d, output %q\n%s", code, written, out)
	}
}

// Malformed input stops the script without being echoed.
func TestPromoteRefusesMalformedInput(t *testing.T) {
	e := newPromoteEnv(t)
	const injectedCmd = "::warning::injected"
	for _, extra := range [][]string{
		{"SHA=" + strings.ToUpper(sha)},
		{"MANAGER_DIGEST=" + digestOf('a') + "\n" + injectedCmd},
		{"INSTANCE_MANAGER_DIGEST="},
		{"VERSION=v0.1.0\n" + injectedCmd},
		{"REQUIRE_RELEASE_COMMIT=no"},
	} {
		code, out, _ := e.run(t, modeCopy, extra...)
		if code != 2 || strings.Contains(out, injectedCmd) {
			t.Errorf("%q: exit %d, want 2 without the input echoed\n%s", extra, code, out)
		}
	}
	if code, out, _ := e.run(t, "build"); code != 2 {
		t.Errorf("an unknown mode: exit %d\n%s", code, out)
	}
	if e.copies() != "" {
		t.Errorf("something was copied: %q", e.copies())
	}
}

// Over https (INSECURE=false) the registry may name only an https token
// realm. An http realm, here the plain-HTTP stand-in that would answer it,
// is refused before any token is requested from it; an https realm is
// used. Only a plain-HTTP test registry (INSECURE=true, as in every other
// test here) may name an http realm.
func TestPromoteRefusesATokenRealmThatIsNotHTTPS(t *testing.T) {
	e := newPromoteEnv(t)
	tls := httptest.NewTLSServer(e.reg)
	t.Cleanup(tls.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tls.Certificate().Raw}),
		0o644); err != nil {
		t.Fatal(err)
	}
	e.reg.needAuth = true
	host := "REGISTRY_HOST=" + strings.TrimPrefix(tls.URL, "https://")
	tokens := func() int {
		e.reg.mu.Lock()
		defer e.reg.mu.Unlock()
		return e.reg.tokens
	}

	e.reg.realm = e.srv.URL + "/token"
	for _, mode := range []string{modeCopy, modePublic} {
		code, out, written := e.run(t, mode, host, "INSECURE=false", "CURL_CA_BUNDLE="+ca)
		if code != 1 || !strings.Contains(out, "without an https token realm") || written != "" {
			t.Errorf("an http realm, %s: exit %d, output %q\n%s", mode, code, written, out)
		}
	}
	if n := tokens(); n != 0 {
		t.Errorf("%d token requests to an http realm over https", n)
	}
	if e.copies() != "" {
		t.Errorf("something was copied: %q", e.copies())
	}

	e.reg.realm = tls.URL + "/token"
	code, out, _ := e.run(t, modePublic, host, "INSECURE=false", "CURL_CA_BUNDLE="+ca)
	if code != 0 || tokens() == 0 {
		t.Errorf("an https realm: exit %d, %d token requests\n%s", code, tokens(), out)
	}
}

// Before the push, main-<sha> must answer the candidate digest to a reader
// without credentials, which a private package would not.
func TestPromoteRequiresPublicPackages(t *testing.T) {
	for _, needAuth := range []bool{false, true} {
		e := newPromoteEnv(t)
		e.reg.needAuth = needAuth
		if code, out, _ := e.run(t, modePublic); code != 0 || !strings.Contains(out, "without credentials") {
			t.Errorf("public packages, anonymous token %t: exit %d\n%s", needAuth, code, out)
		}
	}
	e := newPromoteEnv(t)
	e.reg.fail500 = true
	if code, out, _ := e.run(t, modePublic); code != 1 || !strings.Contains(out, "Could not read manager:main-") {
		t.Errorf("an unreadable package: exit %d\n%s", code, out)
	}
	e = newPromoteEnv(t)
	if code, out, _ := e.run(t, modePublic, "MANAGER_DIGEST="+digestOf('c')); code != 1 ||
		!strings.Contains(out, "not the candidate digest") {
		t.Errorf("another digest: exit %d\n%s", code, out)
	}
	if e.copies() != "" {
		t.Errorf("something was copied: %q", e.copies())
	}
}

// After the push, the release tag and main-<sha> must both answer the
// candidate digest.
func TestPromoteComparesTheReleaseTagsAfterThePush(t *testing.T) {
	e := newPromoteEnv(t)
	for _, name := range promoteImages {
		e.reg.tags[name+":"+version] = e.digests[name]
	}
	if code, out, _ := e.run(t, modeCompare); code != 0 {
		t.Fatalf("matching tags: exit %d\n%s", code, out)
	}
	e.reg.tags["instance-manager:"+version] = e.reg.image("instance-manager", otherSHA, "linux/amd64")
	if code, out, _ := e.run(t, modeCompare); code != 1 || !strings.Contains(out, "not the candidate digest") {
		t.Errorf("a release tag with other bytes: exit %d\n%s", code, out)
	}
	delete(e.reg.tags, "instance-manager:"+version)
	if code, out, _ := e.run(t, modeCompare); code != 1 || !strings.Contains(out, "does not exist") {
		t.Errorf("a missing release tag: exit %d\n%s", code, out)
	}
	e.reg.tags["instance-manager:"+version] = e.digests["instance-manager"]
	delete(e.reg.tags, "manager:main-"+e.release)
	if code, out, _ := e.run(t, modeCompare); code != 1 || !strings.Contains(out, "does not exist") {
		t.Errorf("a missing development tag: exit %d\n%s", code, out)
	}
}

// The dry run builds without candidate digests and promotes with both; it
// never builds and copies in the same run, and copies only with the
// workflow's own script after the commit was checked.
func TestDryRunPromoteMode(t *testing.T) {
	text, wf := readWorkflow(t, dryRunFile)
	build := wf.Jobs["build-images"]
	index := map[string]int{}
	for k, s := range build.Steps {
		index[s.Name] = k
	}
	const modeStep = "Choose between building and promoting the images"
	const copyStep = "Copy the candidate images by digest"
	if index[modeStep] != 1 {
		t.Errorf("the mode is chosen in step %d; want right after the format check", index[modeStep])
	}
	const isBuild = "steps.mode.outputs.mode == 'build'"
	for _, name := range []string{"Set up Docker Buildx", "Build the manager image without pushing",
		"Build the Instance Manager image without pushing"} {
		if s := build.Steps[index[name]]; s.If != isBuild {
			t.Errorf("step %q runs if %q; want only in build mode", name, s.If)
		}
	}
	cp := build.Steps[index[copyStep]]
	if cp.If != "steps.mode.outputs.mode == 'promote'" || cp.Run != ".release-check/hack/"+candidateScript+" copy" {
		t.Errorf("the copy step runs %q if %q", cp.Run, cp.If)
	}
	if index[copyStep] < index[metaStepName] || index[copyStep] < index[versionStepName] ||
		index[copyStep] > index["Record the archive checksums before any candidate code runs"] {
		t.Error("the copy step is not after the commit and version checks and before the archive record")
	}
	want := map[string]string{
		"SHA":                     "${{ steps.meta.outputs.sha }}",
		"MANAGER_DIGEST":          inputManagerDigest,
		"INSTANCE_MANAGER_DIGEST": inputIMDigest,
		"REQUIRE_RELEASE_COMMIT":  "${{ inputs.allow-non-release-commit != true }}",
		"ARCHIVE_DIR":             "${{ runner.temp }}/images",
	}
	for k, v := range want {
		if cp.Env[k] != v {
			t.Errorf("the copy step's %s is %q; want %q", k, cp.Env[k], v)
		}
	}
	sparse, _ := build.Steps[index["Clone the version check"]].With["sparse-checkout"].(string)
	if !strings.Contains(sparse, "hack/"+candidateScript+"\n") {
		t.Error("the workflow's own copy of the promote script is not cloned")
	}
	archives := build.Steps[index["Record the archive checksums before any candidate code runs"]]
	if archives.Env["MANAGER_DIGEST"] !=
		"${{ steps.manager.outputs.digest || steps.candidate.outputs.manager-digest }}" {
		t.Errorf("the archive record checks %q", archives.Env["MANAGER_DIGEST"])
	}
	// publish.yml cannot pass the rehearsal switch.
	call, _ := wf.On["workflow_call"].(map[string]any)
	callInputs, _ := call["inputs"].(map[string]any)
	if _, ok := callInputs["allow-non-release-commit"]; ok {
		t.Error("a calling workflow can switch off the release commit check")
	}
	if !strings.Contains(text, "manager-digest:") {
		t.Error("the dry run takes no candidate digest")
	}

	if build.Steps[index[modeStep]].Env["DEV_IMAGES_RUN"] != "${{ needs.dev-images-run.outputs.run-id }}" {
		t.Error("the mode step is not given the dev-images.yml run that dev-images-run found")
	}
	script := build.Steps[index[modeStep]].Run
	d := digestOf('a')
	const runID = "46821764494"
	cases := []struct {
		m, im, allow, run, mode string
	}{
		{"", "", strFalse, "", "build"},
		{d, d, strFalse, runID, "promote"},
		{d, d, strTrue, runID, "promote"},
		{"", "", strTrue, "", ""},
		{d, "", strFalse, runID, ""},
		{"", d, strFalse, runID, ""},
		{d, "sha256:" + strings.Repeat("A", 64), strFalse, runID, ""},
		{d, d + "\n::warning::injected", strFalse, runID, ""},
		// Promote mode without the dev-images.yml run, or with a malformed
		// one, and build mode with a run, are refused.
		{d, d, strFalse, "", ""},
		{d, d, strFalse, "0", ""},
		{d, d, strFalse, runID + "\n::warning::injected", ""},
		{"", "", strFalse, runID, ""},
	}
	for _, c := range cases {
		outFile := filepath.Join(t.TempDir(), "out")
		code, out := runStep(t, t.TempDir(), script, "INPUT_MANAGER_DIGEST="+c.m, "INPUT_IM_DIGEST="+c.im,
			"ALLOW_NON_RELEASE="+c.allow, "DEV_IMAGES_RUN="+c.run, "GITHUB_OUTPUT="+outFile)
		written, _ := os.ReadFile(outFile)
		want := "mode=" + c.mode + "\ndev-images-run=" + c.run + "\n"
		if (code == 0) != (c.mode != "") || (c.mode != "" && string(written) != want) ||
			strings.Contains(out, "::warning::injected") {
			t.Errorf("%q %q %s %q: exit %d, output %q\n%s", c.m, c.im, c.allow, c.run, code, written, out)
		}
	}
}

// The job that finds the dev-images.yml run fetches and queries only in
// promote mode, with the workflow's own script, before build-images. Its first
// step, the install profile check, runs in every mode.
func TestDryRunFindsTheDevImagesRunFirst(t *testing.T) {
	_, wf := readWorkflow(t, dryRunFile)
	build := wf.Jobs["build-images"]
	runJob := wf.Jobs[devImagesRunJob]
	if p := runJob.Permissions; len(p) != 2 || p["contents"] != permRead || p["actions"] != permRead {
		t.Errorf("%s has permissions %v; want contents: read and actions: read", devImagesRunJob, p)
	}
	if build.Needs != devImagesRunJob {
		t.Errorf("build-images needs %v; want %s", build.Needs, devImagesRunJob)
	}
	const promoteOnly = "inputs.manager-digest != '' || inputs.instance-manager-digest != ''"
	var found bool
	for k, s := range runJob.Steps {
		// The install profile is checked first and in every mode, so that an
		// unknown profile is refused before this job fetches anything.
		if k == 0 && s.Name == profileStepName && s.If == "" {
			continue
		}
		if s.If != promoteOnly {
			t.Errorf("step %q of %s runs if %q; want only in promote mode", s.Name, devImagesRunJob, s.If)
		}
		if strings.HasPrefix(s.Uses, "actions/checkout@") && s.With["ref"] != workflowSHA {
			t.Errorf("%s checks out %v; want the workflow's own commit", devImagesRunJob, s.With["ref"])
		}
		if s.Run == ".release-check/hack/"+devImagesRunScript {
			found = true
			if s.Env["SHA"] != "${{ inputs.sha }}" || s.Env["MANAGER_DIGEST"] != inputManagerDigest ||
				s.Env["INSTANCE_MANAGER_DIGEST"] != inputIMDigest || s.Env["GH_TOKEN"] != "${{ github.token }}" {
				t.Errorf("the run check is given %v", s.Env)
			}
		}
	}
	if !found {
		t.Error("the dry run does not run hack/" + devImagesRunScript)
	}
}

// publish.yml takes the candidate digests, verifies in promote mode only,
// requires the verified digests to be the candidate's, and reads the release
// tags back after the push, before the draft.
func TestPublishPromotesTheCandidate(t *testing.T) {
	_, wf := readWorkflow(t, "publish.yml")
	dispatch, _ := wf.On["workflow_dispatch"].(map[string]any)
	inputs, _ := dispatch["inputs"].(map[string]any)
	for _, image := range promoteImages {
		name := image + "-digest"
		in, _ := inputs[name].(map[string]any)
		if in["required"] != true {
			t.Errorf("input %s is not required", name)
		}
		if wf.Jobs["verify"].With[name] != "${{ inputs."+name+" }}" {
			t.Errorf("verify is not given %s", name)
		}
	}
	pub := wf.Jobs["publish-production"]
	index := map[string]int{}
	for k, s := range pub.Steps {
		index[s.Name] = k
	}
	check := pub.Steps[index["Check the verified files against the build outputs"]]
	if check.Env["VERIFY_MODE"] != "${{ needs.verify.outputs.mode }}" ||
		check.Env["VERIFY_RELEASE_COMMIT"] != "${{ needs.verify.outputs.release-commit-checked }}" ||
		check.Env["CANDIDATE_MANAGER_DIGEST"] != inputManagerDigest ||
		check.Env["CANDIDATE_IM_DIGEST"] != inputIMDigest ||
		!strings.Contains(check.Run, `[ "$VERIFY_MODE" != promote ] || [ "$VERIFY_RELEASE_COMMIT" != true ]`) ||
		!strings.Contains(check.Run, `[ "$MANAGER_DIGEST" != "$CANDIDATE_MANAGER_DIGEST" ]`) ||
		!strings.Contains(check.Run, `[ "$IM_DIGEST" != "$CANDIDATE_IM_DIGEST" ]`) {
		t.Error("publish-production does not require the verified digests to be the candidate's, copied in promote mode")
	}
	const compare = "Check that the release tags hold the candidate digests"
	k, ok := index[compare]
	if !ok || k < index["Push the verified images"] || k > index["Draft the release with the verified files"] {
		t.Fatal("the release tags are not read back between the push and the draft")
	}
	s := pub.Steps[k]
	if !strings.Contains(s.Run, ".release-tools/hack/"+candidateScript+" compare") ||
		s.Env["MANAGER_DIGEST"] != inputManagerDigest ||
		s.Env["INSTANCE_MANAGER_DIGEST"] != inputIMDigest ||
		s.Env["TAG"] != "${{ inputs.version }}" {
		t.Errorf("the comparison runs %q with %v", s.Run, s.Env)
	}
	sparse, _ := pub.Steps[index["Clone the publication scripts"]].With["sparse-checkout"].(string)
	if !strings.Contains(sparse, "hack/"+candidateScript+"\n") {
		t.Error("the workflow's own copy of the promote script is not cloned")
	}
	var format step
	for _, st := range wf.Jobs["release-commit"].Steps {
		if st.Name == "Check the format of the candidate image digests" {
			format = st
		}
	}
	d := digestOf('a')
	for _, c := range []struct {
		m, im string
		ok    bool
	}{{d, d, true}, {"", d, false}, {d, "", false}, {d, d + "\n::warning::injected", false}} {
		code, out := runStep(t, t.TempDir(), format.Run, "INPUT_MANAGER_DIGEST="+c.m, "INPUT_IM_DIGEST="+c.im)
		if (code == 0) != c.ok || strings.Contains(out, "::warning::injected") {
			t.Errorf("%q %q: exit %d\n%s", c.m, c.im, code, out)
		}
	}
}
