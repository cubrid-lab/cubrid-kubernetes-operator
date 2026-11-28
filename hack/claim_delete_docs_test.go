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

package hack

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The fixtures model the API server's UID comparison and the Pod's presence.
// Supplying only a name would delete whichever claim has that name.
const claimDeleteKubectl = `#!/bin/sh
case "$*" in
  '-n rebuild-doc get pvc data-member -o jsonpath={.metadata.uid}')
    printf '%s' "$RECORDED_UID"
    ;;
  'delete --raw /api/v1/namespaces/rebuild-doc/persistentvolumeclaims/data-member -f -')
    uid=$(cat claim)
    request=$(cat)
    case "$request" in
      '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"'"$uid"'"}}')
        rm claim
        ;;
      '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"'"$RECORDED_UID"'"}}')
        echo 'Conflict: the claim UID changed' >&2
        exit 1
        ;;
      *)
        echo 'Unexpected DeleteOptions' >&2
        exit 2
        ;;
    esac
    ;;
  '-n rebuild-doc delete pvc data-member'*)
    rm claim
    ;;
  '-n rebuild-doc delete pod member --timeout=5m')
    if [ -e claim ]; then
      echo 'Pod deleted before claim' >&2
    fi
    rm pod
    ;;
  *)
    echo "Unexpected kubectl command: $*" >&2
    exit 2
    ;;
esac
`

func TestDocRulesClaimDeleteUsesRecordedUID(t *testing.T) {
	for _, doc := range []struct {
		name      string
		path      string
		deletePod bool
	}{
		{"rebuild", "docs/observability.md", true},
		{"retention", "docs/operations/data-retention.md", false},
	} {
		t.Run(doc.name, func(t *testing.T) {
			content, err := os.ReadFile(filepath.Join(repoRoot, doc.path))
			if err != nil {
				t.Fatal(err)
			}
			var command string
			for _, afterFence := range strings.Split(string(content), "```sh\n")[1:] {
				block, _, _ := strings.Cut(afterFence, "```")
				if strings.Contains(block, "CLAIM_UID=") {
					command = block
					break
				}
			}
			if command == "" {
				t.Fatalf("could not find the claim deletion command in %s", doc.path)
			}
			command = strings.NewReplacer("<namespace>", "rebuild-doc", "<member>", "member",
				"<the UID you recorded>", "uid-a").Replace(command)

			for _, tc := range []struct {
				name string
				uid  string
			}{
				{"matching", "uid-a"},
				{"replaced", "uid-b"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					dir := t.TempDir()
					for name, contents := range map[string]string{
						"kubectl": claimDeleteKubectl,
						"claim":   tc.uid,
						"pod":     "present",
					} {
						if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o700); err != nil {
							t.Fatal(err)
						}
					}
					cmd := exec.CommandContext(t.Context(), "sh", "-c", command)
					cmd.Dir = dir
					cmd.Env = append(cmd.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
						"KUBECONFIG="+filepath.Join(dir, "kubeconfig"),
						"NS=rebuild-doc", "NAME=data-member", "RECORDED_UID=uid-a")
					out, err := cmd.CombinedOutput()
					claim, claimErr := os.ReadFile(filepath.Join(dir, "claim"))
					_, podErr := os.Stat(filepath.Join(dir, "pod"))
					if tc.uid != "uid-a" {
						if err == nil || !strings.Contains(string(out), "Conflict") ||
							claimErr != nil || string(claim) != tc.uid || podErr != nil {
							t.Fatalf("replacement must keep the claim and Pod: command=%v, claim=%q (%v), Pod=%v\n%s",
								err, claim, claimErr, podErr, out)
						}
						return
					}
					if err != nil || !os.IsNotExist(claimErr) {
						t.Fatalf("matching UID must delete the claim: command=%v, claim=%q (%v)\n%s",
							err, claim, claimErr, out)
					}
					if (doc.deletePod && !os.IsNotExist(podErr)) || (!doc.deletePod && podErr != nil) ||
						strings.Contains(string(out), "Pod deleted before claim") {
						t.Fatalf("unexpected Pod state or deletion order: %v\n%s", podErr, out)
					}
				})
			}
		})
	}
}
