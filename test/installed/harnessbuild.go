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

package installed

import (
	"fmt"
	"runtime/debug"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// harnessBuild is what the running command's build information says of the
// source it was built from. No verdict of the run reads it; the release
// candidate verifier compares it with the candidate's commit. A value
// the build information does not hold is unknown, as under go test, go run or
// -buildvcs=false; the -commit flag declares the installed Operator's commit
// and does not stand in for it.
type harnessBuild struct {
	Revision string `json:"revision"`
	// Modified is "true" when Go found uncommitted or untracked files in the
	// tree at the build, "false" when it found none, and unknown otherwise.
	Modified  string `json:"modified"`
	GoVersion string `json:"goVersion"`
}

func readHarnessBuild() harnessBuild { return harnessBuildFrom(debug.ReadBuildInfo()) }

func harnessBuildFrom(info *debug.BuildInfo, ok bool) harnessBuild {
	build := harnessBuild{Revision: evidence.Unknown, Modified: evidence.Unknown, GoVersion: evidence.Unknown}
	if !ok || info == nil {
		return build
	}
	if info.GoVersion != "" {
		build.GoVersion = info.GoVersion
	}
	settings := map[string]string{}
	for _, s := range info.Settings {
		settings[s.Key] = s.Value
	}
	revision := settings["vcs.revision"]
	if revision == "" {
		// A modified flag says nothing without the revision it is about.
		return build
	}
	build.Revision = revision
	if modified := settings["vcs.modified"]; modified == "true" || modified == "false" {
		build.Modified = modified
	}
	return build
}

// note is the summary's line about the harness build.
func (b harnessBuild) note() string {
	return fmt.Sprintf("Harness build: revision %s, modified %s, %s", b.Revision, b.Modified, b.GoVersion)
}
