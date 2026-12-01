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
	"encoding/json"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	testHarnessRevision = "0123456789abcdef0123456789abcdef01234567"
	testHarnessGo       = "go1.26.0"
)

func testBuildInfo(settings ...string) *debug.BuildInfo {
	info := &debug.BuildInfo{GoVersion: testHarnessGo}
	for i := 0; i+1 < len(settings); i += 2 {
		info.Settings = append(info.Settings, debug.BuildSetting{Key: settings[i], Value: settings[i+1]})
	}
	return info
}

func TestHarnessBuildFromBuildInfo(t *testing.T) {
	const unknown = evidence.Unknown
	for name, tc := range map[string]struct {
		info *debug.BuildInfo
		ok   bool
		want harnessBuild
	}{
		"clean tree": {testBuildInfo("vcs.revision", testHarnessRevision, "vcs.modified", "false"), true,
			harnessBuild{Revision: testHarnessRevision, Modified: measuredFalse, GoVersion: testHarnessGo}},
		"dirty tree": {testBuildInfo("vcs.revision", testHarnessRevision, "vcs.modified", "true"), true,
			harnessBuild{Revision: testHarnessRevision, Modified: "true", GoVersion: testHarnessGo}},
		"no VCS stamp": {testBuildInfo("-buildvcs", "false"), true,
			harnessBuild{Revision: unknown, Modified: unknown, GoVersion: testHarnessGo}},
		"revision without a modified flag": {testBuildInfo("vcs.revision", testHarnessRevision), true,
			harnessBuild{Revision: testHarnessRevision, Modified: unknown, GoVersion: testHarnessGo}},
		"modified flag without a revision": {testBuildInfo("vcs.modified", "false"), true,
			harnessBuild{Revision: unknown, Modified: unknown, GoVersion: testHarnessGo}},
		"no build info": {nil, false,
			harnessBuild{Revision: unknown, Modified: unknown, GoVersion: unknown}},
	} {
		t.Run(name, func(t *testing.T) {
			if got := harnessBuildFrom(tc.info, tc.ok); got != tc.want {
				t.Fatalf("harnessBuildFrom() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestHarnessBuildSurvivesRedaction(t *testing.T) {
	build := harnessBuild{Revision: testHarnessRevision, Modified: "true", GoVersion: testHarnessGo}
	data, err := json.Marshal(map[string]any{"harnessBuild": build, "note": build.note()})
	if err != nil {
		t.Fatal(err)
	}
	if got := evidence.NewRedactor().Redact(data); string(got) != string(data) {
		t.Fatalf("redacted = %s, want %s", got, data)
	}
}

// A test binary carries no VCS stamp, so a run made by it records unknown,
// and the declared commit does not stand in for the revision.
func requireUnknownHarnessBuild(t *testing.T, got harnessBuild, notes []string) {
	t.Helper()
	if got.Revision != evidence.Unknown || got.Modified != evidence.Unknown || got.GoVersion == "" {
		t.Fatalf("harness build = %+v, want an unknown revision and modified flag", got)
	}
	if !slices.ContainsFunc(notes, func(n string) bool {
		return strings.HasPrefix(n, "Harness build: revision unknown, modified unknown, ")
	}) {
		t.Fatalf("notes = %q, want the harness build", notes)
	}
}

func TestRunRecordsTheHarnessBuild(t *testing.T) {
	f := newFixture(t)
	if err := f.runner.Run(t.Context(), f.cfg); err != nil {
		t.Fatal(err)
	}
	rec := readRecord(t, f.cfg.EvidenceDir)
	requireUnknownHarnessBuild(t, rec.HarnessBuild, readSummary(t, f.cfg.EvidenceDir).Notes)
}

func TestRunHARecordsTheHarnessBuild(t *testing.T) {
	cfg := testHAConfig(t)
	f := newHAFixture(t, cfg)
	if err := f.runner.RunHA(t.Context(), cfg); err != nil {
		t.Fatalf("RunHA() error = %v", err)
	}
	rec := readHARecord(t, cfg.EvidenceDir)
	requireUnknownHarnessBuild(t, rec.HarnessBuild, readSummary(t, cfg.EvidenceDir).Notes)
}
