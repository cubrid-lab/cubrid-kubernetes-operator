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

package evidence

import (
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	s00         = "S00"
	s03         = "S03"
	s06         = "S06"
	s07         = "S07"
	s14         = "S14"
	s16         = "S16"
	s98         = "S98"
	s99         = "S99"
	graceful    = "graceful"
	abrupt      = "abrupt"
	rotation    = "token-rotation"
	migration   = "token-migration"
	setupFailed = "setup failed"
	s03Abrupt   = "S03/abrupt"
	kind        = "kind"
	vmLab       = "needs the VM lab"
	s00Record   = "S00/record.json"
	s03History  = "S03/history.jsonl"
	// twoMastersHealthy is an outcome that must never happen.
	twoMastersHealthy = "two masters reported healthy"
	// brokersAlsoCut is why a run was a diagnostic.
	brokersAlsoCut = "the Brokers were also cut"
	notProven      = "fault_not_confirmed"
	testRunName    = "run-1"
	imRestart      = "instance-manager-restart"
)

// runDir returns a run directory holding the given evidence files.
func runDir(t *testing.T, files ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, f := range files {
		path := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestScenarioName(t *testing.T) {
	if got := (Scenario{ID: s03, Variant: abrupt}).Name(); got != s03Abrupt {
		t.Errorf("name = %q, want S03/abrupt", got)
	}
	if got := (Scenario{ID: s00}).Name(); got != s00 {
		t.Errorf("name = %q, want S00", got)
	}
}

// Each description says what the scenario checks, following the "What is
// checked" column of docs/testing/scenario-name-migration.md, so that wrong
// text such as S04 described as a Broker failure fails here. S09 is the one
// deliberate difference: "Former primary member rejoins" would read as a
// positive claim next to a failure, so it names the check instead. Every
// family is pinned here, and what a variant reads when it has no name of its
// own in the registry is pinned by TestScenarioDisplayName.
func TestScenarioDescriptions(t *testing.T) {
	want := map[string]string{
		"S00":     "Standalone database installation and real SQL",
		"S01":     "Three-member HA and read-write/read-only Broker access",
		"S02":     "Normal HA replication",
		s03:       "Primary database Pod termination and recovery",
		s03Abrupt: "Primary database Pod termination and recovery - abrupt, later master",
		"S04":     "Primary database VM failure",
		"S05":     "Broker process/Pod failure recovery",
		s06:       "Operator interruption and HA continuity",
		s07:       "HA network partition",
		"S08":     "Replication lag under repeated faults",
		"S09":     "Rejoin of a former primary member",
		"S10":     "Rebuild after persistent-volume data loss",
		"S11":     "Backup completion, faults and recovery",
		"S12":     "Restore into a new cluster and fault handling",
		"S12/" + imRestart: "Restore into a new cluster and fault handling - " +
			"instance manager restart, restoring placement",
		"S13": "Cluster deletion and data-retention policy",
		s14: "Instance Manager network isolation, token-checked requests, service-account permissions " +
			"and a search for leaked credentials",
		"S14/" + rotation:    "HA Instance Manager token rotation",
		"S14/" + migration:   "Migration from legacy Instance Manager token",
		"S15":                "Node drain and PodDisruptionBudget behavior",
		"LAB00":              "Installed Operator standalone connection and SQL smoke",
		"LAB00/preallocated": "Installed standalone preallocated ownership smoke",
		"LAB01":              "Installed three-member HA and SQL smoke",
	}
	for _, family := range registry.families {
		if _, ok := want[family.ID]; !ok {
			t.Errorf("the description of %s is not pinned here", family.ID)
		}
	}
	for key, description := range want {
		id, variant, _ := strings.Cut(key, "/")
		sc := Scenario{ID: id, Variant: variant}
		if got := sc.description(); got != description {
			t.Errorf("%s: description = %q, want %q", key, got, description)
		}
		display := description + " (" + key + ")"
		if got := sc.DisplayName(); got != display {
			t.Errorf("%s: display name = %q, want %q", key, got, display)
		}
		// A description that looked like a credential would lose words, or
		// its closing tag, on the way to junit.xml.
		if got := string(NewRedactor().Redact([]byte(display))); got != display {
			t.Errorf("%s: the redactor changed the display name to %q", key, got)
		}
	}
}

func TestScenarioDisplayName(t *testing.T) {
	tests := []struct {
		name string
		sc   Scenario
		want string
	}{
		{"a variant without its own description", Scenario{ID: s03, Variant: "abrupt-first-member"},
			"Primary database Pod termination and recovery - abrupt first member (S03/abrupt-first-member)"},
		{"unknown scenario", Scenario{ID: s99}, s99},
		{"unknown scenario with a variant", Scenario{ID: s99, Variant: "legacy"}, "S99/legacy"},
		{"reserved scenario with no accepted contract", Scenario{ID: s16}, s16},
		{"a legacy name with a result at each level reads as neither level's name", Scenario{ID: s06, Variant: testRestart},
			"Operator interruption and HA continuity - restart (S06/restart)"},
		{"a default placement keeps the text of schema version 1", Scenario{ID: "S12", Variant: "graceful-stop"},
			"Restore into a new cluster and fault handling - graceful stop (S12/graceful-stop)"},
		{"a variant that is not a lower-case slug", Scenario{ID: s03, Variant: "a b"}, "S03/a b"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.sc.DisplayName(); got != tc.want {
				t.Errorf("display name = %q, want %q", got, tc.want)
			}
		})
	}
	// Report readability must never change the matching key used by gates.
	if got := (Scenario{ID: s03, Variant: abrupt}).Name(); got != s03Abrupt {
		t.Errorf("gate key changed to %q", got)
	}
}

// A pass is only a pass when the fault was confirmed, nothing forbidden was
// seen and every listed evidence file exists.
func TestJudge(t *testing.T) {
	dir := runDir(t, s03History)
	tests := map[string]struct {
		in         Scenario
		want       Result
		wantReason string
	}{
		"pass with a confirmed fault and its evidence": {
			in:   Scenario{Result: Pass, FaultConfirmed: new(true), Evidence: []string{s03History}},
			want: Pass,
		},
		"pass without a fault to confirm": {
			in:   Scenario{Result: Pass, Evidence: []string{s03History}},
			want: Pass,
		},
		"pass with an unconfirmed fault": {
			in:         Scenario{Result: Pass, FaultConfirmed: new(false), Evidence: []string{s03History}},
			want:       Fail,
			wantReason: "fault was not confirmed",
		},
		"pass with a forbidden outcome": {
			in: Scenario{Result: Pass, NeverEvents: []string{twoMastersHealthy},
				Evidence: []string{s03History}},
			want:       Fail,
			wantReason: twoMastersHealthy,
		},
		"pass with a missing evidence file": {
			in:         Scenario{Result: Pass, Evidence: []string{s03History, "S03/timeline.jsonl"}},
			want:       Fail,
			wantReason: "S03/timeline.jsonl",
		},
		"pass with no evidence listed": {
			in:         Scenario{Result: Pass},
			want:       Fail,
			wantReason: "no evidence",
		},
		"pass with evidence outside the run directory": {
			in:         Scenario{Result: Pass, Evidence: []string{"../outside.json"}},
			want:       Fail,
			wantReason: "../outside.json",
		},
		"a result that is not one of the five": {
			in:         Scenario{Result: "passed", Evidence: []string{s03History}},
			want:       Fail,
			wantReason: `"passed"`,
		},
		"pass of a diagnostic run": {
			in: Scenario{Result: Pass, FaultConfirmed: new(true), Evidence: []string{s03History},
				Measurements: map[string]any{DiagnosticOnly: brokersAlsoCut}},
			want:       Blocked,
			wantReason: "diagnostic only, never a qualifying result: the Brokers were also cut",
		},
		"pass of a diagnostic run whose marker is not a reason": {
			in: Scenario{Result: Pass, FaultConfirmed: new(true), Evidence: []string{s03History},
				Measurements: map[string]any{DiagnosticOnly: false}},
			want:       Blocked,
			wantReason: "diagnostic only",
		},
		"pass of a diagnostic run that saw an outcome that must never happen": {
			in: Scenario{Result: Pass, FaultConfirmed: new(true), Evidence: []string{s03History},
				NeverEvents:  []string{twoMastersHealthy},
				Measurements: map[string]any{DiagnosticOnly: brokersAlsoCut}},
			want:       Fail,
			wantReason: twoMastersHealthy,
		},
		"pass of a diagnostic run whose fault was not confirmed": {
			in: Scenario{Result: Pass, FaultConfirmed: new(false), Evidence: []string{s03History},
				Measurements: map[string]any{DiagnosticOnly: brokersAlsoCut}},
			want:       Fail,
			wantReason: "fault was not confirmed",
		},
		"fail of a diagnostic run keeps its fail": {
			in: Scenario{Result: Fail, Reason: "an acknowledged write is missing",
				Measurements: map[string]any{DiagnosticOnly: brokersAlsoCut}},
			want:       Fail,
			wantReason: "an acknowledged write is missing",
		},
		"blocked keeps its reason": {
			in:         Scenario{Result: Blocked, Reason: notProven},
			want:       Blocked,
			wantReason: notProven,
		},
		"not run without a reason says so": {
			in:         Scenario{Result: NotRun},
			want:       NotRun,
			wantReason: "no reason recorded",
		},
	}
	for name, tc := range tests {
		got, reason := tc.in.Judge(dir)
		if got != tc.want {
			t.Errorf("%s: result = %q, want %q", name, got, tc.want)
		}
		if !strings.Contains(reason, tc.wantReason) || (tc.wantReason == "" && reason != "") {
			t.Errorf("%s: reason = %q, want it to contain %q", name, reason, tc.wantReason)
		}
	}
}

// A lane passes only when each required scenario and variant has a result
// and every result of it is judged a pass. A spec that ends without a Gomega
// failure can still record any of these verdicts.
func TestGate(t *testing.T) {
	dir := runDir(t, s00Record, s03History)
	abruptReq := Requirement{ID: s03, Variant: abrupt}
	gracefulReq := Requirement{ID: s03, Variant: graceful}
	lane := Lane{Name: kind, Required: []Requirement{{ID: s00}, abruptReq, gracefulReq}}
	pass := func(id, variant string) Scenario {
		return Scenario{ID: id, Variant: variant, Result: Pass, Evidence: []string{s00Record}}
	}
	passing := []Scenario{pass(s00, ""), pass(s03, abrupt), pass(s03, graceful)}
	// with returns the passing scenarios with the one of the same name replaced.
	with := func(sc Scenario) []Scenario {
		out := []Scenario{sc}
		for _, p := range passing {
			if p.Name() != sc.Name() {
				out = append(out, p)
			}
		}
		return out
	}
	tests := map[string]struct {
		lane      Lane
		scenarios []Scenario
		// want is part of the single problem expected; "" means the lane passes.
		want string
	}{
		"every required scenario and variant passed": {lane, passing, ""},
		"over the time limit": {lane, with(Scenario{ID: s03, Variant: abrupt, Result: Fail,
			Reason: "failover_limit exceeded: 41s > 30s", Evidence: []string{s03History}}), "failover_limit exceeded"},
		"time limit unset": {lane, with(Scenario{ID: s03, Variant: abrupt, Result: Blocked,
			Reason: "time_limit_unset"}), "S03/abrupt: blocked: time_limit_unset"},
		"a required variant missing": {lane, passing[:2], "S03/graceful: missing"},
		"a required scenario absent": {lane, passing[1:], "S00: missing"},
		"a variant recorded in place of the scenario": {Lane{Required: []Requirement{{ID: s03}}},
			passing[1:], "S03: missing"},
		"not run": {lane, with(Scenario{ID: s00, Result: NotRun, Reason: "linux/arm64"}),
			"S00: not_run: linux/arm64"},
		"not applicable where the lane does not allow it": {lane,
			with(Scenario{ID: s00, Result: NotApplicable, Reason: vmLab}), "S00: not_applicable"},
		"not applicable where the lane allows it": {
			Lane{Required: []Requirement{{ID: s00, NotApplicable: true}, abruptReq, gracefulReq}},
			with(Scenario{ID: s00, Result: NotApplicable, Reason: vmLab}), ""},
		"a pass without its evidence": {lane, with(Scenario{ID: s00, Result: Pass}), "S00: fail: claimed a pass"},
		"a result that is not one of the five": {lane,
			with(Scenario{ID: s00, Result: "passed", Evidence: []string{s00Record}}), `S00: fail: result "passed"`},
		"one of two results of a variant failed": {lane,
			append(passing, Scenario{ID: s03, Variant: abrupt, Result: Fail, Reason: "x"}), "S03/abrupt: fail: x"},
		"a lane that requires nothing": {Lane{Name: "kind-filtered"}, nil, "no scenario recorded"},
		"a scenario the lane does not require failed": {lane,
			append(passing, Scenario{ID: s07, Result: Fail, Reason: "x"}), "S07: fail: x"},
	}
	for name, tc := range tests {
		problems := tc.lane.Gate(Summary{Scenarios: tc.scenarios}, dir)
		switch {
		case tc.want == "" && len(problems) != 0:
			t.Errorf("%s: problems = %q, want none", name, problems)
		case tc.want != "" && (len(problems) != 1 || !strings.Contains(problems[0], tc.want)):
			t.Errorf("%s: problems = %q, want one containing %q", name, problems, tc.want)
		}
	}
}

// A problem line keeps the "<key>: <result>: <reason>" start of schema
// version 1, which test/installed/s11signature_test.go and readers of older
// results match, and a description only follows it.
func TestGateProblemLinesKeepTheStableKeyFirst(t *testing.T) {
	dir := runDir(t, s00Record)
	s00Pass := Scenario{ID: s00, Result: Pass, Evidence: []string{s00Record}}
	s00Lane := Lane{Required: []Requirement{{ID: s00}}}
	rotationLane := Lane{Required: []Requirement{{ID: s14, Variant: rotation}}}
	const rotationText = "(HA Instance Manager token rotation)"
	for _, tc := range []struct {
		name      string
		lane      Lane
		scenarios []Scenario
		want      string
	}{
		{"a missing requirement", rotationLane, nil,
			"S14/token-rotation: missing: no result was recorded " + rotationText},
		{"a blocked requirement", rotationLane,
			[]Scenario{{ID: s14, Variant: rotation, Result: Blocked, Reason: setupFailed}},
			"S14/token-rotation: blocked: setup failed " + rotationText},
		{"a requirement that was not run", rotationLane,
			[]Scenario{{ID: s14, Variant: rotation, Result: NotRun, Reason: setupFailed}},
			"S14/token-rotation: not_run: setup failed " + rotationText},
		{"a failed requirement", rotationLane,
			[]Scenario{{ID: s14, Variant: rotation, Result: Fail, Reason: "x"}},
			"S14/token-rotation: fail: x " + rotationText},
		{"a claimed pass without evidence", rotationLane,
			[]Scenario{{ID: s14, Variant: rotation, Result: Pass}},
			"S14/token-rotation: fail: claimed a pass, but no evidence is listed " + rotationText},
		{"a failure the lane does not require", s00Lane,
			[]Scenario{s00Pass, {ID: "S15", Result: Fail, Reason: "x"}},
			"S15: fail: x (Node drain and PodDisruptionBudget behavior)"},
		{"a missing requirement of unknown name", Lane{Required: []Requirement{{ID: s99}}}, nil,
			"S99: missing: no result was recorded"},
		{"a failure of unknown name the lane does not require", s00Lane,
			[]Scenario{s00Pass, {ID: s98, Result: Fail, Reason: "x"}}, "S98: fail: x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems := tc.lane.Gate(Summary{Scenarios: tc.scenarios}, dir)
			if len(problems) != 1 || problems[0] != tc.want {
				t.Errorf("problems = %q, want exactly %q", problems, tc.want)
			}
		})
	}
}

// Conclude's error, summary.json and the run case of junit.xml carry the same
// line, starting with the same key.
func TestConcludeKeepsTheStableKeyFirstEverywhere(t *testing.T) {
	const line = "S14/token-rotation: blocked: setup failed (HA Instance Manager token rotation)"
	dir := t.TempDir()
	summary := Summary{Scenarios: []Scenario{{ID: s14, Variant: rotation, Result: Blocked, Reason: setupFailed}}}
	err := summary.Conclude(dir, NewRedactor(), Lane{Name: kind, Required: []Requirement{{ID: s14, Variant: rotation}}})
	if want := "the run did not pass lane kind:\n" + line; err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got Summary
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Problems) != 1 || got.Problems[0] != line {
		t.Errorf("problems = %q, want exactly %q", got.Problems, line)
	}
	if j := junitVerdict(t, dir); !j.runIsFailure || j.run != line {
		t.Errorf("the run case of junit.xml says %q, want exactly %q", j.run, line)
	}
}

// Only the stable key matches a result to a requirement. Two scenarios with
// no description have the same empty description, a variant that differs only
// in a space or a hyphen reads the same to a person, and a result recorded
// under the readable name of a requirement is still a different scenario.
func TestGateMatchesTheStableKeyNotTheDisplayedText(t *testing.T) {
	dir := runDir(t, s00Record)
	pass := func(id, variant string) Scenario {
		return Scenario{ID: id, Variant: variant, Result: Pass, Evidence: []string{s00Record}}
	}
	const spaced, hyphenated = "a b", "a-b"
	for _, tc := range []struct {
		name      string
		required  Requirement
		scenarios []Scenario
		want      string
	}{
		{"a passing S98 does not satisfy a required S99", Requirement{ID: s99},
			[]Scenario{pass(s98, "")}, "S99: missing: no result was recorded"},
		{"a variant with a space does not satisfy one with a hyphen", Requirement{ID: s03, Variant: hyphenated},
			[]Scenario{pass(s03, spaced)},
			"S03/a-b: missing: no result was recorded (Primary database Pod termination and recovery - a b)"},
		{"a variant with a hyphen does not satisfy one with a space", Requirement{ID: s03, Variant: spaced},
			[]Scenario{pass(s03, hyphenated)}, "S03/a b: missing: no result was recorded"},
		{"a result recorded under the readable name does not satisfy the key", Requirement{ID: s03},
			[]Scenario{pass(Scenario{ID: s03}.DisplayName(), "")},
			"S03: missing: no result was recorded (Primary database Pod termination and recovery)"},
		{"a failure with no description is not taken for a required one", Requirement{ID: s99},
			[]Scenario{pass(s99, ""), {ID: s98, Result: Fail, Reason: "x"}}, "S98: fail: x"},
		{"a failure recorded under the readable name is not taken for the required one", Requirement{ID: s03},
			[]Scenario{pass(s03, ""), {ID: Scenario{ID: s03}.DisplayName(), Result: Fail, Reason: "x"}},
			Scenario{ID: s03}.DisplayName() + ": fail: x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lane := Lane{Required: []Requirement{tc.required}}
			problems := lane.Gate(Summary{Scenarios: tc.scenarios}, dir)
			if len(problems) != 1 || problems[0] != tc.want {
				t.Errorf("problems = %q, want exactly %q", problems, tc.want)
			}
		})
	}
}

// Conclude writes the verdict before it reports it, and a summary that could
// not be written fails the run.
func TestConclude(t *testing.T) {
	lane := Lane{Name: kind, Required: []Requirement{{ID: s00}, {ID: s03, Variant: graceful}}}
	passing := Summary{Scenarios: []Scenario{
		{ID: s00, Result: Pass, Evidence: []string{s00Record}},
		{ID: s03, Variant: graceful, Result: Pass, Evidence: []string{s00Record}},
	}}
	read := func(dir string) Summary {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
		if err != nil {
			t.Fatal(err)
		}
		var got Summary
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	dir := runDir(t, s00Record)
	if err := passing.Conclude(dir, NewRedactor(), lane); err != nil {
		t.Errorf("a passing run: %v", err)
	}
	if got := read(dir); got.Lane != kind || !got.Passed || len(got.Problems) != 0 {
		t.Errorf("a passing run wrote lane=%q passed=%v problems=%q", got.Lane, got.Passed, got.Problems)
	}

	dir = runDir(t, s00Record)
	failing := Summary{Scenarios: passing.Scenarios[:1]}
	err := failing.Conclude(dir, NewRedactor(), lane)
	if err == nil || !strings.Contains(err.Error(), "S03/graceful: missing") {
		t.Errorf("a run missing a required variant: err = %v", err)
	}
	if got := read(dir); got.Passed || len(got.Problems) != 1 {
		t.Errorf("a failing run wrote passed=%v problems=%q, want its problem", got.Passed, got.Problems)
	}
	if _, err := os.Stat(filepath.Join(dir, "junit.xml")); err != nil {
		t.Errorf("a failing run must keep junit.xml: %v", err)
	}

	dir = runDir(t, s00Record)
	err = passing.Conclude(dir, NewRedactor(), lane, "S03/abrupt: no step of the suite carries the label S03-abrupt")
	if err == nil || !strings.Contains(err.Error(), "S03-abrupt") {
		t.Errorf("a run with another problem: err = %v", err)
	}
	if got := read(dir); got.Passed || len(got.Problems) != 1 {
		t.Errorf("a run with another problem wrote passed=%v problems=%q", got.Passed, got.Problems)
	}

	// A regular file where the run directory should be cannot hold the summary.
	unwritable := filepath.Join(runDir(t, s00Record), s00Record)
	if err := passing.Conclude(unwritable, NewRedactor(), lane); err == nil {
		t.Error("a summary that could not be written passed the run")
	}
	if err := passing.Conclude("", NewRedactor(), lane); err == nil {
		t.Error("a run without a run directory passed")
	}
}

// A run killed before it concludes keeps the provisional summary.json the
// checkpoint wrote, and that summary never passes, even when every scenario
// recorded so far did.
func TestCheckpoint(t *testing.T) {
	passing := Summary{Scenarios: []Scenario{
		{ID: s00, Result: Pass, Evidence: []string{s00Record}},
		{ID: s03, Variant: graceful, Result: NotRun, Reason: "no step of the scenario started"},
	}}
	dir := runDir(t, s00Record)
	at := time.Date(2026, 10, 12, 10, 0, 0, 0, time.UTC)
	if err := passing.Checkpoint(dir, NewRedactor(), kind, at); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got Summary
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Passed || got.Lane != kind {
		t.Errorf("a checkpoint wrote lane=%q passed=%v, want lane %q and no pass", got.Lane, got.Passed, kind)
	}
	if len(got.Problems) != 1 || !strings.Contains(got.Problems[0], "did not finish") ||
		!strings.Contains(got.Problems[0], "2026-10-12T10:00:00Z") {
		t.Errorf("a checkpoint wrote problems=%q, want one saying the run did not finish and when", got.Problems)
	}
	if len(got.Scenarios) != 2 || got.Scenarios[0].Result != Pass || got.Scenarios[1].Result != NotRun {
		t.Errorf("a checkpoint wrote scenarios %+v, want the results recorded so far", got.Scenarios)
	}
	if !got.FinishedAt.IsZero() {
		t.Errorf("a checkpoint wrote finishedAt=%v, want it unset", got.FinishedAt)
	}
	report, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
	if err != nil {
		t.Fatalf("a checkpoint must write junit.xml too: %v", err)
	}
	var suite struct {
		Errors int `xml:"errors,attr"`
		Cases  []struct {
			Name  string `xml:"name,attr"`
			Error *struct {
				Message string `xml:"message,attr"`
			} `xml:"error"`
		} `xml:"testcase"`
	}
	if err := xml.Unmarshal(report, &suite); err != nil {
		t.Fatal(err)
	}
	if last := suite.Cases[len(suite.Cases)-1]; suite.Errors != 1 || last.Name != "run" ||
		last.Error == nil || !strings.Contains(last.Error.Message, "did not finish") {
		t.Errorf("a checkpoint's junit.xml = %s, want an error saying the run did not finish", report)
	}

	// The concluded summary takes the checkpoint's place.
	lane := Lane{Name: kind, Required: []Requirement{{ID: s00}}}
	if err := (Summary{Scenarios: passing.Scenarios[:1]}).Conclude(dir, NewRedactor(), lane); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	got = Summary{}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if !got.Passed || len(got.Problems) != 0 {
		t.Errorf("the concluded run wrote passed=%v problems=%q", got.Passed, got.Problems)
	}
	if err := passing.Checkpoint("", NewRedactor(), kind, at); err == nil {
		t.Error("a checkpoint without a run directory reported success")
	}
}

// junitReport is what junitVerdict reads from junit.xml.
type junitReport struct {
	tests, failures, errs int
	run                   string // the message of the run-level case
	hasRun                bool
	runIsFailure          bool     // the run-level case is a <failure>
	runIsError            bool     // the run-level case is an <error>
	skipped               []string // the names of the cases that are <skipped>
}

// junitVerdict reads junit.xml in dir: its counts, its run-level case, if it
// has one, and the cases that are skipped.
func junitVerdict(t *testing.T, dir string) junitReport {
	t.Helper()
	report, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	var suite struct {
		Tests    int `xml:"tests,attr"`
		Failures int `xml:"failures,attr"`
		Errors   int `xml:"errors,attr"`
		Cases    []struct {
			Name    string `xml:"name,attr"`
			Failure *struct {
				Message string `xml:"message,attr"`
			} `xml:"failure"`
			Error *struct {
				Message string `xml:"message,attr"`
			} `xml:"error"`
			Skipped *struct{} `xml:"skipped"`
		} `xml:"testcase"`
	}
	if err := xml.Unmarshal(report, &suite); err != nil {
		t.Fatal(err)
	}
	got := junitReport{tests: suite.Tests, failures: suite.Failures, errs: suite.Errors}
	for _, c := range suite.Cases {
		if c.Skipped != nil {
			got.skipped = append(got.skipped, c.Name)
		}
		if c.Name != "run" {
			continue
		}
		got.hasRun = true
		switch {
		case c.Failure != nil:
			got.runIsFailure = true
			got.run = c.Failure.Message
		case c.Error != nil:
			got.runIsError = true
			got.run = c.Error.Message
		}
	}
	return got
}

// The returned error, summary.json and the final junit.xml agree: a run that
// did not pass its lane has a failed run-level case carrying its problems,
// also when no scenario failed and also when it replaces a checkpoint, and a
// passing run, permitted skips included, has none (#460).
func TestConclude_JUnitCarriesTheLaneVerdict(t *testing.T) {
	lane := Lane{Name: kind, Required: []Requirement{
		{ID: s00}, {ID: s03, Variant: graceful}, {ID: s03, Variant: abrupt, NotApplicable: true},
	}}
	s00Pass := Scenario{ID: s00, Result: Pass, Evidence: []string{s00Record}}
	gracefulPass := Scenario{ID: s03, Variant: graceful, Result: Pass, Evidence: []string{s00Record}}
	abruptNA := Scenario{ID: s03, Variant: abrupt, Result: NotApplicable, Reason: "no abrupt stop in this lane"}
	at := time.Date(2026, 10, 12, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		summary    Summary
		other      []string
		checkpoint bool
		want       string // a problem the run-level case must carry; empty: the run passes
	}{
		{"a missing required variant", Summary{Scenarios: []Scenario{s00Pass, abruptNA}}, nil, false,
			"S03/graceful: missing"},
		{"a required scenario that was not run", Summary{Scenarios: []Scenario{
			s00Pass, {ID: s03, Variant: graceful, Result: NotRun, Reason: setupFailed}, abruptNA}}, nil, false,
			"S03/graceful: not_run"},
		{"a problem of the run alone", Summary{Scenarios: []Scenario{s00Pass, gracefulPass, abruptNA}},
			[]string{"S03/abrupt: no step of the suite carries the label S03-abrupt"}, false, "S03-abrupt"},
		{"a failing conclusion that replaces a checkpoint", Summary{Scenarios: []Scenario{
			s00Pass, {ID: s03, Variant: graceful, Result: NotRun, Reason: setupFailed}, abruptNA}}, nil, true,
			"S03/graceful: not_run"},
		{"a passing run with a permitted skip", Summary{Scenarios: []Scenario{s00Pass, gracefulPass, abruptNA}}, nil,
			true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := runDir(t, s00Record)
			if tc.checkpoint {
				if err := tc.summary.Checkpoint(dir, NewRedactor(), kind, at); err != nil {
					t.Fatal(err)
				}
			}
			err := tc.summary.Conclude(dir, NewRedactor(), lane, tc.other...)
			j := junitVerdict(t, dir)
			if tc.want == "" {
				if err != nil || j.hasRun || j.failures+j.errs != 0 {
					t.Errorf("a passing run: err = %v, junit failures=%d errors=%d run case %v %q",
						err, j.failures, j.errs, j.hasRun, j.run)
				}
				return
			}
			if err == nil {
				t.Fatal("the run passed")
			}
			if !j.hasRun || j.failures < 1 || !strings.Contains(j.run, tc.want) {
				t.Errorf("junit.xml failures=%d errors=%d run case %v %q, want a failed run carrying %q",
					j.failures, j.errs, j.hasRun, j.run, tc.want)
			}
			if !j.runIsFailure || j.runIsError {
				t.Errorf("the run case of a concluded run is failure=%v error=%v, want a <failure>",
					j.runIsFailure, j.runIsError)
			}
			if j.tests != len(tc.summary.Scenarios)+1 {
				t.Errorf("junit.xml tests=%d, want %d scenarios and the run case", j.tests, len(tc.summary.Scenarios))
			}
			for _, sc := range tc.summary.Scenarios {
				if (sc.Result == NotRun || sc.Result == NotApplicable) && !slices.Contains(j.skipped, sc.Name()) {
					t.Errorf("junit.xml skipped cases %q, want %s among them", j.skipped, sc.Name())
				}
			}
			if strings.Contains(j.run, "did not finish") {
				t.Errorf("the final report kept the checkpoint's problem: %q", j.run)
			}
		})
	}
}

// WriteFile replaces a file in one step: a process killed while it writes
// leaves the previous content or the new one, never a part, and no temporary
// file remains after a write.
func TestWriteFileReplaces(t *testing.T) {
	dir := t.TempDir()
	r := NewRedactor()
	for _, content := range []string{"first\n", "second\n"} {
		if err := r.WriteFile(dir, "summary.json", []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil || string(data) != "second\n" {
		t.Errorf("summary.json = %q, %v; want the second write", data, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Errorf("the run directory holds %q, want only summary.json", names)
	}
	info, err := os.Stat(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("summary.json mode = %v, want 0600", info.Mode().Perm())
	}
}

func testSummary() Summary {
	return Summary{
		RunID:      testRunName,
		StartedAt:  time.Date(2026, 10, 12, 9, 30, 0, 0, time.UTC),
		FinishedAt: time.Date(2026, 10, 12, 10, 5, 12, 0, time.UTC),
		Environment: Environment{
			Level: kind, KubernetesVersion: "v1.37.0", OperatorCommit: "abc1234",
			OperatorImageDigest: "sha256:aaa", CubridImageDigest: "sha256:bbb", EngineVersion: "11.4.6",
		},
		Scenarios: []Scenario{
			{ID: s00, Result: Pass, Evidence: []string{s00Record},
				Measurements: map[string]any{"recoveryTime": Unknown, "acknowledgedMissing": 0}},
			{ID: s03, Variant: abrupt, Result: Pass, FaultConfirmed: new(false), Evidence: []string{s00Record}},
			{ID: "S04", Result: NotApplicable, Reason: vmLab},
			{ID: s07, Result: Blocked, Reason: notProven},
			{ID: "S10", Result: NotRun, Reason: "linux/arm64"},
		},
	}
}

func TestWriteSummaryJSON(t *testing.T) {
	dir := runDir(t, s00Record)
	summary := testSummary()
	summary.Notes = []string{"a step needed a second attempt"}
	if err := summary.Write(dir, NewRedactor()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got Summary
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("summary.json: %v\n%s", err, data)
	}
	if got.SchemaVersion != SchemaVersion || got.RunID != testRunName || got.Environment.OperatorCommit != "abc1234" {
		t.Errorf("summary header = %+v", got)
	}
	// What was not recorded is unknown, not empty.
	if got.Environment.ClientDriver != Unknown {
		t.Errorf("clientDriver = %q, want %q", got.Environment.ClientDriver, Unknown)
	}
	if len(got.Scenarios) != 5 {
		t.Fatalf("scenarios = %d, want 5", len(got.Scenarios))
	}
	if got.Scenarios[0].Result != Pass || got.Scenarios[0].Measurements["recoveryTime"] != Unknown {
		t.Errorf("S00 = %+v", got.Scenarios[0])
	}
	// The file holds the judged result, so a reader cannot take the claim for it.
	if got.Scenarios[1].Result != Fail || !strings.Contains(got.Scenarios[1].Reason, "fault was not confirmed") {
		t.Errorf("S03 = %+v, want a fail with its reason", got.Scenarios[1])
	}
	if !strings.Contains(string(data), `"neverEvents": []`) {
		t.Errorf("neverEvents must be written as an empty list:\n%s", data)
	}
	if len(got.Notes) != 1 || got.Notes[0] != summary.Notes[0] {
		t.Errorf("notes = %q, want %q", got.Notes, summary.Notes)
	}
}

// The readable text of a scenario is additive: a scenario with no description
// has no <system-out> at all, and the element follows the verdict's element.
func TestWriteJUnitDescribesOnlyKnownScenarios(t *testing.T) {
	dir := t.TempDir()
	summary := Summary{RunID: testRunName, Scenarios: []Scenario{
		{ID: s98, Result: Fail, Reason: "x"},
		{ID: s03, Variant: abrupt, Result: Fail, Reason: "x"},
		{ID: s00, Result: NotRun, Reason: "x"},
	}}
	if err := summary.Write(dir, NewRedactor()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	report := string(data)
	unknown, known, _ := strings.Cut(report, `<testcase name="S03/abrupt"`)
	if strings.Contains(unknown, "<system-out>") {
		t.Errorf("a scenario with no description has a <system-out>:\n%s", report)
	}
	verdict, description := strings.Index(known, "<failure"), strings.Index(known, "<system-out>")
	if verdict < 0 || description < verdict {
		t.Errorf("<system-out> must follow <failure>:\n%s", report)
	}
	skipped, description := strings.Index(known, "<skipped"), strings.LastIndex(known, "<system-out>")
	if skipped < 0 || description < skipped {
		t.Errorf("<system-out> must follow <skipped>:\n%s", report)
	}
}

// The redactor works on the text of the file, and takes "token: value" for a
// credential up to the next space or quote. A variant of that form in
// <system-out> would lose the closing tag with the value, so only a slug is
// ever copied into element text. junit.xml stays well-formed.
func TestWriteJUnitStaysWellFormedAfterRedaction(t *testing.T) {
	dir := t.TempDir()
	summary := Summary{RunID: testRunName, Scenarios: []Scenario{
		{ID: s03, Variant: "token: value", Result: Fail, Reason: "x"},
		{ID: s99, Variant: "token: value", Result: Fail, Reason: "x"},
	}}
	if err := summary.Write(dir, NewRedactor()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	var suite junitSuite
	if err := xml.Unmarshal(data, &suite); err != nil {
		t.Fatalf("junit.xml cannot be parsed after redaction: %v\n%s", err, data)
	}
	if len(suite.Cases) != 2 {
		t.Errorf("test cases = %d, want 2:\n%s", len(suite.Cases), data)
	}
	for _, c := range suite.Cases {
		if c.SystemOut != "" {
			t.Errorf("%s has <system-out> %q, want none for a variant that is not a slug", c.Name, c.SystemOut)
		}
	}
}

func TestWriteJUnit(t *testing.T) {
	dir := runDir(t, s00Record)
	if err := testSummary().Write(dir, NewRedactor()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "junit.xml"))
	if err != nil {
		t.Fatal(err)
	}
	var suite struct {
		Name     string `xml:"name,attr"`
		Tests    int    `xml:"tests,attr"`
		Failures int    `xml:"failures,attr"`
		Errors   int    `xml:"errors,attr"`
		Skipped  int    `xml:"skipped,attr"`
		Cases    []struct {
			Name      string `xml:"name,attr"`
			SystemOut string `xml:"system-out"`
			Failure   *struct {
				Message string `xml:"message,attr"`
			} `xml:"failure"`
			Error *struct {
				Message string `xml:"message,attr"`
			} `xml:"error"`
			Skipped *struct {
				Message string `xml:"message,attr"`
			} `xml:"skipped"`
		} `xml:"testcase"`
	}
	if err := xml.Unmarshal(data, &suite); err != nil {
		t.Fatalf("junit.xml: %v\n%s", err, data)
	}
	if suite.Name != testRunName || suite.Tests != 5 || suite.Failures != 1 || suite.Errors != 1 || suite.Skipped != 2 {
		t.Errorf("suite = %+v", suite)
	}
	c := suite.Cases
	if len(c) != 5 {
		t.Fatalf("test cases = %d, want 5", len(c))
	}
	if c[0].Name != s00 || c[0].Failure != nil || c[0].Error != nil || c[0].Skipped != nil {
		t.Errorf("pass must have no verdict child element: %+v", c[0])
	}
	if want := "Standalone database installation and real SQL (S00)"; c[0].SystemOut != want {
		t.Errorf("pass testcase output %q, want %q", c[0].SystemOut, want)
	}
	if c[1].Name != s03Abrupt || c[1].Failure == nil {
		t.Errorf("fail must be a failure: %+v", c[1])
	}
	if want := (Scenario{ID: s03, Variant: abrupt}).DisplayName(); c[1].SystemOut != want {
		t.Errorf("fail testcase output %q, want %q", c[1].SystemOut, want)
	}
	if c[2].Skipped == nil || c[2].Skipped.Message != "not_applicable: needs the VM lab" {
		t.Errorf("not applicable must be skipped with its reason: %+v", c[2])
	}
	// Blocked is an error, so that an unproven scenario is not shown as green.
	if c[3].Error == nil || c[3].Error.Message != "blocked: "+notProven || c[3].Skipped != nil {
		t.Errorf("blocked must be an error: %+v", c[3])
	}
	if c[4].Skipped == nil || c[4].Skipped.Message != "not_run: linux/arm64" {
		t.Errorf("not run must be skipped with its reason: %+v", c[4])
	}
}

func TestRedact(t *testing.T) {
	const (
		hunter2   = "hunter2"
		keyBody   = "MIIEvQIBADANBg"
		basicCred = "dXNlcjpwYXNzd29yZA"
	)
	r := NewRedactor("s3cr3t-token-value", "", "ab")
	tests := map[string]struct{ in, gone, kept string }{
		"a value that was registered": {
			in: "calling with s3cr3t-token-value now", gone: "s3cr3t-token-value", kept: "calling with [REDACTED] now"},
		"a bearer header": {
			in: "Authorization: Bearer abc.def-123\nnext", gone: "abc.def-123", kept: "Authorization: Bearer [REDACTED]\nnext"},
		"an environment variable": {
			in: "IM_TOKEN=tok123 OTHER=1", gone: "tok123", kept: "OTHER=1"},
		"a JSON field": {
			in: `{"password": "hunter2", "name": "cc"}`, gone: hunter2, kept: `"name": "cc"`},
		"a YAML field": {
			in: "secretAccessKey: wJalrXUtnFEMI\nbucket: backups", gone: "wJalrXUtnFEMI", kept: "bucket: backups"},
		"an access key id anywhere": {
			in: "used AKIAIOSFODNN7EXAMPLE for upload", gone: "AKIAIOSFODNN7EXAMPLE", kept: "for upload"},
		"a URL with credentials": {
			in: "s3 endpoint http://user:pw12345@s3mock:9090/bucket", gone: "pw12345", kept: "@s3mock:9090/bucket"},
		"an escaped JSON field": {
			in: `{\"password\":\"hunter2\",\"name\":\"cc\"}`, gone: hunter2, kept: `\"name\":\"cc\"`},
		"a single-quoted field": {
			in: "password='hunter2' user='dba'", gone: hunter2, kept: "user='dba'"},
		"a secretKey field": {
			in: `{"secretKey": "wJalrXUtnFEMI", "bucket": "b"}`, gone: "wJalrXUtnFEMI", kept: `"bucket": "b"`},
		"an apiKey field": {
			in: "apiKey=k3y-value-1 next", gone: "k3y-value-1", kept: "next"},
		"an api_key field": {
			in: "api_key: k3y-value-2\nnext: 1", gone: "k3y-value-2", kept: "next: 1"},
		"a private key in PEM form": {
			in:   "private_key: -----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg\n-----END PRIVATE KEY-----\nnext: 1",
			gone: keyBody, kept: "next: 1"},
		"an escaped PEM private key in JSON": {
			in: `{"private_key": "-----BEGIN RSA PRIVATE KEY-----\nMIIEvQIBADANBg` +
				`\n-----END RSA PRIVATE KEY-----\n", "id": "x"}`,
			gone: keyBody, kept: `"id": "x"`},
		"a basic authorization header": {
			in:   "Authorization: Basic dXNlcjpwYXNzd29yZA==\nnext",
			gone: basicCred, kept: "Authorization: Basic [REDACTED]\nnext"},
		"a CUBRID JDBC URL with a password": {
			in:   "jdbc:cubrid:cubrid-rw:33000:demodb:dba:s3cretpw:?charset=utf-8",
			gone: "s3cretpw", kept: "jdbc:cubrid:cubrid-rw:33000:demodb:dba:[REDACTED]:?charset=utf-8"},
		"a password in a URL query": {
			in: "http://h:8080/x?password=abc123&db=demodb", gone: "abc123", kept: "&db=demodb"},
		"an unquoted value with & and ; in a query": {
			in: "url?password=Pa&ss&db=demodb", gone: "Pa", kept: "&ss&db=demodb"},
		"a quoted value with &, ; and a backslash": {
			in: `"password": "Pa&ss;w\\0\"rd", "db": "demodb"`, gone: "ss;w", kept: `"db": "demodb"`},
		"a quoted value in escaped JSON with escapes inside": {
			in:   `{\"password\":\"Pa\\\\ss\\\"wd\",\"db\":\"demodb\"}`,
			gone: "wd", kept: `\"db\":\"demodb\"`},
		"escaped JSON with inner JSON escapes": {
			in:   `{\"password\":\"Pa\\u0026ss\\nword-tail\",\"db\":\"demodb\"}`,
			gone: "word-tail", kept: `\"db\":\"demodb\"`},
		"escaped JSON with an escaped slash": {
			in: `{\"token\":\"abc\\/def-tail\"}`, gone: "def-tail", kept: `{\"token\":\"[REDACTED]\"}`},
		"a quote that is not closed": {
			in: "failed to get token: \"unterminated\nnext line kept", gone: "unterminated", kept: "\nnext line kept"},
		"a single quote that is not closed": {
			in: "password='x1y2z3\nmany lines kept", gone: "x1y2z3", kept: "\nmany lines kept"},
		"basic authorization without padding": {
			in: "Authorization: Basic dXNlcjpwYXNzd29yZA", gone: basicCred, kept: "Authorization: Basic [REDACTED]"},
		"a curl --user= password": {
			in: "curl --user=dba:s3cr3tpw http://h", gone: "s3cr3tpw", kept: " http://h"},
		"a single-quoted value with a doubled quote, as SQL writes it": {
			in: "token: 'it''s-x9' next", gone: "s-x9", kept: "' next"},
		"a single-quoted value with a space": {
			in: "password='Pa ss;wd' next", gone: "ss;wd", kept: "' next"},
		"basic authorization in a JSON header": {
			in:   `{"Authorization": "Basic dXNlcjpwYXNzd29yZA=="}`,
			gone: basicCred, kept: `{"Authorization": "Basic [REDACTED]"}`},
		"basic authorization in a Go header map": {
			in: "map[Authorization:[Basic dXNlcjpwYXNzd29yZA==]]", gone: basicCred, kept: "]]"},
		"a curl user and password": {
			in: "curl -u dba:s3cr3tpw http://h", gone: "s3cr3tpw", kept: "curl -u dba:[REDACTED] http://h"},
		"a PEM private key cut short": {
			in: "private_key: -----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBg ...", gone: keyBody, kept: "private_key: "},
		"a token in a URL query ended by a semicolon": {
			in: "url?token=abc123;next=1", gone: "abc123", kept: ";next=1"},
	}
	for name, tc := range tests {
		got := string(r.Redact([]byte(tc.in)))
		if strings.Contains(got, tc.gone) {
			t.Errorf("%s: %q still contains %q", name, got, tc.gone)
		}
		if !strings.Contains(got, tc.kept) {
			t.Errorf("%s: %q lost %q", name, got, tc.kept)
		}
	}
	// A reference to a Secret is a name, not a secret, and a short registered
	// value must not blank ordinary text.
	plain := "credentialsSecretRef:\n  name: backup-credentials\nabout a table\n" +
		"valueFrom:\n  secretKeyRef:\n    name: c-im-token\n    key: token\n" +
		`"tokenFound": 0, "secretRef": "s"` + "\na basic check passed\nbasic authentication is off\n" +
		"password=\"\" token: \"\" password='' docker run -u 1000:1000 img\n" +
		"jdbc:cubrid:cubrid-rw:33000:demodb:dba::?charset=utf-8\n"
	if got := string(r.Redact([]byte(plain))); got != plain {
		t.Errorf("redaction changed text without credentials:\n%s", got)
	}
}

// Redaction keeps indented JSON valid when a key that names a credential
// opens an object or an array, as "staleToken": { did in the network
// partition lane's record.json on the VM lab: the brace or bracket is the
// structure, not a value. A string value under such a key is still removed.
func TestRedactKeepsJSONValidWhenACredentialKeyOpensAnObjectOrArray(t *testing.T) {
	const secret = "token-s3cr3t-full-value"
	doc := map[string]any{
		"staleToken":    map[string]any{"kind": "the current token altered", "tokenPrefix": "token-s3..."},
		"releaseTokens": []any{"a"},
		"token":         []any{map[string]any{"name": "n"}},
		"password":      map[string]any{},
		"nested":        map[string]any{"token": secret, "secret": []any{}},
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got := NewRedactor().Redact(data)
	if !json.Valid(got) {
		t.Fatalf("redacted JSON does not parse:\n%s", got)
	}
	if strings.Contains(string(got), secret) {
		t.Errorf("the token value was kept:\n%s", got)
	}
	var back map[string]any
	if err := json.Unmarshal(got, &back); err != nil {
		t.Fatal(err)
	}
	if stale, ok := back["staleToken"].(map[string]any); !ok || stale["kind"] != "the current token altered" {
		t.Errorf("staleToken = %v, want the object kept", back["staleToken"])
	}
	if nested := back["nested"].(map[string]any); nested["token"] != redacted {
		t.Errorf("nested token = %v, want it redacted", nested["token"])
	}
	for _, line := range []string{"token: {", "password=[", `"secret":{`} {
		if out := string(NewRedactor().Redact([]byte(line))); out != line {
			t.Errorf("%q redacted to %q, want an opening brace or bracket kept", line, out)
		}
	}
}

// A value learned during the run, a cluster's generated token for example, is
// removed from everything written after it was added.
// A registered value is also removed where it appears encoded: in base64,
// as a Secret's data shows it, in URL encoding and escaped in JSON.
func TestRedactEncoded(t *testing.T) {
	const secret = `p@ss w0rd/+"x\`
	r := NewRedactor(secret)
	for name, encoded := range map[string]string{
		"base64":              "cEBzcyB3MHJkLysieFw=",
		"base64 without pads": "cEBzcyB3MHJkLysieFw",
		"query encoding":      "p%40ss+w0rd%2F%2B%22x%5C",
		"path encoding":       "p@ss%20w0rd%2F+%22x%5C",
		"JSON":                `p@ss w0rd/+\"x\\`,
	} {
		in := "value " + encoded + " end"
		got := string(r.Redact([]byte(in)))
		if strings.Contains(got, encoded) || !strings.Contains(got, " end") {
			t.Errorf("%s: %q redacted to %q", name, in, got)
		}
	}
	// The base64 for URLs differs from standard base64 for this one.
	urlSafe := NewRedactor("??>>??>>")
	if got := string(urlSafe.Redact([]byte("v Pz8-Pj8_Pj4= Pz8+Pj8/Pj4= end"))); strings.Contains(got, "Pz8-Pj8_Pj4") ||
		strings.Contains(got, "Pz8+Pj8/Pj4") {
		t.Errorf("base64 variants of ??>>??>> remain in %q", got)
	}
	// The base64 of a short value is not registered: it occurs by chance.
	if got := string(NewRedactor("abcd").Redact([]byte("id YWJjZA end"))); got != "id YWJjZA end" {
		t.Errorf("the base64 of a short value was removed: %q", got)
	}
}

func TestRedactAdded(t *testing.T) {
	r := NewRedactor()
	r.Add("generated-cluster-token", "ab")
	got := string(r.Redact([]byte("calling with generated-cluster-token, about a table")))
	if got != "calling with [REDACTED], about a table" {
		t.Errorf("got %q", got)
	}
}

func TestWriteRedacts(t *testing.T) {
	dir := runDir(t, s00Record)
	r := NewRedactor("s3cr3t-token-value")
	s := testSummary()
	s.Scenarios[3].Reason = "request with s3cr3t-token-value was refused"
	if err := s.Write(dir, r); err != nil {
		t.Fatal(err)
	}
	if err := r.WriteFile(dir, "S07/logs/manager.log", []byte("token=s3cr3t-token-value\n")); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"summary.json", "junit.xml", "S07/logs/manager.log"} {
		data, err := os.ReadFile(filepath.Join(dir, f))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), "s3cr3t-token-value") {
			t.Errorf("%s contains the secret:\n%s", f, data)
		}
	}
	if err := r.WriteFile(dir, "../escape.log", []byte("x")); err == nil {
		t.Error("a path outside the run directory was accepted")
	}
}

// A run's evidence directory holds only that run's files. One that holds
// files already is refused, so that the files of an earlier run cannot be
// read as this run's (#310).
func TestRequireEmptyDir(t *testing.T) {
	base := t.TempDir()
	missing := filepath.Join(base, "not-created-yet")
	if err := RequireEmptyDir(missing); err != nil {
		t.Errorf("a directory that does not exist yet: %v", err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Errorf("the check created the directory")
	}

	empty := filepath.Join(base, "empty")
	if err := os.Mkdir(empty, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := RequireEmptyDir(empty); err != nil {
		t.Errorf("an empty directory: %v", err)
	}

	used := filepath.Join(base, "used")
	if err := os.MkdirAll(filepath.Join(used, s03, "abrupt"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(used, "summary.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := RequireEmptyDir(used)
	if err == nil {
		t.Fatal("a directory with the files of an earlier run was accepted")
	}
	for _, want := range []string{used, "summary.json", s03} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not name %s: %v", want, err)
		}
	}
	if _, statErr := os.Stat(filepath.Join(used, "summary.json")); statErr != nil {
		t.Errorf("the check removed a file: %v", statErr)
	}

	if err := RequireEmptyDir(filepath.Join(used, "summary.json")); err == nil {
		t.Error("a file was accepted as the evidence directory")
	}
}

// Leaks finds a registered credential in any file under the evidence
// directory, raw or in an encoding Redact removes, and names only the files
// (#587).
func TestLeaks(t *testing.T) {
	const secret = "s3cr3t-object-store-key"
	r := NewRedactor(secret)
	dir := t.TempDir()
	write := func(rel, content string) {
		t.Helper()
		path := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("summary.json", `{"result":"pass"}`)
	write("S14/result.txt", "places that showed the credential: 0\n")
	write("S03/history.jsonl", `{"error":"[REDACTED]"}`+"\n")
	leaks, err := r.Leaks(dir)
	if err != nil || len(leaks) != 0 {
		t.Fatalf("clean evidence: leaks %v, err %v", leaks, err)
	}

	write("S05/timeline.jsonl", `{"detail":"key `+secret+`"}`+"\n")
	write("S06/data.b64", base64.StdEncoding.EncodeToString([]byte(secret)))
	leaks, err = r.Leaks(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"S05/timeline.jsonl", "S06/data.b64"}; !slices.Equal(leaks, want) {
		t.Fatalf("leaks %v, want %v", leaks, want)
	}
	for _, l := range leaks {
		if strings.Contains(l, secret) {
			t.Fatalf("a leak report shows the credential: %q", l)
		}
	}

	// The escaped forms of a value with characters that URL and JSON encode.
	odd := NewRedactor(`a/b"c-secret value`)
	escaped := t.TempDir()
	for name, form := range map[string]string{"url.txt": "a%2Fb%22c-secret+value", "json.txt": `a/b\"c-secret value`} {
		if err := os.WriteFile(filepath.Join(escaped, name), []byte("x "+form+" y"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if leaks, err := odd.Leaks(escaped); err != nil || !slices.Equal(leaks, []string{"json.txt", "url.txt"}) {
		t.Fatalf("escaped forms: leaks %v, err %v", leaks, err)
	}

	// A link is refused, since it could point outside the evidence.
	if err := os.Symlink(filepath.Join(dir, "summary.json"), filepath.Join(dir, "link.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Leaks(dir); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("a link in the evidence: err %v", err)
	}
	if err := os.Remove(filepath.Join(dir, "link.json")); err != nil {
		t.Fatal(err)
	}

	if leaks, err := NewRedactor().Leaks(dir); err != nil || len(leaks) != 0 {
		t.Fatalf("no registered credential: leaks %v, err %v", leaks, err)
	}
	if _, err := r.Leaks(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("a missing evidence directory was not an error")
	}
}
