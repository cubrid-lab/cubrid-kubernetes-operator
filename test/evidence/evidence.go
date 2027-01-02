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

// Package evidence writes the result of a validation run in the format of
// docs/testing/scenario-contract.md: summary.json, junit.xml, and files with
// credentials removed.
package evidence

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

// SchemaVersion is the version of summary.json this package writes.
const SchemaVersion = "2"

// Unknown is the value of a measurement that could not be taken. It is never
// replaced by zero.
const Unknown = "unknown"

// DiagnosticOnly is the measurement a runner records on a result whose run
// changed the scenario's registered fault or topology to answer a question,
// with why. Such a result is never a pass: Judge reads a claimed pass that
// carries it as blocked, whatever its value, so that it can never qualify
// as evidence of the registered scenario.
const DiagnosticOnly = "diagnosticOnly"

// Result is the outcome of one scenario run.
type Result string

const (
	Pass          Result = "pass"
	Fail          Result = "fail"
	Blocked       Result = "blocked"
	NotRun        Result = "not_run"
	NotApplicable Result = "not_applicable"
)

// Environment says what a run tested and where.
type Environment struct {
	Level               string `json:"level"`
	KubernetesVersion   string `json:"kubernetesVersion"`
	OperatorCommit      string `json:"operatorCommit"`
	OperatorImageDigest string `json:"operatorImageDigest"`
	CubridImageDigest   string `json:"cubridImageDigest"`
	EngineVersion       string `json:"engineVersion"`
	ClientDriver        string `json:"clientDriver"`
}

// Operations counts the client operations of a scenario by outcome.
type Operations struct {
	Attempted    int `json:"attempted"`
	Acknowledged int `json:"acknowledged"`
	Failed       int `json:"failed"`
	Unknown      int `json:"unknown"`
}

// Scenario is the result of one scenario, or of one of its variants.
type Scenario struct {
	ID      string `json:"id"`
	Variant string `json:"variant,omitempty"`
	Result  Result `json:"result"`
	Reason  string `json:"reason"`
	// FaultConfirmed is nil for a scenario that injects no fault.
	FaultConfirmed   *bool             `json:"faultConfirmed,omitempty"`
	CleanupSucceeded *bool             `json:"cleanupSucceeded,omitempty"`
	Limits           map[string]string `json:"limits,omitempty"`
	// Measurements holds numbers or durations; a value that was not measured
	// is Unknown.
	Measurements map[string]any `json:"measurements,omitempty"`
	Operations   *Operations    `json:"operations,omitempty"`
	NeverEvents  []string       `json:"neverEvents"`
	// TimeLimitOnly is set on a fail only when the runner showed that the
	// fail came from time limits alone: every safety rule held, every other
	// check ran and passed, and one or more limits that a measurement must
	// not exceed were exceeded. ExceededLimits names each of them with what
	// was measured, as "41.2s > 30s". A limit that a measurement must reach,
	// such as stable_period, is never in it. Neither field changes the raw
	// verdict, and a summary written without them reads as false and nil:
	// the cause of that fail is not shown.
	TimeLimitOnly  bool              `json:"timeLimitOnly,omitempty"`
	ExceededLimits map[string]string `json:"exceededLimits,omitempty"`
	// NoPromotion is set only on a blocked S07 master-isolated result whose
	// run ended because CUBRID promoted no member, and only when the run
	// showed that: the fault was confirmed, the managed read-write path was
	// proven closed, no write was acknowledged after the closure, every
	// other safety rule held, and no member but the cut-off master answered
	// as an active master in any sweep from the fault on. It is not a pass of
	// failover and does not change the raw verdict.
	NoPromotion bool `json:"noPromotion,omitempty"`
	// NoTriggerMasterKept is set only on a blocked S07 master-isolated result
	// whose run ended because no quarantine trigger was seen while the cut
	// held, and only when the run showed that: the fault was confirmed and
	// held for partition_duration, no member but the cut-off master answered
	// as an active master in any sweep from the fault on, every other
	// member's role was read in each of them, the cluster settled on that
	// master, no acknowledged write is missing and no rows differ between
	// members. The managed read-write path stayed open, so the cut-off master
	// kept acknowledging writes; this is a looser rule than NoPromotion
	// (maintainer decision of 2026-12-02 on #126, item 7). It is not a pass
	// of failover and does not change the raw verdict.
	NoTriggerMasterKept bool `json:"noTriggerMasterKept,omitempty"`
	// Evidence lists files relative to the run directory.
	Evidence []string `json:"evidence"`
}

// Summary is the content of summary.json.
type Summary struct {
	SchemaVersion string      `json:"schemaVersion"`
	RunID         string      `json:"runId"`
	StartedAt     time.Time   `json:"startedAt"`
	FinishedAt    time.Time   `json:"finishedAt"`
	Environment   Environment `json:"environment"`
	// Lane names the set of required scenarios the run was judged against;
	// Passed says whether it passed them, and Problems why not.
	Lane      string     `json:"lane"`
	Passed    bool       `json:"passed"`
	Problems  []string   `json:"problems"`
	Scenarios []Scenario `json:"scenarios"`
	// Notes are what a reader should know of steps outside the scenarios,
	// such as an attempt of a step that did not reach its precondition.
	Notes []string `json:"notes,omitempty"`

	// provisional marks a summary Checkpoint writes: its junit.xml carries
	// an error, so that CI tooling does not show an unfinished run as green.
	provisional bool

	// planned maps each scenario and variant that still holds the placeholder
	// Plan recorded to its index in Scenarios.
	planned map[Requirement]int
}

// summaryV2 is summary.json as schema version 2 holds it: version 1 with a key
// and a display name added to each scenario. Everything version 1 records stays
// in its place, so a reader of version 1's fields reads version 2 the same.
// Scenarios replaces the field of the embedded Summary. Summary stays what code
// works with: a key depends on the lane and level, which are known when a run
// is written, and a version 1 file can hold no such field.
type summaryV2 struct {
	Summary
	Scenarios []scenarioV2 `json:"scenarios"`
}

// scenarioV2 is a scenario with the identity the registry gives it under the
// lane and level of its run. Both are left out for a result the registry does
// not hold in that lane and level, such as a lab lane run at the kind level.
// The key is the identity; the display name is for people, and nothing matches
// on it.
type scenarioV2 struct {
	Key         string `json:"key,omitempty"`
	DisplayName string `json:"displayName,omitempty"`
	Scenario
}

// Name is the legacy name used by required-lane gates, evidence paths and
// JUnit: "S03/abrupt", or "S00" without a variant. Use DisplayName for reports.
func (s Scenario) Name() string {
	if s.Variant == "" {
		return s.ID
	}
	return s.ID + "/" + s.Variant
}

// variantSlug is what a variant must look like for its name to be copied into
// a description. The redactor reads "token: value" in the text of junit.xml
// as a credential and removes everything up to the next space or quote, which
// in element text includes the closing tag; a slug has no such form. It also
// keeps "a b" and "a-b" from reading the same.
var variantSlug = regexp.MustCompile(`^[a-z0-9-]*$`)

// description says what the scenario checks, or "" when that is not known.
func (s Scenario) description() string {
	if !variantSlug.MatchString(s.Variant) {
		return ""
	}
	if description, ok := registry.description(s.Name()); ok {
		return description
	}
	description, ok := registry.description(s.ID)
	if !ok || s.Variant == "" {
		return description
	}
	return description + " - " + strings.ReplaceAll(s.Variant, "-", " ")
}

// DisplayName is the scenario's name for people: its description followed by
// its stable key, or the key alone when no description is known. It appears
// in the <system-out> element of junit.xml, not in the testcase name. Name()
// and the ID and Variant fields stay what gates, filters and comparisons with
// earlier results use, and summary.json keeps them beside the canonical key.
func (s Scenario) DisplayName() string {
	if description := s.description(); description != "" {
		return description + " (" + s.Name() + ")"
	}
	return s.Name()
}

// problemLine is the line of a run's problems about this scenario. It starts
// with the legacy name, "<name>: <detail>", the format of schema versions 1 and
// 2, which readers may match on; the description, when there is one, only
// follows it.
func (s Scenario) problemLine(detail string) string {
	if description := s.description(); description != "" {
		return s.Name() + ": " + detail + " (" + description + ")"
	}
	return s.Name() + ": " + detail
}

// Judge returns the result a reader may rely on, given the run directory. A
// claimed pass becomes a fail when the fault was not confirmed or an outcome
// that must never happen was seen; otherwise it becomes blocked when its run
// was a diagnostic (DiagnosticOnly), and a fail when its evidence is missing.
func (s Scenario) Judge(dir string) (Result, string) {
	switch s.Result {
	case Pass:
	case Fail, Blocked, NotRun, NotApplicable:
		if s.Reason == "" {
			return s.Result, "no reason recorded"
		}
		return s.Result, s.Reason
	default:
		return Fail, fmt.Sprintf("result %q is not one of pass, fail, blocked, not_run, not_applicable", s.Result)
	}
	if s.FaultConfirmed != nil && !*s.FaultConfirmed {
		return Fail, "claimed a pass, but the fault was not confirmed"
	}
	if len(s.NeverEvents) > 0 {
		return Fail, "an outcome that must never happen was observed: " + strings.Join(s.NeverEvents, "; ")
	}
	// A diagnostic run is never a pass, but a violation or an unconfirmed
	// fault it recorded stays a fail, which a lane counts even for a
	// scenario it does not require.
	if why, diagnostic := s.Measurements[DiagnosticOnly]; diagnostic {
		return Blocked, fmt.Sprintf("diagnostic only, never a qualifying result: %v", why)
	}
	if len(s.Evidence) == 0 {
		return Fail, "claimed a pass, but no evidence is listed"
	}
	for _, rel := range s.Evidence {
		if !filepath.IsLocal(rel) {
			return Fail, fmt.Sprintf("evidence %s is outside the run directory", rel)
		}
		if info, err := os.Stat(filepath.Join(dir, rel)); err != nil || info.IsDir() {
			return Fail, fmt.Sprintf("claimed a pass, but evidence %s is missing", rel)
		}
	}
	return Pass, ""
}

// Requirement is one scenario, or one variant of it, that a lane requires.
type Requirement struct {
	ID      string
	Variant string
	// NotApplicable lets a not_applicable result satisfy the requirement. A
	// lane sets it only where its environment rules the scenario out, never
	// for work that was skipped.
	NotApplicable bool
}

// Lane is the set of scenarios a run must pass to validate one environment.
type Lane struct {
	Name     string
	Required []Requirement
}

// Gate returns why the summary does not pass the lane, one line per problem,
// or nothing when it passes. A required scenario passes when it has at least
// one result and every result of it is judged a pass, or not_applicable where
// the lane allows that. A scenario judged a fail is a problem even when the
// lane does not require it. A lane that requires nothing never passes: such
// a run proved nothing.
//
// A result is a record of a requirement when both are one check: when their
// legacy names resolve to one registry key under the lane's name and the level
// the summary records (ResolveAlias), or, where a name does not resolve, when
// the legacy names are equal. So a result recorded under another registered
// legacy name of a required check is held to the requirement, and a result
// whose name the registry does not hold at that level matches its exact name
// only, as before keys existed. A key written into a result's ID is not a
// legacy name and matches nothing. The problem lines keep the legacy name of
// the requirement.
func (l Lane) Gate(s Summary, dir string) []string { return registry.gate(l, s, dir) }

// checkIdentity is what Gate matches a requirement and a result on: the
// registry key of a legacy name that resolves under the run's lane and level,
// or the legacy name itself where it does not. Exactly one field is set, so a
// key never equals a name.
type checkIdentity struct {
	key, legacy string
}

func (r scenarioRegistry) identity(lane, level string, sc Scenario) checkIdentity {
	if entry, err := r.resolveResult(lane, level, sc); err == nil {
		return checkIdentity{key: entry.Key}
	}
	return checkIdentity{legacy: sc.Name()}
}

func (r scenarioRegistry) gate(l Lane, s Summary, dir string) []string {
	var problems []string
	if len(l.Required) == 0 {
		problems = append(problems, "no scenario recorded: the lane requires nothing, so the run proved nothing")
	}
	identify := func(sc Scenario) checkIdentity { return r.identity(l.Name, s.Environment.Level, sc) }
	results := make([]checkIdentity, len(s.Scenarios))
	for i, sc := range s.Scenarios {
		results[i] = identify(sc)
	}
	required := map[checkIdentity]bool{}
	for _, req := range l.Required {
		name := Scenario{ID: req.ID, Variant: req.Variant}
		want := identify(name)
		required[want] = true
		seen := false
		for i, sc := range s.Scenarios {
			if results[i] != want {
				continue
			}
			seen = true
			result, reason := sc.Judge(dir)
			if result == Pass || (result == NotApplicable && req.NotApplicable) {
				continue
			}
			problems = append(problems, name.problemLine(fmt.Sprintf("%s: %s", result, reason)))
		}
		if !seen {
			problems = append(problems, name.problemLine("missing: no result was recorded"))
		}
	}
	for i, sc := range s.Scenarios {
		if required[results[i]] {
			continue
		}
		if result, reason := sc.Judge(dir); result == Fail {
			problems = append(problems, sc.problemLine(fmt.Sprintf("%s: %s", result, reason)))
		}
	}
	return problems
}

// Conclude judges the run against the lane, writes summary.json and
// junit.xml with that verdict into dir, and returns an error when the run did
// not pass or the files could not be written. The files are written before
// the verdict is returned, so that a failed run keeps them. Other problems
// the run found, such as UnlabelledSteps, also fail it.
func (s Summary) Conclude(dir string, r *Redactor, lane Lane, other ...string) error {
	if dir == "" {
		return errors.New("no run directory is set: the evidence of a pass cannot be kept")
	}
	problems := append(lane.Gate(s, dir), other...)
	s.Lane, s.Passed, s.Problems = lane.Name, len(problems) == 0, problems
	var errs []error
	if err := s.Write(dir, r); err != nil {
		errs = append(errs, fmt.Errorf("could not write the run summary: %w", err))
	}
	if len(problems) > 0 {
		errs = append(errs, fmt.Errorf("the run did not pass lane %s:\n%s", lane.Name, strings.Join(problems, "\n")))
	}
	return errors.Join(errs...)
}

// Checkpoint writes summary.json and junit.xml with the results recorded so
// far, for a run that may be killed before it concludes. The checkpoint never
// passes: its one problem says the run did not finish and when it was
// written, and finishedAt is left unset. Conclude replaces it.
func (s Summary) Checkpoint(dir string, r *Redactor, lane string, at time.Time) error {
	if dir == "" {
		return errors.New("no run directory is set: the checkpoint cannot be kept")
	}
	s.Lane, s.Passed, s.FinishedAt, s.provisional = lane, false, time.Time{}, true
	s.Problems = []string{fmt.Sprintf("the run did not finish: this is what it recorded by %s",
		at.UTC().Format(time.RFC3339))}
	return s.Write(dir, r)
}

// Write stores summary.json and junit.xml in dir. Both hold the judged result
// of each scenario, and what the environment does not record as "unknown".
// junit.xml is written first, so that a process killed between the two
// leaves a summary.json no newer than junit.xml. When junit.xml cannot be
// stored, as when its redaction would leave it undecodable, summary.json is
// still written with the verdict and the error says why junit.xml is
// missing. A junit.xml of an earlier write is then removed, as its
// diagnostics may be older than those of summary.json, so that ReadRun
// reports the report missing; an error to remove it is returned too. A
// summary.json that cannot be stored likewise removes that of an earlier
// write, whose verdicts are older than those of the new junit.xml.
func (s Summary) Write(dir string, r *Redactor) error {
	out := s
	out.SchemaVersion = SchemaVersion
	for _, field := range []*string{
		&out.Environment.Level, &out.Environment.KubernetesVersion, &out.Environment.OperatorCommit,
		&out.Environment.OperatorImageDigest, &out.Environment.CubridImageDigest,
		&out.Environment.EngineVersion, &out.Environment.ClientDriver,
	} {
		if *field == "" {
			*field = Unknown
		}
	}
	out.Scenarios = make([]Scenario, len(s.Scenarios))
	for i, sc := range s.Scenarios {
		sc.Result, sc.Reason = sc.Judge(dir)
		if sc.NeverEvents == nil {
			sc.NeverEvents = []string{}
		}
		if sc.Evidence == nil {
			sc.Evidence = []string{}
		}
		out.Scenarios[i] = sc
	}
	if out.Problems == nil {
		out.Problems = []string{}
	}

	report, err := xml.MarshalIndent(out.junit(), "", "  ")
	if err == nil {
		err = r.WriteFile(dir, junitFile, append([]byte(xml.Header), append(report, '\n')...))
	}
	reportErr := removeStale(dir, junitFile, err)
	data, err := json.MarshalIndent(out.versioned(), "", "  ")
	if err == nil {
		err = r.WriteFile(dir, summaryFile, append(data, '\n'))
	}
	return errors.Join(reportErr, removeStale(dir, summaryFile, err))
}

// removeStale returns err, the error that kept the file name of dir from
// being written, after removing that file of an earlier write: its content is
// older than that of the other file of the same write, and a reader would
// take it for this write's. An error to remove it is returned too.
func removeStale(dir, name string, err error) error {
	if err == nil {
		return nil
	}
	if rmErr := os.Remove(filepath.Join(dir, name)); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
		err = errors.Join(err, fmt.Errorf("could not remove the %s of an earlier write: %w", name, rmErr))
	}
	return err
}

// versioned adds to each scenario its key and display name, resolved under the
// lane and level this run records. It decides nothing: a result with no key
// keeps its verdict here, and ReadRun reports it.
func (s Summary) versioned() summaryV2 {
	out := summaryV2{Summary: s, Scenarios: make([]scenarioV2, len(s.Scenarios))}
	for i, sc := range s.Scenarios {
		out.Scenarios[i].Scenario = sc
		if entry, err := registry.resolveResult(s.Lane, s.Environment.Level, sc); err == nil {
			out.Scenarios[i].Key, out.Scenarios[i].DisplayName = entry.Key, entry.Name
		}
	}
	return out
}

type junitSuite struct {
	XMLName  xml.Name    `xml:"testsuite"`
	Name     string      `xml:"name,attr"`
	Tests    int         `xml:"tests,attr"`
	Failures int         `xml:"failures,attr"`
	Errors   int         `xml:"errors,attr"`
	Skipped  int         `xml:"skipped,attr"`
	Cases    []junitCase `xml:"testcase"`
}

type junitCase struct {
	Name      string `xml:"name,attr"`
	Classname string `xml:"classname,attr"`
	// Properties holds the canonical key of a case the registry knows. The
	// name stays the legacy one, which a case is matched on.
	Properties []junitProperty `xml:"properties>property,omitempty"`
	Failure    *junitMessage   `xml:"failure,omitempty"`
	Error      *junitMessage   `xml:"error,omitempty"`
	Skipped    *junitMessage   `xml:"skipped,omitempty"`
	// SystemOut explains a scenario without changing the historical JUnit
	// testcase name used for result grouping and comparisons.
	SystemOut string `xml:"system-out,omitempty"`
}

type junitMessage struct {
	Message string `xml:"message,attr"`
}

type junitProperty struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

// junitKeyProperty names the property that holds a case's canonical key.
const junitKeyProperty = "key"

// junitRunCase names the JUnit case of the run as a whole.
const junitRunCase = "run"

// junit maps judged results to JUnit. Blocked is an error, not a skip, so
// that CI tooling does not show an unproven scenario as green. The run
// itself is a case of its own when it did not pass: an error for a
// checkpoint, a failure for a concluded run with problems.
func (s Summary) junit() junitSuite {
	suite := junitSuite{Name: s.RunID, Tests: len(s.Scenarios)}
	for _, sc := range s.Scenarios {
		c := junitCase{Name: sc.Name(), Classname: "scenario"}
		if sc.description() != "" {
			c.SystemOut = sc.DisplayName()
		}
		if entry, err := registry.resolveResult(s.Lane, s.Environment.Level, sc); err == nil {
			c.Properties = []junitProperty{{Name: junitKeyProperty, Value: entry.Key}}
		}
		switch sc.Result {
		case Pass:
		case Fail:
			c.Failure = &junitMessage{Message: sc.Reason}
			suite.Failures++
		case Blocked:
			c.Error = &junitMessage{Message: string(sc.Result) + ": " + sc.Reason}
			suite.Errors++
		default:
			c.Skipped = &junitMessage{Message: string(sc.Result) + ": " + sc.Reason}
			suite.Skipped++
		}
		suite.Cases = append(suite.Cases, c)
	}
	switch {
	case s.provisional:
		suite.Tests++
		suite.Errors++
		suite.Cases = append(suite.Cases, junitCase{Name: junitRunCase, Classname: junitRunCase,
			Error: &junitMessage{Message: strings.Join(s.Problems, "; ")}})
	case !s.Passed && len(s.Problems) > 0:
		// A concluded run that did not pass its lane fails as a whole, also
		// when no scenario failed: a required scenario that was not run,
		// is missing, or another problem of the run (#460).
		suite.Tests++
		suite.Failures++
		suite.Cases = append(suite.Cases, junitCase{Name: junitRunCase, Classname: junitRunCase,
			Failure: &junitMessage{Message: strings.Join(s.Problems, "; ")}})
	}
	return suite
}

// redacted replaces every credential this package removes.
const redacted = "[REDACTED]"

// minSecretLength keeps a short registered value from blanking ordinary text.
const minSecretLength = 4

// minEncodedSecretLength is the shortest registered value whose base64 is
// also removed.
const minEncodedSecretLength = 8

var (
	bearerPattern = regexp.MustCompile(`(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+`)
	// A word after "Basic" is a credential when it decodes as base64 to
	// user:password; prose such as "basic authentication" is left alone.
	basicPattern = regexp.MustCompile(`(?i)(\bbasic\s+)([A-Za-z0-9+/]{4,}={0,2})`)
	// curl -u user:password and --user[=]user:password.
	curlUserPattern = regexp.MustCompile(`(\bcurl\b[^\n]*?\s(?:-u|--user)(?:=|\s+)[^\s:]+:)\S+`)
	// A private key in PEM form, also with its line breaks escaped in JSON,
	// and to the end of the text when the end marker was cut off.
	pemPattern = regexp.MustCompile(
		`-----BEGIN [A-Z ]*PRIVATE KEY-----(?:[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----|[\s\S]*\z)`)
	// What remains of a private key whose start was cut off, as the tail of a
	// log may be: from the start of the text to an end marker with no begin
	// marker left before it.
	pemEndPattern = regexp.MustCompile(`\A[\s\S]*-----END [A-Z ]*PRIVATE KEY-----`)
	// A signed JSON Web Token, the form of a Kubernetes service account token.
	jwtPattern       = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{5,}\.eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]+`)
	accessKeyPattern = regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`)
	urlUserPattern   = regexp.MustCompile(`(://[^/\s:@]+:)[^@\s/]+@`)
	// A CUBRID JDBC URL: jdbc:cubrid:host:port:database:user:password:.
	jdbcPattern = regexp.MustCompile(`(?i)(jdbc:cubrid:[^:\s]*:[^:\s]*:[^:\s]*:[^:\s]*:)[^:\s]+`)
)

// fieldPatterns find a credential written as name=value or name: value. A
// value in escaped JSON (\"...\") ends at its closing \" or at the end of
// the line. A double- or single-quoted value ends at its closing quote on the
// same line, honoring escapes and SQL's doubled quote; without one it ends
// like an unquoted value.
// An unquoted value ends at a space, a quote, a comma, a brace, or a URL
// query's & or ;, and never starts with { or [, which open a JSON or YAML
// object or array. An empty value is left as it is.
var fieldPatterns = func() []*regexp.Regexp {
	return []*regexp.Regexp{
		// Inside escaped JSON: \\ and \" stand for an escaped backslash and
		// quote of the inner JSON, \ and a letter for its other escapes.
		regexp.MustCompile(credentialFieldKey + `\\")()(?:\\\\\\\\|\\\\\\"|\\\\[^\\"\n]|\\[^\\"\n]|[^\\"\n])+`),
		regexp.MustCompile(credentialFieldKey + `")(?:\\.|[^"\\\n])+(")`),
		// SQL writes a quote inside a string as ''.
		regexp.MustCompile(credentialFieldKey + `')(?:''|[^'\n])+(')`),
		regexp.MustCompile(credentialFieldKey + `["'])()[^\s"']+`),
		// An unquoted value never starts with { or [: under such a key in
		// JSON or YAML they open an object or an array, and replacing them
		// would break the document (#115).
		regexp.MustCompile(credentialFieldKey + `)()[^\s"'\\,;&}{\[][^\s"'\\,;&}]*`),
		// The password of CREATE USER and ALTER USER in a statement a log quotes.
		regexp.MustCompile(`(?i)(\bpassword\s+')(?:''|[^'\n])+(')`),
		regexp.MustCompile(`(?i)(\bpassword\s+")(?:""|[^"\n])+(")`),
	}
}()

// credentialFieldKey is the name of a credential and its separator, as
// fieldPatterns and multilinePatterns find it.
const credentialFieldKey = `(?i)((?:password|passwd|token|secret[_-]?access[_-]?key|secret[_-]?key|secret|` +
	`access[_-]?key(?:[_-]?id)?|api[_-]?key|private[_-]?key|client[_-]?key[_-]?data|` +
	`client[_-]?certificate[_-]?data)(?:\\?["'])?\s*[=:]\s*`

// multilinePatterns are the quoted forms of fieldPatterns, and the quoted
// password of CREATE USER and ALTER USER, over line breaks up to the closing
// quote, and curl -u user:password in a command that a backslash continues
// on the next line, as a shell script writes it; a quoted curl password, or a
// quoted user and password, runs to its closing quote, past a double quote
// that a backslash escapes. A string of a JSON or XML document is redacted on
// its own, and its line breaks are no longer the escape \n of the serialized
// file; so a complete quoted credential that runs over a line break inside
// one string is removed whole (redactValue). The raw text of a log is not
// redacted with these.
var multilinePatterns = []*regexp.Regexp{
	regexp.MustCompile(credentialFieldKey + `")(?:\\.|[^"\\])+(")`),
	regexp.MustCompile(credentialFieldKey + `')(?:''|[^'])+(')`),
	regexp.MustCompile(`(?i)(\bpassword\s+')(?:''|[^'])+(')`),
	regexp.MustCompile(`(?i)(\bpassword\s+")(?:""|[^"])+(")`),
	regexp.MustCompile(curlUserStart + `(?:'[^\s:']+:|[^\s:']+:'))[^']+(')`),
	// A shell escapes a double quote inside double quotes with a backslash.
	regexp.MustCompile(curlUserStart + `(?:"[^\s:"]+:|[^\s:"]+:"))(?:\\[\s\S]|[^"\\])+(")`),
	regexp.MustCompile(curlUserStart + `[^\s:]+:)()\S+`),
}

// curlUserStart is a curl command up to its -u or --user option, over the
// backslashes and line breaks that continue it, and opens the group of the
// prefix that multilinePatterns keep.
const curlUserStart = `(\bcurl\b(?:\\\r?\n|[^\n])*?\s(?:-u|--user)(?:=|\s+)`

// Redactor removes credentials from text: the values it was given, and text
// that has the form of a credential. It is safe for concurrent use.
//
// A JSON, JSON Lines or XML file is redacted a value at a time, and what a
// value ends with is followed into the values after it (redactSiblings).
// Known limits of that structured redaction, accepted for test evidence:
//   - a value that ends with the start of a credential, such as
//     "curl -u admin:", continues only into the next value of its own record,
//     or into the first value of the same name in the next record (the first
//     member of the next object of that name);
//   - a private key whose end marker was cut off, and whose lines carry a log
//     prefix such as a timestamp, is followed only up to its first prefixed
//     line;
//   - a quoted password whose closing quote is missing is taken up to the end
//     of its first line;
//   - a number, true, false or null is never a part of a private key;
//   - a part of a key shorter than minKeyChunk (16 characters) may be left
//     when the key's end marker was cut off;
//   - XML text that many comments or processing instructions split is merged
//     at a cost that grows with the square of the number of its parts.
//
// A number that holds a registered value and more, as 12345 holds 1234,
// cannot be redacted and stay a number: WriteFile then stores nothing and
// returns an error, and a snapshot leaves that object out.
type Redactor struct {
	mu      sync.Mutex
	secrets []string
}

// NewRedactor returns a Redactor that also removes the given secret values.
// Values shorter than four characters are ignored.
func NewRedactor(secrets ...string) *Redactor {
	r := &Redactor{}
	r.Add(secrets...)
	return r
}

// Add registers further secret values, such as one generated during the run.
// Values shorter than four characters are ignored. Each value is also
// removed in the encodings it is commonly shown in: base64, as a Secret's
// data holds it, for values of at least eight bytes, URL encoding and JSON
// escaping. Base64 is matched reliably only as the encoding of the value
// alone, not inside the encoding of a longer text.
func (r *Redactor) Add(secrets ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range secrets {
		for _, v := range SecretForms(s) {
			if !slices.Contains(r.secrets, v) {
				r.secrets = append(r.secrets, v)
			}
		}
	}
	// Longest first, so that a value containing another is removed whole.
	slices.SortFunc(r.secrets, func(a, b string) int { return len(b) - len(a) })
}

// SecretForms returns a secret value and the encodings Redactor removes it
// in, or nothing for a value shorter than four characters.
func SecretForms(s string) []string {
	if len(s) < minSecretLength {
		return nil
	}
	quoted, _ := json.Marshal(s)
	forms := []string{s, url.QueryEscape(s), url.PathEscape(s), string(quoted[1 : len(quoted)-1])}
	// The base64 of a short value is short enough to occur by chance.
	if len(s) >= minEncodedSecretLength {
		forms = append(forms,
			base64.StdEncoding.EncodeToString([]byte(s)), base64.RawStdEncoding.EncodeToString([]byte(s)),
			base64.URLEncoding.EncodeToString([]byte(s)), base64.RawURLEncoding.EncodeToString([]byte(s)))
	}
	return forms
}

// Leaks returns the files under dir, relative to it and sorted, that hold a
// credential registered with Add, raw or in one of the encodings Redact
// removes (#587). It names files only, never the credential. The evidence
// should have passed through Redact; this checks that it did.
func (r *Redactor) Leaks(dir string) ([]string, error) {
	r.mu.Lock()
	secrets := slices.Clone(r.secrets)
	r.mu.Unlock()
	leaks := []string{}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case d.IsDir():
			return nil
		case !d.Type().IsRegular():
			// A link or device could hide a file outside the evidence; the
			// writers here make none.
			return fmt.Errorf("%s is not a regular file", path)
		}
		data, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			// A temporary file renamed or removed by a late writer.
			return nil
		}
		if err != nil {
			return err
		}
		text := string(data)
		if slices.ContainsFunc(secrets, func(s string) bool { return strings.Contains(text, s) }) {
			rel, err := filepath.Rel(dir, path)
			if err != nil {
				return err
			}
			leaks = append(leaks, filepath.ToSlash(rel))
		}
		return nil
	})
	slices.Sort(leaks)
	return leaks, err
}

// Redact returns data with credentials replaced by "[REDACTED]".
func (r *Redactor) Redact(data []byte) []byte {
	text := r.removeSecrets(string(data))
	text = pemPattern.ReplaceAllString(text, redacted)
	text = pemEndPattern.ReplaceAllString(text, redacted)
	text = jwtPattern.ReplaceAllString(text, redacted)
	text = bearerPattern.ReplaceAllString(text, "${1}"+redacted)
	text = basicPattern.ReplaceAllStringFunc(text, func(m string) string {
		parts := basicPattern.FindStringSubmatch(m)
		decoded, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(parts[2], "="))
		if err != nil || !strings.Contains(string(decoded), ":") {
			return m
		}
		return parts[1] + redacted
	})
	text = curlUserPattern.ReplaceAllString(text, "${1}"+redacted)
	text = jdbcPattern.ReplaceAllString(text, "${1}"+redacted)
	for _, p := range fieldPatterns {
		text = p.ReplaceAllString(text, "${1}"+redacted+"${2}")
	}
	text = accessKeyPattern.ReplaceAllString(text, redacted)
	text = urlUserPattern.ReplaceAllString(text, "${1}"+redacted+"@")
	return []byte(text)
}

// removeSecrets replaces the values registered with Add.
func (r *Redactor) removeSecrets(text string) string {
	if r == nil {
		return text
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range r.secrets {
		text = strings.ReplaceAll(text, s, redacted)
	}
	return text
}

// credentialMember is the name of a JSON member whose value is a credential,
// the names fieldPatterns know.
var credentialMember = regexp.MustCompile(`(?i)(?:password|passwd|token|secret[_-]?access[_-]?key|secret[_-]?key|` +
	`secret|access[_-]?key(?:[_-]?id)?|api[_-]?key|private[_-]?key|client[_-]?key[_-]?data|` +
	`client[_-]?certificate[_-]?data)\z`)

var (
	pemBeginMarker = regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----`)
	pemEndMarker   = regexp.MustCompile(`-----END [A-Z ]*PRIVATE KEY-----`)
	// keyMaterial is a text that may be a line, or a part, of a private key's
	// base64 body: nothing but base64, line breaks, and spaces or tabs beside
	// a line break, as an indented key holds them. A space between two words
	// of one line is not key material.
	keyMaterial = regexp.MustCompile(`\A[A-Za-z0-9+/=]+(?:(?:[ \t]*[\r\n])+[ \t]*[A-Za-z0-9+/=]+)*\z`)
	// keyHeader is a header line of an encrypted private key in PEM form,
	// which comes between its begin marker and its body.
	keyHeader = regexp.MustCompile(`\A(?:Proc-Type|DEK-Info):[^\r\n]*\z`)
	// urlPasswordStart is the start of a text that continues a URL whose user
	// and colon end the text before it: the password up to its @.
	urlPasswordStart = regexp.MustCompile(`\A[^@\s/]+@`)
)

// minKeyChunk is the shortest text taken for a part of a key that continues
// a key cut inside another string. A key laid out one line per string is
// taken at any length, as its markers stand alone.
const minKeyChunk = 16

// redactionProbe stands for a credential that follows a text.
const redactionProbe = "Zq7redactionprobe7qZ"

// structuredText is one string of a JSON or XML document: a JSON string that
// is not a member name, an XML attribute value or text. path holds the ids of
// the containers it is in, outermost first; scope is the container whose
// other strings are its siblings: for JSON the innermost array, or the
// innermost container outside any array; for XML the element that holds its
// element. -1 is the whole document.
//
// record is the container that the string is a field of: for JSON the
// innermost object or array, for an XML attribute its element, and for XML
// text the element that holds its element. field names the string among the
// records of one scope: the JSON member name, or the XML element name and the
// attribute name. A credential prefix that ends a string reaches only the
// next string of its own record, or the same field of the next record, as
// the next line of a list of objects (#254). inObject is set on the value of
// a member of a JSON object: the other members of that object are fields of
// their own, such as the timestamp of an Event after its message, so a
// prefix that ends it reaches only the same field of the next record.
//
// A JSON number or literal is a structuredText too (scalar), so that a
// prefix that ends the string before it takes it and not the string after
// it. It is never a part of a private key: it keeps its type.
//
// kind tells the values of an XML document apart: a prefix at the end of a
// text reaches the next text, past the attributes of the element of that
// text, and the text of a comment or a processing instruction reaches only
// the next of those (reaches). All of them may be parts of a private key.
//
// A private key whose marker a record of a JSON Lines text cuts off is
// followed over the records in its own field (keyRecords.follow).
type structuredText struct {
	text     string
	path     []int
	scope    int
	record   int
	field    string
	inObject bool
	scalar   bool
	kind     valueKind
	// line is the line, from 1, of a JSON Lines text that holds the string,
	// and 0 in any other document (keyRecords.follow). fieldPath names the
	// string in its record of a JSON Lines text by the member names that hold
	// it, outermost first, and is empty in any other document.
	line      int
	fieldPath string
}

// valueKind is what a structuredText of an XML document is: text, an
// attribute value, or the text of a comment or a processing instruction. A
// JSON string is text.
type valueKind uint8

const (
	textValue valueKind = iota
	attributeValue
	markupValue
)

// reaches reports whether a credential prefix at the end of s may continue in
// next, by their kinds.
func (s structuredText) reaches(next structuredText) bool {
	switch s.kind {
	case textValue:
		return next.kind == textValue
	case attributeValue:
		return next.kind != markupValue
	}
	return next.kind == markupValue
}

func (s structuredText) in(scope int) bool { return scope < 0 || slices.Contains(s.path, scope) }

// follows reports whether next, the string after s, continues what s ends
// with: it is in the record of s, or it is the same field of a record of the
// same scope.
func (s structuredText) follows(next structuredText) bool {
	if s.record < 0 {
		// A value outside any object or array, such as a line of a JSONL
		// file, is a record of its own: nothing that comes after it is in it.
		return false
	}
	if s.field != "" && next.field == s.field && next.scope == s.scope {
		return true
	}
	return !s.inObject && (next.record == s.record || next.in(s.record))
}

func (s structuredText) blank() bool { return strings.TrimSpace(s.text) == "" }

// header reports whether s holds header lines of an encrypted private key,
// which come between its begin marker and its body: at least one header
// line, and besides them only blank lines and lines of base64, as the start
// of the body after them.
func (s structuredText) header() bool {
	found := false
	for line := range strings.Lines(s.text) {
		switch line = strings.TrimSpace(line); {
		case keyHeader.MatchString(line):
			found = true
		case line != "" && !keyMaterial.MatchString(line):
			return false
		}
	}
	return found
}

// prefixEnds reports whether text ends with the start of a credential: whole
// when a credential pattern that reaches the end of text would take the
// string after it as its value, userURL when text ends with the user and colon
// of a URL, whose password runs in the string after it up to its @. The probes
// are redacted as the string is (redactValue), so that a prefix that only a
// pattern over line breaks finds, as curl -u user: in a command continued by
// a backslash, is found.
func (r *Redactor) prefixEnds(text string) (whole, userURL bool) {
	clean := r.redactValue(text)
	if r.redactValue(text+redactionProbe) == clean+redacted {
		return true, false
	}
	return false, strings.HasSuffix(text, ":") &&
		r.redactValue(text+redactionProbe+"@") == clean+redacted+"@"
}

// redactValue is Redact for a string of a JSON or XML document, which also
// removes a complete credential over its line breaks (multilinePatterns).
// Those patterns take the value first, after the registered values only: a
// line-bounded pattern of Redact would end the value of its first line at a
// quote that the value escapes, and leave a quote that ends the match of a
// multiline pattern there.
func (r *Redactor) redactValue(text string) string {
	if !strings.ContainsAny(text, "\r\n") {
		return string(r.Redact([]byte(text)))
	}
	text = redactLines(r.removeSecrets(text))
	return redactLines(string(r.Redact([]byte(text))))
}

// redactLines removes a credential that runs over line breaks
// (multilinePatterns).
func redactLines(text string) string {
	for _, p := range multilinePatterns {
		text = p.ReplaceAllString(text, "${1}"+redacted+"${2}")
	}
	return text
}

func (s structuredText) keyPart(lenient bool) bool {
	text := strings.TrimSpace(s.text)
	return !s.scalar && keyMaterial.MatchString(text) && (lenient || len(text) >= minKeyChunk)
}

// recordEnds maps each container to the index of its last string.
func recordEnds(texts []structuredText) map[int]int {
	ends := map[int]int{}
	for i, t := range texts {
		for _, id := range t.path {
			ends[id] = i
		}
	}
	return ends
}

// nextValue returns the index of the string that may continue texts[i], or
// len(texts): the next string of a kind it reaches, or for the value of a
// member of an object, the first string after that object, as the rest of
// the object holds other fields (ends, from recordEnds). Finding it so takes
// no scan of the members of the object for each of them.
func nextValue(texts []structuredText, i int, ends map[int]int) int {
	s := texts[i]
	if s.inObject {
		return ends[s.record] + 1
	}
	next := i + 1
	for next < len(texts) && !s.reaches(texts[next]) {
		next++
	}
	return next
}

// redactSiblings redacts each string as Redact does, and also what the
// redaction of the serialized text reached past the end of a string (#254):
//   - every string between the markers of a private key laid out over sibling
//     strings, whatever it holds, as a log prefix or a timestamp;
//   - the siblings of a marker whose other marker was cut off, while they are
//     base64, the header of an encrypted key or blank, and in a JSON Lines
//     text the strings of the same field of the records around it that
//     continue the key (keyRecords.follow);
//   - the string that follows one that ends with the start of a credential,
//     such as "curl -u user:", "Bearer " or a JDBC URL up to its password,
//     in the same record or as the same field of the next record (nextValue,
//     follows). Of a URL whose user and colon end a string, only the
//     password is taken from the next string: its host after the @ stays.
//
// A part of a key that continues a key cut inside a string is taken only when
// it is at least minKeyChunk long, so that a short value beside a diagnostic,
// such as a verdict, stays. A blank string, a number and a literal are never
// parts of a key.
func (r *Redactor) redactSiblings(texts []structuredText) []string {
	whole := markKeys(texts)
	password := make([]bool, len(texts)) // a URL password before its host
	var ends map[int]int
	for i, s := range texts {
		if opensKey(s.text) {
			continue
		}
		all, userURL := r.prefixEnds(s.text)
		if !all && !userURL {
			continue
		}
		if s.inObject && ends == nil {
			ends = recordEnds(texts)
		}
		switch next := nextValue(texts, i, ends); {
		case next == len(texts) || !s.follows(texts[next]):
		case all:
			whole[next] = true
		case urlPasswordStart.MatchString(texts[next].text):
			password[next] = true
		}
	}
	out := make([]string, len(texts))
	for i, s := range texts {
		switch {
		case whole[i] && s.text != "":
			out[i] = redacted
		case password[i]:
			out[i] = redacted + r.redactValue(s.text[strings.IndexByte(s.text, '@'):])
		default:
			out[i] = r.redactValue(s.text)
		}
	}
	return out
}

// opensKey reports whether t begins a private key that it does not end.
func opensKey(t string) bool {
	begins, ends := pemBeginMarker.FindAllStringIndex(t, -1), pemEndMarker.FindAllStringIndex(t, -1)
	return len(begins) > 0 && (len(ends) == 0 || ends[len(ends)-1][0] < begins[len(begins)-1][0])
}

// markKeys reports which strings are parts of a private key laid out over
// sibling strings (redactSiblings).
func markKeys(texts []structuredText) []bool {
	whole := make([]bool, len(texts))
	var (
		ends    map[int]int // the last string of each container
		nextEnd []int       // the next string with an end marker
		records keyRecords  // the strings of each field of each JSON Lines record
	)
	for i := 0; i < len(texts); i++ {
		s, t := texts[i], texts[i].text
		if end := pemEndMarker.FindStringIndex(t); !whole[i] && end != nil &&
			!pemBeginMarker.MatchString(t[:end[0]]) {
			// The end of a key whose begin is not in this string.
			lenient := strings.TrimSpace(t[:end[0]]) == ""
			markKeyRun(texts, whole, i, -1, lenient)
			records = records.follow(texts, whole, i, -1, lenient)
		}
		if !opensKey(t) {
			continue
		}
		// Every string up to the end marker of the key, in the same scope, is
		// a part of it. The strings of a scope come one after another, so its
		// end marker is the next one up to the last string of the scope.
		if nextEnd == nil {
			ends, nextEnd = recordEnds(texts), endMarkers(texts)
		}
		last := len(texts) - 1
		if s.scope >= 0 {
			last = ends[s.scope]
		}
		end := nextEnd[i+1]
		if end > last {
			// The end marker was cut off.
			begins := pemBeginMarker.FindAllStringIndex(t, -1)
			markKeyRun(texts, whole, i, 1, strings.TrimSpace(t[begins[len(begins)-1][1]:]) == "")
			records = records.follow(texts, whole, i, 1, false)
			continue
		}
		for j := i + 1; j <= end; j++ {
			whole[j] = !texts[j].blank() && !texts[j].scalar
		}
		// The string with the end marker may begin another key.
		i = end - 1
	}
	return whole
}

// keyRecords maps the line of a JSON Lines text and the path of a field in
// its record (structuredText.fieldPath) to the index of the first string of
// that field on that line.
type keyRecords map[keyRecord]int

type keyRecord struct {
	line  int
	field string
}

// follow marks the strings that continue the key whose marker texts[i] holds
// in the next records of a JSON Lines text (step 1) or the records before it
// (step -1), as a log that writes a key one line to a record holds them. It
// looks only at the string of the same field in each record, by its whole
// path in the record and not only its member name, so that a member of the
// same name in a nested object stays. It marks that string while it is the
// header of an encrypted key or base64 at least minKeyChunk long; a shorter
// line of base64 is taken only as the last line of the key, beside its end
// marker (lenient going back from it). A blank string is passed over; the
// other fields of the records stay. records, built on the first call and
// returned, finds the string of a field on a line at once, so a call takes
// time in proportion to the records it marks.
func (records keyRecords) follow(texts []structuredText, whole []bool, i, step int, lenient bool) keyRecords {
	s := texts[i]
	if s.line == 0 {
		return records
	}
	if records == nil {
		records = keyRecords{}
		for k, t := range slices.Backward(texts) {
			records[keyRecord{t.line, t.fieldPath}] = k
		}
	}
	next := func(line int) (int, bool) {
		j, ok := records[keyRecord{line, s.fieldPath}]
		return j, ok && !whole[j]
	}
	for line := s.line + step; ; line += step {
		j, ok := next(line)
		if !ok {
			return records
		}
		t := texts[j]
		switch {
		case t.scalar || pemBeginMarker.MatchString(t.text) || pemEndMarker.MatchString(t.text):
			return records
		case t.blank():
			continue
		case t.keyPart(lenient) || t.header():
		case step > 0 && t.keyPart(true):
			// The last line of the key, if its end marker comes next.
			if after, ok := next(line + 1); !ok || !pemEndMarker.MatchString(texts[after].text) {
				return records
			}
		default:
			return records
		}
		whole[j] = true
		lenient = false
	}
}

// endMarkers returns for each index of texts, and for len(texts), the index
// of the first string from there on that holds the end marker of a private
// key, or len(texts).
func endMarkers(texts []structuredText) []int {
	next := make([]int, len(texts)+1)
	next[len(texts)] = len(texts)
	for i := len(texts) - 1; i >= 0; i-- {
		next[i] = next[i+1]
		if pemEndMarker.MatchString(texts[i].text) {
			next[i] = i
		}
	}
	return next
}

// markKeyRun marks the siblings of the marker texts[i], in the direction of
// step, as parts of its key while they are base64 (keyPart) or the header of
// an encrypted key. A blank string, a number and a literal, such as the count
// of an Event beside the marker, stay as they are, and the run goes on past
// them and past a string that is "[REDACTED]" already, as a comment of the
// key that joinRun redacted is.
func markKeyRun(texts []structuredText, whole []bool, i, step int, lenient bool) {
	scope := texts[i].scope
	for j := i + step; j >= 0 && j < len(texts) && !whole[j] && texts[j].in(scope); j += step {
		if texts[j].blank() || texts[j].scalar || texts[j].text == redacted {
			continue
		}
		if !texts[j].keyPart(lenient) && !texts[j].header() {
			return
		}
		whole[j] = true
	}
}

// jsonString is a string of a JSON text: where it is, and how it is redacted.
type jsonString struct {
	start, end int
	name       bool
	// member is set on the value of a member named like a credential, which
	// is replaced whole, also when it is a number.
	member bool
	// literal is set on a number, true, false or null that is not such a
	// member's value. It is replaced whole, by the string "[REDACTED]", when
	// it is a registered credential, as a PIN written as a number may be, or
	// when it continues the credential whose start the string before it ends
	// with. A number that holds a registered credential and more cannot be
	// redacted: the document is then refused (redactJSONStrings).
	literal bool
	text    string
}

// redactJSON redacts a JSON text that holds one value a string at a time:
// each string is decoded, redacted (redactSiblings), and encoded again. So a
// pattern that runs to a space, to a colon, or to the end or from the start
// of the text stops at the end of its string, and cannot take the quote that
// closes it (#254). The value of a member named like a credential is replaced
// whole, as a string, also when it is a number; an object or an array under
// such a name is redacted inside. Everything outside the strings is kept byte
// for byte. ok is false when data is not one JSON value, such as two values
// run together or separated by a space; the caller then redacts it as raw
// text.
func (r *Redactor) redactJSON(data []byte) (clean []byte, ok bool) {
	if !json.Valid(data) {
		return nil, false
	}
	return r.redactJSONStrings(data, false, r.redactSiblings)
}

// redactJSONLines is redactJSON for a JSON Lines text: each line holds one
// value, or nothing but space. ok is false when a line holds anything else.
func (r *Redactor) redactJSONLines(data []byte) (clean []byte, ok bool) {
	if !validJSONLines(data) {
		return nil, false
	}
	return r.redactJSONStrings(data, true, r.redactSiblings)
}

// validJSONLines reports whether each line of data holds one JSON value or
// nothing but space.
func validJSONLines(data []byte) bool {
	for line := range bytes.Lines(data) {
		if len(bytes.TrimSpace(line)) > 0 && !json.Valid(line) {
			return false
		}
	}
	return true
}

// redactEach redacts each string on its own, as Redact does.
func (r *Redactor) redactEach(texts []structuredText) []string {
	out := make([]string, len(texts))
	for i, s := range texts {
		out[i] = r.redactValue(s.text)
	}
	return out
}

// redactJSONStrings is redactJSON, with redact for the strings, numbers and
// literals that are not member names. The caller checked that data is one
// JSON value, or JSON Lines (lines). ok is false, too, when a number holds a
// registered value besides other characters, as 12345 holds 1234: the
// redaction of the raw text that the caller falls back to then leaves the
// document invalid, and nothing is stored (redactFile, writeObjects).
func (r *Redactor) redactJSONStrings(data []byte, lines bool,
	redact func([]structuredText) []string) (clean []byte, ok bool) {
	found, texts, ok := scanJSON(data, lines)
	if !ok {
		return nil, false
	}
	values := redact(texts)
	out := make([]byte, 0, len(data))
	last, v := 0, 0
	for _, s := range found {
		out = append(out, data[last:s.start]...)
		last = s.end
		var clean string
		if s.name {
			clean = string(r.Redact([]byte(s.text)))
		} else {
			clean = values[v]
			v++
		}
		switch {
		case s.member:
			out = append(out, `"`+redacted+`"`...)
		case s.literal && clean == s.text:
			out = append(out, data[s.start:s.end]...)
		case s.literal && clean == redacted:
			out = append(out, `"`+redacted+`"`...)
		case s.literal:
			// A number that holds a registered value and more, such as a
			// count whose digits include it: no replacement keeps it a number
			// without losing its other digits.
			return nil, false
		case clean == s.text:
			out = append(out, data[s.start:s.end]...)
		default:
			quoted, err := json.Marshal(clean)
			if err != nil {
				return nil, false
			}
			out = append(out, quoted...)
		}
	}
	return append(out, data[last:]...), true
}

// scanJSON finds the strings of a JSON text, its numbers and the literals
// true, false and null. Each line of a JSON Lines text (lines) is a container
// of its own, as an array of one value: a private key whose markers are on
// two lines does not take the records between them.
func scanJSON(data []byte, lines bool) (found []jsonString, texts []structuredText, ok bool) {
	var (
		path   []int
		arrays []bool
		ids    int
		member bool     // the next value is a credential member's
		field  string   // the name of the member whose value comes next
		line   int      // the line of a JSON Lines text, from 1
		names  []string // the member name of each container of path, or ""
	)
	if lines {
		ids, path, arrays, names, line = 1, []int{1}, []bool{true}, []string{""}, 1
	}
	// fieldPath names the next value of a JSON Lines record by the members
	// that hold it, so that a member of a nested object is not taken for a
	// member of the same name of the record (keyRecords.follow).
	fieldPath := func() string {
		if !lines {
			return ""
		}
		return strings.Join(names[1:], "\x00") + "\x00" + field
	}
	record := func() int {
		if len(path) > 0 {
			return path[len(path)-1]
		}
		return -1
	}
	inObject := func() bool { return len(arrays) > 0 && !arrays[len(arrays)-1] }
	inArray := func() int {
		for k, array := range slices.Backward(arrays) {
			if array {
				return path[k]
			}
		}
		return record()
	}
	for i := 0; i < len(data); {
		switch c := data[i]; {
		case c == '"':
			s, ok := scanJSONString(data, i)
			if !ok {
				return nil, nil, false
			}
			s.member = member && !s.name && s.text != ""
			member = s.name && credentialMember.MatchString(s.text)
			if s.name {
				field = s.text
			} else {
				texts = append(texts, structuredText{text: s.text, path: slices.Clone(path), scope: inArray(),
					record: record(), field: field, fieldPath: fieldPath(), inObject: inObject(), line: line})
				field = ""
			}
			found = append(found, s)
			i = s.end
		case c == '-' || c >= '0' && c <= '9' || c == 't' || c == 'f' || c == 'n':
			s := scanJSONScalar(data, i, member)
			texts = append(texts, structuredText{text: s.text, path: slices.Clone(path), scope: inArray(),
				record: record(), field: field, fieldPath: fieldPath(), inObject: inObject(), scalar: true,
				line: line})
			found = append(found, s)
			member, field = false, ""
			i = s.end
		default:
			switch c {
			case '{', '[':
				ids++
				path, arrays, names = append(path, ids), append(arrays, c == '['), append(names, field)
			case '}', ']':
				path, arrays, names = path[:len(path)-1], arrays[:len(arrays)-1], names[:len(names)-1]
			case '\n':
				if lines && len(path) == 1 {
					ids++
					path[0] = ids
					line++
				}
			}
			if strings.IndexByte(" \t\r\n:", c) < 0 {
				member, field = false, ""
			}
			i++
		}
	}
	return found, texts, true
}

// scanJSONString reads the JSON string that starts at data[i], and whether it
// is a member name.
func scanJSONString(data []byte, i int) (s jsonString, ok bool) {
	end := i + 1
	for end < len(data) && data[end] != '"' {
		if data[end] == '\\' {
			end++
		}
		end++
	}
	if end >= len(data) {
		return s, false
	}
	end++
	var text string
	if err := json.Unmarshal(data[i:end], &text); err != nil {
		return s, false
	}
	next := end
	for next < len(data) && strings.IndexByte(" \t\r\n", data[next]) >= 0 {
		next++
	}
	return jsonString{start: i, end: end, text: text, name: next < len(data) && data[next] == ':'}, true
}

// scanJSONScalar reads the number or literal that starts at data[i]. The
// caller checked that the text is JSON, so it runs to the next structural character or
// space. A number that is the value of a member named like a credential
// (member) is replaced whole; any other number, and true, false and null,
// only when it holds a registered credential.
func scanJSONScalar(data []byte, i int, member bool) jsonString {
	s := jsonString{start: i}
	for i < len(data) && strings.IndexByte(",:[]{} \t\r\n", data[i]) < 0 {
		i++
	}
	s.end, s.text = i, string(data[s.start:i])
	if c := data[s.start]; member && c != 't' && c != 'f' && c != 'n' {
		s.member = true
	} else {
		s.literal = true
	}
	return s
}

// xmlTokens reads the tokens of an XML document as written, with a directive
// redacted a quoted value at a time. Text that a CDATA section splits is
// merged into one text, and so is text that comments or processing
// instructions split when a credential runs over a boundary between its
// parts (joinRun): the merged text takes the place of the first part, and
// the comments and the instructions stay after it. ok is false when data is
// not XML.
func (r *Redactor) xmlTokens(data []byte) (tokens []xml.Token, ok bool) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	var run textRun
	for {
		token, err := dec.RawToken()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, false
		}
		token = xml.CopyToken(token)
		switch t := token.(type) {
		case xml.CharData:
			r.addText(&tokens, &run, t)
			continue
		case xml.Comment, xml.ProcInst:
			if len(run.at) > 0 {
				run.markup = append(run.markup, [2]int{len(tokens), run.size})
			}
		case xml.Directive:
			// A DOCTYPE may declare an entity whose text is a credential.
			token = xml.Directive(r.redactDirective(t))
			run = textRun{}
		default:
			run = textRun{}
		}
		run.adjacent = false
		tokens = append(tokens, token)
	}
	return slices.DeleteFunc(tokens, func(t xml.Token) bool { return t == nil }), true
}

// textRun is the text of an element that only comments and processing
// instructions split: the index of each part among the tokens, the
// redaction of each part on its own, and whether the last token read is
// its last part. size is the length of its text so far, and markup holds
// each comment and instruction between its parts: its index among the
// tokens, and where it stands in the text of the run.
type textRun struct {
	at       []int
	clean    []string
	adjacent bool
	size     int
	markup   [][2]int
}

// addText adds the text t to run: to its last part when a CDATA section
// splits them, as it is a token of its own beside the text around it, or as
// a part of its own; and merges the parts when a credential runs over them
// (joinRun).
func (r *Redactor) addText(tokens *[]xml.Token, run *textRun, t xml.CharData) {
	run.size += len(t)
	if n := len(run.at); run.adjacent && n > 0 {
		k := run.at[n-1]
		(*tokens)[k] = append((*tokens)[k].(xml.CharData), t...)
		run.clean[n-1] = r.redactValue(string((*tokens)[k].(xml.CharData)))
	} else {
		*tokens = append(*tokens, t)
		run.at = append(run.at, len(*tokens)-1)
		run.clean = append(run.clean, r.redactValue(string(t)))
	}
	run.adjacent = true
	r.joinRun(*tokens, run)
}

// joinRun merges the parts of run into its first part when a credential runs
// over the comments or the instructions between them: the redaction of the
// parts together is not that of each. The tokens of the other parts are set
// to nil. The comments and the instructions then stand after the merged text,
// no longer between the markers of a private key that they were inside of;
// so they are redacted whole here (redactKeyMarkup).
func (r *Redactor) joinRun(tokens []xml.Token, run *textRun) {
	if len(run.at) < 2 {
		return
	}
	var joined strings.Builder
	for _, k := range run.at {
		joined.Write(tokens[k].(xml.CharData))
	}
	clean := r.redactValue(joined.String())
	if clean == strings.Join(run.clean, "") {
		return
	}
	redactKeyMarkup(tokens, run.markup, joined.String())
	for _, k := range run.at[1:] {
		tokens[k] = nil
	}
	tokens[run.at[0]] = xml.CharData(joined.String())
	run.at, run.clean = run.at[:1], []string{clean}
}

// redactKeyMarkup replaces with "[REDACTED]" each comment and instruction of
// markup (textRun) that stands inside a private key of text, the text of its
// run. Both come in the order of the text, so one pass over them does.
func redactKeyMarkup(tokens []xml.Token, markup [][2]int, text string) {
	spans := keySpans(text)
	k := 0
	for _, m := range markup {
		for k < len(spans) && spans[k][1] <= m[1] {
			k++
		}
		if k == len(spans) {
			return
		}
		if spans[k][0] >= m[1] {
			continue
		}
		switch t := tokens[m[0]].(type) {
		case xml.Comment:
			tokens[m[0]] = xml.Comment(redacted)
		case xml.ProcInst:
			t.Inst = []byte(redacted)
			tokens[m[0]] = t
		}
	}
}

// keySpans returns where text holds a private key, as Redact removes it, in
// order and apart: from each begin marker to its end marker, or to the end of
// the text when that was cut off (pemPattern), and from the start of the text
// to the last end marker outside those (pemEndPattern), which takes the keys
// before it.
func keySpans(text string) [][]int {
	spans := pemPattern.FindAllStringIndex(text, -1)
	ends := pemEndMarker.FindAllStringIndex(text, -1)
	k := len(spans) - 1
	for _, end := range slices.Backward(ends) {
		for k >= 0 && spans[k][0] > end[0] {
			k--
		}
		if k < 0 || spans[k][1] < end[1] {
			// No key before it holds this end marker.
			return append([][]int{{0, end[1]}}, spans[k+1:]...)
		}
	}
	return spans
}

// xmlTexts lists the values of XML tokens that redactSiblings redacts: each
// attribute value, each text that is not blank, and the text of each comment
// and processing instruction, with where it is (at: the token, and the
// attribute or -1). A namespace declaration, whose value is a URI that the
// names of the document depend on, is redacted on its own instead, as is the
// XML declaration. ok is false when an end tag has no start.
func (r *Redactor) xmlTexts(tokens []xml.Token) (texts []structuredText, at [][2]int, ok bool) {
	var (
		path  []int
		names []string // the names of the elements of path
		ids   int
	)
	parent := func(depth int) int {
		if depth > 0 && depth <= len(path) {
			return path[depth-1]
		}
		return -1
	}
	// The text of a comment or an instruction is a value of the element
	// that holds it.
	markup := func(k int, text string) {
		texts = append(texts, structuredText{text: text, path: slices.Clone(path),
			scope: parent(len(path)), record: parent(len(path)), kind: markupValue})
		at = append(at, [2]int{k, -1})
	}
	for k, token := range tokens {
		switch t := token.(type) {
		case xml.StartElement:
			ids++
			for i, a := range t.Attr {
				if a.Name.Space == xmlnsPrefix || a.Name.Space == "" && a.Name.Local == xmlnsPrefix {
					t.Attr[i].Value = string(r.Redact([]byte(a.Value)))
					continue
				}
				texts = append(texts, structuredText{text: a.Value, path: slices.Clone(path), scope: parent(len(path)),
					record: ids, field: t.Name.Local + "@" + a.Name.Local, kind: attributeValue})
				at = append(at, [2]int{k, i})
			}
			path = append(path, ids)
			names = append(names, t.Name.Local)
		case xml.EndElement:
			if len(path) == 0 {
				return nil, nil, false
			}
			path, names = path[:len(path)-1], names[:len(names)-1]
		case xml.CharData:
			if len(bytes.TrimSpace(t)) > 0 {
				name := ""
				if len(names) > 0 {
					name = names[len(names)-1]
				}
				texts = append(texts, structuredText{text: string(t), path: slices.Clone(path),
					scope: parent(len(path) - 1), record: parent(len(path) - 1), field: name})
				at = append(at, [2]int{k, -1})
			}
		case xml.Comment:
			markup(k, string(t))
		case xml.ProcInst:
			if t.Target == "xml" {
				t.Inst = r.Redact(t.Inst)
				tokens[k] = t
			} else {
				markup(k, string(t.Inst))
			}
		}
	}
	return texts, at, true
}

// xmlnsPrefix is the prefix, and the attribute name, of a namespace
// declaration.
const xmlnsPrefix = "xmlns"

// redactXML redacts an XML document a value at a time, for the reason
// redactJSON does (redactSiblings), and encodes it again. An attribute named
// like a credential is replaced whole; a namespace declaration is redacted on
// its own (xmlTexts), and a directive a quoted value at a time
// (redactDirective). Text that a CDATA section splits is one text, as the
// element holds it, and so is text that a comment or a processing
// instruction splits where a credential runs over it (xmlTokens). A byte
// order mark at the start is kept out of the tokens and written back before
// them, so that an XML declaration after it stays the first token, as the
// encoder requires. ok is false when data is not XML; the caller then redacts
// it as raw text.
func (r *Redactor) redactXML(data []byte) (clean []byte, ok bool) {
	data, bom := bytes.CutPrefix(data, []byte(byteOrderMark))
	tokens, ok := r.xmlTokens(data)
	if !ok {
		return nil, false
	}
	texts, at, ok := r.xmlTexts(tokens)
	if !ok {
		return nil, false
	}
	for i, clean := range r.redactSiblings(texts) {
		switch t := tokens[at[i][0]].(type) {
		case xml.StartElement:
			// An attribute named like a credential is replaced whole, as the
			// value of a JSON member of that name is.
			if a := t.Attr[at[i][1]]; a.Value != "" && credentialMember.MatchString(a.Name.Local) {
				clean = redacted
			}
			t.Attr[at[i][1]].Value = clean
		case xml.CharData:
			tokens[at[i][0]] = xml.CharData(clean)
		case xml.Comment:
			tokens[at[i][0]] = xml.Comment(clean)
		case xml.ProcInst:
			t.Inst = []byte(clean)
			tokens[at[i][0]] = t
		}
	}
	var out bytes.Buffer
	if bom {
		out.WriteString(byteOrderMark)
	}
	enc := xml.NewEncoder(&out)
	for _, token := range tokens {
		switch t := token.(type) {
		case xml.StartElement:
			t.Name = rawName(t.Name)
			for i := range t.Attr {
				t.Attr[i].Name = rawName(t.Attr[i].Name)
			}
			token = t
		case xml.EndElement:
			t.Name = rawName(t.Name)
			token = t
		}
		if err := enc.EncodeToken(token); err != nil {
			return nil, false
		}
	}
	if err := enc.Close(); err != nil {
		return nil, false
	}
	return out.Bytes(), true
}

// quotedValue is a quoted literal of a directive, such as an entity value.
var quotedValue = regexp.MustCompile(`"[^"]*"|'[^']*'`)

// redactDirective redacts the text of a directive, such as a DOCTYPE, a quoted
// value at a time and each text between them on its own, so that a pattern
// that runs to a space, as that of curl -u user:password does, cannot take
// the quote, the bracket or the > that close an entity declaration. The
// quoted values are siblings (redactSiblings): a private key whose markers
// and body are the values of separate entities is removed whole.
func (r *Redactor) redactDirective(d []byte) []byte {
	found := quotedValue.FindAllIndex(d, -1)
	texts := make([]structuredText, len(found))
	for i, m := range found {
		texts[i] = structuredText{text: string(d[m[0]+1 : m[1]-1]), scope: -1, record: -1}
	}
	values := r.redactSiblings(texts)
	out := make([]byte, 0, len(d))
	last := 0
	for i, m := range found {
		out = append(out, r.Redact(d[last:m[0]])...)
		out = append(out, d[m[0]])
		out = append(out, values[i]...)
		out = append(out, d[m[1]-1])
		last = m[1]
	}
	return append(out, r.Redact(d[last:])...)
}

// rawName is a name as the document wrote it, prefix and all. RawToken
// leaves a namespace prefix, such as p of p:report or xmlns of xmlns:p, in
// Space, which the encoder would take for a namespace URI and bind anew; as
// one local name the prefix and its declaration are written back unchanged,
// so every element and attribute keeps its namespace.
func rawName(name xml.Name) xml.Name {
	if name.Space == "" {
		return name
	}
	return xml.Name{Local: name.Space + ":" + name.Local}
}

// redactFile redacts the content of the file rel. A .json, .jsonl or .xml file
// that holds what its name says is redacted a string at a time, so that it
// stays decodable; anything else, a log above all, is redacted as raw text,
// where a part of a private key takes the rest of the text with it. A
// registered value that the structured redaction kept, in a place it does not
// redact such as an element name, is then removed by the redaction of the raw
// text of the structured result, never of data: what the structured
// redaction removed, as a value written as a character reference or an
// escape, does not come back. When that leaves a file that was valid JSON,
// JSON Lines or XML invalid, it returns an error and nothing is to be stored.
func (r *Redactor) redactFile(rel string, data []byte) ([]byte, error) {
	var clean []byte
	ok := false
	switch filepath.Ext(rel) {
	case ".json":
		clean, ok = r.redactJSON(data)
	case ".jsonl":
		clean, ok = r.redactJSONLines(data)
	case ".xml":
		// Text that is not one document, such as two root elements, is
		// redacted as raw text, as invalid JSON is.
		if validXML(data) {
			clean, ok = r.redactXML(data)
		}
	}
	switch {
	case !ok:
		clean = r.Redact(data)
	case r.holdsSecret(clean):
		clean = r.Redact(clean)
	}
	if validStructured(rel, data) && !validStructured(rel, clean) {
		return nil, fmt.Errorf("the redaction of %s would leave it undecodable", rel)
	}
	return clean, nil
}

// validStructured reports whether data is what the name rel says: one JSON
// value for .json, one JSON value or nothing on each line for .jsonl, and a
// well-formed document with one root element for .xml (validXML). It is false for any other name.
func validStructured(rel string, data []byte) bool {
	switch filepath.Ext(rel) {
	case ".json":
		return json.Valid(data)
	case ".jsonl":
		return validJSONLines(data)
	case ".xml":
		return validXML(data)
	}
	return false
}

// validXML reports whether data is a well-formed XML document: one root
// element, and outside it nothing but space, comments, processing
// instructions and directives, after one UTF-8 byte order mark at the start.
func validXML(data []byte) bool {
	dec := xml.NewDecoder(bytes.NewReader(bytes.TrimPrefix(data, []byte(byteOrderMark))))
	depth, roots := 0, 0
	for {
		token, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return roots == 1 && depth == 0
		}
		if err != nil {
			return false
		}
		switch t := token.(type) {
		case xml.StartElement:
			if depth == 0 {
				roots++
			}
			depth++
		case xml.EndElement:
			depth--
		case xml.CharData:
			if depth == 0 && len(bytes.TrimSpace(t)) > 0 {
				return false
			}
		}
	}
}

// byteOrderMark is the UTF-8 byte order mark that may start an XML document.
const byteOrderMark = "\uFEFF"

// holdsSecret reports whether data holds a value registered with Add, raw or
// in one of its encodings, as a structured redaction may keep one in a place
// it does not redact.
func (r *Redactor) holdsSecret(data []byte) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(r.secrets, func(s string) bool { return bytes.Contains(data, []byte(s)) })
}

// WriteFile stores redacted data at the path rel below dir, creating the
// directories on the way. A path that leaves dir is refused. The file is
// replaced by a rename, so a process killed during the write leaves the
// previous content or the new one, never a part of it. A JSON or XML file is
// redacted a string at a time (redactFile); when its redaction would store a
// valid file invalid, nothing is stored and an error says why.
func (r *Redactor) WriteFile(dir, rel string, data []byte) error {
	clean, err := r.redactFile(rel, data)
	if err != nil {
		return err
	}
	return writeFile(dir, rel, clean)
}

// writeObjects is WriteFile for a JSON document whose objects were each
// redacted already (redactJSON): each string is redacted again on its own,
// but no string is redacted for what the string before it, in another
// object, ends with. A second redaction across the objects would take a
// value of an object that its own redaction kept, and change the bytes
// that were counted (#254). Data that is not JSON is redacted as raw text.
// It returns the size of the file it wrote. The bytes it writes must be JSON:
// when only the raw redaction removes a value, and that breaks the document,
// as a value that is the body of an escape such as u003c does, nothing is
// written and an error says why, so that the caller counts nothing stored.
// Nor is anything written when the redaction makes the file longer than
// limit, the room its objects were selected for.
func (r *Redactor) writeObjects(dir, rel string, data []byte, limit int64) (int64, error) {
	var clean []byte
	ok := json.Valid(data)
	if ok {
		clean, ok = r.redactJSONStrings(data, false, r.redactEach)
	}
	switch {
	case !ok:
		clean = r.Redact(data)
	case r.holdsSecret(clean):
		clean = r.Redact(clean)
	}
	if !json.Valid(clean) {
		return 0, errors.New("the redacted snapshot is not valid JSON")
	}
	if int64(len(clean)) > limit {
		return 0, fmt.Errorf("the redacted snapshot holds %d bytes, more than its bound of %d", len(clean), limit)
	}
	if err := writeFile(dir, rel, clean); err != nil {
		return 0, err
	}
	return int64(len(clean)), nil
}

// writeFile stores data, redacted already, at rel below dir, as WriteFile
// says.
func writeFile(dir, rel string, data []byte) error {
	if !filepath.IsLocal(rel) {
		return fmt.Errorf("evidence path %q is outside the run directory", rel)
	}
	path := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(data)
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
	}
	return err
}

// RequireEmptyDir reports an error when dir holds anything, naming what it
// holds. A directory that does not exist yet is as good as an empty one, and
// nothing is created or removed: the evidence of an earlier run is the
// caller's to keep or to delete.
func RequireEmptyDir(dir string) error {
	entries, err := os.ReadDir(dir)
	switch {
	case os.IsNotExist(err):
		return nil
	case err != nil:
		return fmt.Errorf("the evidence directory %s cannot be read: %w", dir, err)
	case len(entries) == 0:
		return nil
	}
	const shown = 5
	names := make([]string, 0, shown)
	for _, entry := range entries[:min(shown, len(entries))] {
		names = append(names, entry.Name())
	}
	more := ""
	if len(entries) > shown {
		more = fmt.Sprintf(" and %d more", len(entries)-shown)
	}
	return fmt.Errorf("the evidence directory %s holds the files of an earlier run (%s%s): "+
		"remove it, or set E2E_EVIDENCE_DIR to a directory of this run's own",
		dir, strings.Join(names, ", "), more)
}
