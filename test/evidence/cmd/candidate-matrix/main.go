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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	// indexVersion is the version of the release evidence index this command
	// reads. Version 2 added candidate.workloadImageDigest.
	indexVersion = "2"
	summaryPath  = "summary.json"
	junitPath    = "junit.xml"
	missing      = "MISSING EVIDENCE"
)

const repoComponent = `[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*`

var (
	commitPattern = regexp.MustCompile("^[a-f0-9]{40}$")
	digestPattern = regexp.MustCompile("^sha256:[a-f0-9]{64}$")
	// A recorded image is the bare digest or the Pod imageID form
	// "<repository>@sha256:<hex>"; the repository is never compared, only the
	// digest after the @ is. The repository grammar is the one the harness
	// accepts for a digest pin (evidence.ValidDigestImage): an optional
	// registry with a port, then one or more path components, so a pin
	// without a path is read as well. A tag is no digest.
	imagePattern = regexp.MustCompile("^(?:(?:[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[0-9]+)?/)?" + repoComponent +
		"(?:/" + repoComponent + ")*@)?(sha256:[a-f0-9]{64})$")
	hashPattern   = regexp.MustCompile("^[a-f0-9]{64}$")
	namePattern   = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
	sourcePattern = regexp.MustCompile(
		`^https://github\.com/cubrid-lab/cubrid-kubernetes-operator/actions/runs/[0-9]+(?:/artifacts/[0-9]+)?$`)
	// releaseSourcePattern is an asset of this repository's pre-release
	// evidence-v0.1-<commit12>, which keeps sanitized VM-lab bundles after
	// Actions artifacts expire (maintainer decision of 2026-12-02 on #126,
	// item 3). The asset name is one path segment of plain characters, so no
	// query, fragment, encoding or dot segment can follow the prefix.
	releaseSourcePattern = regexp.MustCompile(`^https://github\.com/cubrid-lab/cubrid-kubernetes-operator/` +
		`releases/download/evidence-v0\.1-([a-f0-9]{12})/[A-Za-z0-9][A-Za-z0-9._-]{0,254}$`)
)

type images struct {
	Operator string `json:"operatorImageDigest"`
	CUBRID   string `json:"cubridImageDigest"`
}

// candidate is what the index asks the verifier to judge: the commit and the
// digests of the manager and Instance Manager images, and the SQL workload
// client image the VM-lab runs used (index version 2).
type candidate struct {
	Commit string `json:"commit"`
	images
	// Workload is the digest of the SQL workload client image, which every
	// VM-lab run of the installed HA command is given by digest.
	Workload string `json:"workloadImageDigest"`
}

type runEnvironment struct {
	Commit string `json:"operatorCommit"`
	images
}

type index struct {
	Version   string    `json:"indexVersion"`
	CreatedAt time.Time `json:"createdAt"`
	Candidate candidate `json:"candidate"`
	Runs      []run     `json:"runs"`
}

type run struct {
	ID          string         `json:"runId"`
	Source      string         `json:"source"`
	Version     string         `json:"schemaVersion"`
	Lane        string         `json:"lane"`
	Level       string         `json:"level"`
	StartedAt   time.Time      `json:"startedAt"`
	FinishedAt  time.Time      `json:"finishedAt"`
	Environment runEnvironment `json:"environment"`
	Scenarios   []scenario     `json:"scenarios"`
	Files       []indexedFile  `json:"files"`
}

type scenario struct {
	Key      string          `json:"key,omitempty"`
	ID       string          `json:"id"`
	Variant  string          `json:"variant,omitempty"`
	Recorded evidence.Result `json:"recorded"`
	Judged   evidence.Result `json:"judged"`
	Evidence []string        `json:"evidence"`
}

type indexedFile struct {
	Path     string `json:"path"`
	SHA256   string `json:"sha256"`
	State    string `json:"state"`
	Location string `json:"location,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

func main() {
	indexPath := flag.String("index", "", "immutable release evidence index")
	runRoot := flag.String("runs", "", "directory containing one evidence bundle per run ID")
	verifyV01 := flag.Bool("verify", false, "write the v0.1 Go/No-Go verdict and exit 1 unless it is Go")
	profileName := flag.String("profile", fullProfileName, "acceptance profile -verify judges by: "+
		fullProfileName+" (the v0.1 HA contract) or "+standaloneProfileName+
		" (docs/testing/standalone-release-profile.md)")
	flag.Parse()
	if *indexPath == "" || *runRoot == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	profile, err := profileNamed(*profileName)
	if err == nil && !*verifyV01 && profile.name != fullProfileName {
		err = errors.New("-profile " + profile.name + " needs -verify: the matrix classifies by the full profile")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *verifyV01 {
		ok, err := verifyProfile(os.Stdout, *indexPath, *runRoot, profile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		if !ok {
			os.Exit(1)
		}
		return
	}
	if err := generate(os.Stdout, *indexPath, *runRoot); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func generate(out io.Writer, indexPath, runRoot string) error {
	manifest, err := readIndex(indexPath)
	if err != nil {
		return err
	}
	var matrix strings.Builder
	fmt.Fprintf(&matrix, "# Candidate evidence matrix\n\n"+
		"- Candidate commit: `%s`\n- Operator image: `%s`\n- CUBRID image: `%s`\n"+
		"- Workload client image: `%s`\n\n",
		manifest.Candidate.Commit, manifest.Candidate.Operator, manifest.Candidate.CUBRID,
		manifest.Candidate.Workload)
	matrix.WriteString("Run identities come from the index. Raw and judged verdicts stay unchanged. " +
		"The v0.1 scope column classifies requirements; it is not a release acceptance verdict. " +
		"Measured results always need independent SQL/safety review. A missing or failed " +
		"mandatory observation cannot be approved by this matrix.\n\n")
	matrix.WriteString("| Run | Level | Lane | Commit | Operator image | CUBRID image | Run status | Source |\n")
	matrix.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- |\n")
	var rows strings.Builder
	for _, source := range manifest.Runs {
		report := inspect(manifest.Candidate, source, filepath.Join(runRoot, source.ID))
		fmt.Fprintf(&matrix, "| %s | %s | %s | `%s` | `%s` | `%s` | %s | [Evidence](%s) |\n",
			source.ID, source.Level, source.Lane, displayIdentity(source.Environment.Commit, commitPattern),
			displayIdentity(source.Environment.Operator, imagePattern),
			displayIdentity(source.Environment.CUBRID, imagePattern), report.status, source.Source)
		for _, result := range report.results {
			fmt.Fprintf(&rows, "| %s | %s | %s | %s | %s | %s | %s |\n",
				source.ID, scenarioLabel(result.scenario), result.Variant, scopeOf(result.scenario),
				verdict(result.Recorded), verdict(result.judged), result.status)
		}
	}
	matrix.WriteString("\n| Run | Scenario | Variant | v0.1 scope | Recorded | Judged now | Evidence status |\n")
	matrix.WriteString("| --- | --- | --- | --- | --- | --- | --- |\n")
	matrix.WriteString(rows.String())
	_, err = io.WriteString(out, matrix.String())
	return err
}

func readIndex(path string) (index, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return index{}, err
	}
	var manifest index
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return index{}, fmt.Errorf("read release evidence index: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return index{}, errors.New("release evidence index must contain one JSON object")
	}
	if manifest.Version == "1" {
		// An index is never edited. Version 1 has no workload client digest, so
		// reading it as version 2 would skip the check that digest drives.
		return index{}, errors.New("index version 1 carries no workload client image digest: " +
			"write a new index of version 2 for the candidate")
	}
	if manifest.Version != indexVersion || manifest.CreatedAt.IsZero() || len(manifest.Runs) == 0 {
		return index{}, errors.New("index version " + indexVersion + ", creation time and at least one run " +
			"are required")
	}
	c := manifest.Candidate
	if !commitPattern.MatchString(c.Commit) || !digestPattern.MatchString(c.Operator) ||
		!digestPattern.MatchString(c.CUBRID) || !digestPattern.MatchString(c.Workload) {
		return index{}, errors.New("the candidate must specify a full commit and the manager, " +
			"Instance Manager and workload client image digests")
	}
	seen := map[string]bool{}
	for i, source := range manifest.Runs {
		if err := source.validate(c.Commit); err != nil {
			return index{}, fmt.Errorf("run %d: %w", i+1, err)
		}
		if seen[source.ID] {
			return index{}, fmt.Errorf("run %d repeats a run ID", i+1)
		}
		seen[source.ID] = true
	}
	return manifest, nil
}

func (r run) validate(commit string) error {
	if !namePattern.MatchString(r.ID) || !namePattern.MatchString(r.Lane) || !namePattern.MatchString(r.Level) {
		return errors.New("run ID, lane and level must be simple names")
	}
	if !r.validSource(commit) {
		return errors.New("source must be a GitHub Actions run or artifact URL in this repository, or for a " +
			"VM-lab run an asset of its pre-release evidence-v0.1-<the candidate commit's first 12 characters>")
	}
	if (r.Version != "1" && r.Version != "2") || r.StartedAt.IsZero() {
		return errors.New("a supported summary schema version and start time are required")
	}
	for _, sc := range r.Scenarios {
		if !namePattern.MatchString(sc.ID) || !optionalName(sc.Key) || !optionalName(sc.Variant) ||
			verdict(sc.Recorded) == "" || verdict(sc.Judged) == "" {
			return errors.New("an indexed scenario has an invalid identity or verdict")
		}
	}
	return r.validateFiles()
}

// validSource reports whether the run's source is an Actions run or artifact
// of this repository, or, for a VM-lab run only, an asset of the evidence
// pre-release named after the candidate commit. The source only locates the
// original bundle; the indexed digests are checked as for any other source.
func (r run) validSource(commit string) bool {
	if sourcePattern.MatchString(r.Source) {
		return true
	}
	m := releaseSourcePattern.FindStringSubmatch(r.Source)
	return m != nil && r.Level == evidence.LevelVMLab && len(commit) == 40 && m[1] == commit[:12]
}

func (r run) validateFiles() error {
	seen := map[string]bool{}
	for _, file := range r.Files {
		if !filepath.IsLocal(file.Path) || filepath.Clean(file.Path) != file.Path || seen[file.Path] {
			return errors.New("indexed files need unique paths inside the bundle")
		}
		seen[file.Path] = true
		switch file.State {
		case "listed", "archived":
			if !hashPattern.MatchString(file.SHA256) || (file.State == "archived" && file.Location == "") {
				return errors.New("listed or archived files need a full digest; archived files also need a locator")
			}
		case "unavailable":
			if file.SHA256 != evidence.Unknown || file.Reason == "" {
				return errors.New("unavailable files need an unknown digest and a reason")
			}
		default:
			return errors.New("unrecognized indexed file state")
		}
	}
	return nil
}

func optionalName(value string) bool {
	return value == "" || namePattern.MatchString(value)
}

func verdict(value evidence.Result) string {
	switch value {
	case evidence.Pass, evidence.Fail, evidence.Blocked, evidence.NotRun, evidence.NotApplicable:
		return strings.ToUpper(string(value))
	default:
		return ""
	}
}

// imageDigest returns the digest of a recorded image, or "" when image is
// neither a bare digest nor a repository-qualified one.
func imageDigest(image string) string {
	if m := imagePattern.FindStringSubmatch(image); m != nil {
		return m[1]
	}
	return ""
}

// sameImages reports whether both recorded images carry the candidate's digests.
func sameImages(recorded, c images) bool {
	return imageDigest(recorded.Operator) == c.Operator && imageDigest(recorded.CUBRID) == c.CUBRID
}

func displayIdentity(value string, pattern *regexp.Regexp) string {
	if pattern.MatchString(value) {
		return value
	}
	return evidence.Unknown
}

func scenarioLabel(sc scenario) string {
	if sc.Key != "" {
		return sc.Key + " (" + sc.ID + ")"
	}
	return sc.ID
}

type resultRow struct {
	scenario
	judged evidence.Result
	status string
}

type runReport struct {
	status  string
	results []resultRow
}

func inspect(c candidate, source run, dir string) runReport {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return unavailable(source, "MISSING BUNDLE")
	}
	defer func() { _ = root.Close() }()
	files := make(map[string]indexedFile, len(source.Files))
	for _, file := range source.Files {
		files[file.Path] = file
	}
	if status := checkFile(root, files[summaryPath]); status != "" {
		return unavailable(source, "SUMMARY "+status)
	}
	actual, err := evidence.ReadRun(dir)
	if err != nil {
		return unavailable(source, "UNREADABLE SUMMARY")
	}
	if actual.SummarySHA256 != files[summaryPath].SHA256 || !matchesSummary(source, actual) {
		return unavailable(source, "INDEX MISMATCH")
	}
	rows := make([]resultRow, 0, len(actual.Results))
	checked := map[string]string{}
	incomplete := false
	for i, result := range actual.Results {
		row := resultRow{scenario: source.Scenarios[i], judged: result.Judged, status: "PRESENT"}
		for _, path := range result.Scenario.Evidence {
			selected, ok := checked[path]
			if !ok {
				selected = checkFile(root, files[path])
				checked[path] = selected
			}
			if selected != "" {
				row.status = selected
				incomplete = true
				if row.judged == evidence.Pass {
					row.judged = evidence.Fail
				}
				break
			}
		}
		if len(result.Scenario.Evidence) == 0 {
			row.status = "NO EVIDENCE LISTED"
		}
		rows = append(rows, row)
	}
	status := runStatus(c, source, actual, checkFile(root, files[junitPath]))
	if incomplete {
		status += ", INCOMPLETE EVIDENCE"
	}
	return runReport{status: status, results: rows}
}

func matchesSummary(source run, actual evidence.RecordedRun) bool {
	summary := actual.Summary
	env := summary.Environment
	observed := runEnvironment{Commit: env.OperatorCommit, images: images{env.OperatorImageDigest, env.CubridImageDigest}}
	if source.ID != summary.RunID || source.Version != summary.SchemaVersion || source.Lane != summary.Lane ||
		source.Level != env.Level || source.Environment != observed || !source.StartedAt.Equal(summary.StartedAt) ||
		!source.FinishedAt.Equal(summary.FinishedAt) || len(source.Scenarios) != len(summary.Scenarios) {
		return false
	}
	for i, result := range actual.Results {
		record := source.Scenarios[i]
		sc := result.Scenario
		if record.Key != result.Key || record.ID != sc.ID || record.Variant != sc.Variant ||
			record.Recorded != sc.Result || !slices.Equal(record.Evidence, sc.Evidence) {
			return false
		}
	}
	return true
}

func runStatus(c candidate, source run, actual evidence.RecordedRun, junitStatus string) string {
	env := source.Environment
	var states []string
	if actual.Provisional {
		states = append(states, "PARTIAL")
	}
	if source.Lane == "kind-filtered" {
		states = append(states, "FILTERED")
	}
	switch {
	case !commitPattern.MatchString(env.Commit):
		states = append(states, "UNKNOWN REVISION")
	case env.Commit != c.Commit:
		states = append(states, "OTHER REVISION")
	}
	switch {
	case !imagePattern.MatchString(env.Operator) || !imagePattern.MatchString(env.CUBRID):
		states = append(states, "UNKNOWN IMAGES")
	case !sameImages(env.images, c.images):
		states = append(states, "OTHER IMAGES")
	}
	if junitStatus != "" {
		states = append(states, "JUNIT "+junitStatus)
	}
	if !actual.Validated() {
		states = append(states, "LANE UNVERIFIED")
	}
	if len(states) == 0 {
		return "MATCHING CANDIDATE"
	}
	return strings.Join(states, ", ")
}

func unavailable(source run, status string) runReport {
	rows := make([]resultRow, 0, len(source.Scenarios))
	for _, sc := range source.Scenarios {
		rows = append(rows, resultRow{scenario: sc, status: status})
	}
	return runReport{status: status, results: rows}
}

func checkFile(root *os.Root, file indexedFile) string {
	if file.Path == "" || file.State == "unavailable" {
		return missing
	}
	info, err := root.Stat(file.Path)
	if err != nil || !info.Mode().IsRegular() {
		return missing
	}
	f, err := root.Open(file.Path)
	if err != nil {
		return missing
	}
	defer func() { _ = f.Close() }()
	digest := sha256.New()
	if _, err := io.Copy(digest, f); err != nil {
		return "UNREADABLE EVIDENCE"
	}
	if hex.EncodeToString(digest.Sum(nil)) != file.SHA256 {
		return "DIGEST MISMATCH"
	}
	return ""
}
