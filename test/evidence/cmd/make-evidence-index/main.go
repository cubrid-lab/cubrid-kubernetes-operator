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

// Command make-evidence-index writes a release evidence index (version 2, as
// docs/testing/scenario-contract.md "Release evidence index" defines it) for
// every attempt bundle in a directory, so that the candidate verifier
// (test/evidence/cmd/candidate-matrix -verify) can judge them.
//
// It never changes a bundle, never sets a result, and indexes every directory
// it finds, so an
// attempt cannot be left out by accident. Each file is recorded as "listed":
// its digest was taken from the run directory and no durable copy is claimed.
//
// Run it from a clone that is not the one that builds the lab harness, for
// example:
//
//	go run ./test/evidence/cmd/make-evidence-index \
//	  -runs ./retained-runs -sources sources.json \
//	  -commit <40-character commit> -operator sha256:... -cubrid sha256:... \
//	  -workload sha256:... > candidate-index.json
//
// sources.json maps each run ID (the bundle directory name) to its durable
// source: a GitHub Actions run or artifact URL of this repository, or for a
// VM-lab run an asset of the pre-release evidence-v0.1-<commit12>.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

type images struct {
	Operator string `json:"operatorImageDigest"`
	CUBRID   string `json:"cubridImageDigest"`
}

type candidate struct {
	Commit string `json:"commit"`
	images
	Workload string `json:"workloadImageDigest"`
}

type runEnvironment struct {
	Commit string `json:"operatorCommit"`
	images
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
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	State  string `json:"state"`
	Reason string `json:"reason,omitempty"`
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

type index struct {
	Version   string    `json:"indexVersion"`
	CreatedAt time.Time `json:"createdAt"`
	Candidate candidate `json:"candidate"`
	Runs      []run     `json:"runs"`
}

func main() {
	runRoot := flag.String("runs", "", "directory holding one bundle directory per attempt")
	sourcesPath := flag.String("sources", "", "JSON object mapping each run ID to its durable source URL")
	commit := flag.String("commit", "", "candidate commit, 40 characters")
	operator := flag.String("operator", "", "candidate manager image digest, sha256:...")
	cubrid := flag.String("cubrid", "", "candidate Instance Manager image digest, sha256:...")
	workload := flag.String("workload", "", "candidate SQL workload client image digest, sha256:...")
	flag.Parse()
	if *runRoot == "" || *sourcesPath == "" || *commit == "" || *operator == "" || *cubrid == "" ||
		*workload == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	out, err := build(*runRoot, *sourcesPath, candidate{Commit: *commit,
		images: images{Operator: *operator, CUBRID: *cubrid}, Workload: *workload})
	if err != nil {
		fmt.Fprintln(os.Stderr, "make-evidence-index:", err)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, "make-evidence-index:", err)
		os.Exit(1)
	}
}

func build(runRoot, sourcesPath string, cand candidate) (index, error) {
	raw, err := os.ReadFile(sourcesPath)
	if err != nil {
		return index{}, err
	}
	sources := map[string]string{}
	if err := json.Unmarshal(raw, &sources); err != nil {
		return index{}, fmt.Errorf("read %s: %w", sourcesPath, err)
	}
	entries, err := os.ReadDir(runRoot)
	if err != nil {
		return index{}, err
	}
	out := index{Version: "2", CreatedAt: time.Now().UTC().Truncate(time.Second), Candidate: cand}
	var problems []error
	bundleDirs := map[string]bool{} // directory names, matched exactly against the source keys
	for _, entry := range entries {
		if entry.Type().IsRegular() {
			continue // the verifier also ignores regular files beside the bundles
		}
		if !entry.IsDir() {
			problems = append(problems, fmt.Errorf("%s is neither a bundle directory nor a regular file", entry.Name()))
			continue
		}
		bundleDirs[entry.Name()] = true
		dir := filepath.Join(runRoot, entry.Name())
		source, ok := sources[entry.Name()]
		if !ok {
			problems = append(problems, fmt.Errorf("no source given for attempt %s", entry.Name()))
			continue
		}
		r, err := indexRun(dir, source)
		if err != nil {
			problems = append(problems, fmt.Errorf("attempt %s: %w", entry.Name(), err))
			continue
		}
		if r.ID != entry.Name() {
			problems = append(problems, fmt.Errorf("directory %s holds run %s; name the directory after its run ID",
				entry.Name(), r.ID))
			continue
		}
		out.Runs = append(out.Runs, r)
	}
	// Every source key must name a bundle directory exactly. A path check alone
	// would accept a regular file or an alias such as "run-a/." and silently
	// drop that attempt from the index.
	ids := make([]string, 0, len(sources))
	for id := range sources {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if !bundleDirs[id] {
			problems = append(problems, fmt.Errorf("source given for %s, but no bundle directory has that name", id))
		}
	}
	if len(problems) > 0 {
		return index{}, errors.Join(problems...)
	}
	if len(out.Runs) == 0 {
		return index{}, errors.New("no attempt bundles found")
	}
	return out, nil
}

// indexRun is the index entry of the bundle in dir, as written. It copies the
// run's own identity and results and never changes a recorded verdict.
func indexRun(dir, source string) (run, error) {
	read, err := evidence.ReadRun(dir)
	if err != nil {
		return run{}, err
	}
	rec := read.Summary
	out := run{ID: rec.RunID, Source: source, Version: rec.SchemaVersion, Lane: rec.Lane,
		Level: rec.Environment.Level, StartedAt: rec.StartedAt, FinishedAt: rec.FinishedAt,
		Environment: runEnvironment{Commit: rec.Environment.OperatorCommit,
			images: images{Operator: rec.Environment.OperatorImageDigest, CUBRID: rec.Environment.CubridImageDigest}}}
	paths := []string{"summary.json", "junit.xml"}
	for _, result := range read.Results {
		sc := result.Scenario
		ev := sc.Evidence
		if ev == nil {
			ev = []string{}
		}
		out.Scenarios = append(out.Scenarios, scenario{ID: sc.ID, Key: result.Key, Variant: sc.Variant,
			Recorded: sc.Result, Judged: result.Judged, Evidence: ev})
		for _, path := range ev {
			// The verifier accepts an indexed path only when it is local to the
			// bundle and already clean, so refuse any other path here rather than
			// hash a file from outside the bundle into the index.
			if !filepath.IsLocal(path) || filepath.Clean(path) != path {
				return run{}, fmt.Errorf("scenario %s lists the evidence file %q, which is not a clean path inside the bundle",
					sc.ID, path)
			}
			if !slices.Contains(paths, path) {
				paths = append(paths, path)
			}
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return run{}, fmt.Errorf("open evidence bundle: %w", err)
	}
	defer func() { _ = root.Close() }()
	for _, path := range paths {
		data, err := root.ReadFile(path)
		if err != nil {
			out.Files = append(out.Files, indexedFile{Path: path, SHA256: "unknown", State: "unavailable",
				Reason: "could not be read when the index was made: " + err.Error()})
			continue
		}
		sum := sha256.Sum256(data)
		out.Files = append(out.Files, indexedFile{Path: path, SHA256: hex.EncodeToString(sum[:]), State: "listed"})
	}
	return out, nil
}
