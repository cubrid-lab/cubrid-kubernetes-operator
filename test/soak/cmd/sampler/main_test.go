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
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/soak"
)

const (
	testUID        = "uid-1"
	flagEvaluate   = "-evaluate"
	flagSoakRecord = "-soak-record"
)

// fakeLab answers every read the sampler makes and records each call.
type fakeLab struct {
	mu    sync.Mutex
	uid   string
	calls [][]string
}

func (f *fakeLab) kubectl(_ context.Context, args ...string) ([]byte, error) {
	f.mu.Lock()
	f.calls = append(f.calls, args)
	f.mu.Unlock()
	key := strings.Join(args, " ")
	switch {
	case strings.HasPrefix(key, "get namespace kube-system"):
		return []byte(f.uid), nil
	case strings.HasPrefix(key, "get nodes"):
		return []byte(`{"items":[{"metadata":{"name":"worker-1"},
			"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`), nil
	case strings.HasPrefix(key, "get --raw"):
		return []byte(`{"node":{"fs":{"capacityBytes":100,"availableBytes":60}}}`), nil
	case strings.HasPrefix(key, "get pods"):
		return []byte(`{"items":[{"metadata":{"namespace":"soak","name":"ha-0","uid":"u0"},
			"spec":{"nodeName":"worker-1"},"status":{"phase":"Running"}}]}`), nil
	case strings.HasPrefix(key, "get persistentvolumeclaims"):
		return []byte(`{"items":[]}`), nil
	}
	return nil, errors.New("unexpected call " + key)
}

func useFake(t *testing.T, f *fakeLab) {
	t.Helper()
	oldOpen, oldInterval, oldTimeout := openKubectl, interval, readTimeout
	openKubectl = func(string, string) (soak.Kubectl, func() error, error) {
		return f.kubectl, func() error { return nil }, nil
	}
	interval, readTimeout = 20*time.Millisecond, time.Second
	t.Cleanup(func() { openKubectl, interval, readTimeout = oldOpen, oldInterval, oldTimeout })
}

func liveArgs(dir string) []string {
	return []string{"-kubeconfig", "k", "-context", "lab", "-cluster-uid", testUID, "-namespace", "soak",
		"-operator-namespace", "op", "-duration", "150ms", "-evidence-dir", dir}
}

func TestSampleWritesEachSampleAndAnEvaluation(t *testing.T) {
	f := &fakeLab{uid: testUID}
	useFake(t, f)
	dir := filepath.Join(t.TempDir(), "evidence")
	if err := run(context.Background(), liveArgs(dir), &bytes.Buffer{}); err != nil {
		t.Fatalf("run() = %v", err)
	}
	samples, err := readSamples(filepath.Join(dir, "samples.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) < 2 {
		t.Fatalf("samples.jsonl has %d samples, want at least 2", len(samples))
	}
	for _, s := range samples {
		if !s.Complete() || len(s.Storage) != 1 || *s.Storage[0].FS.AvailableBytes != 60 {
			t.Fatalf("sample = %+v, want a complete sample with the node's storage", s)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "sampler.json"))
	if err != nil {
		t.Fatal(err)
	}
	var res result
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatal(err)
	}
	if res.Evaluation.Verdict != soak.Complete || res.Run.StoppedEarly != "" ||
		len(res.Run.Namespaces) != 2 || res.Run.KubernetesClusterUID != testUID {
		t.Fatalf("sampler.json = %+v", res)
	}
	for _, call := range f.calls {
		if err := soak.CheckReadOnly(call); err != nil {
			t.Errorf("the sampler made a call that is not read-only: %v", err)
		}
	}
}

// A context whose kube-system UID differs is refused before any sample is
// taken or written.
func TestSampleRefusesAnotherCluster(t *testing.T) {
	f := &fakeLab{uid: "uid-other"}
	useFake(t, f)
	dir := filepath.Join(t.TempDir(), "evidence")
	if err := run(context.Background(), liveArgs(dir), &bytes.Buffer{}); !errors.Is(err, soak.ErrNotTheCluster) {
		t.Fatalf("run() = %v, want %v", err, soak.ErrNotTheCluster)
	}
	if len(f.calls) != 1 {
		t.Fatalf("calls = %q, want only the kube-system read", f.calls)
	}
	if _, err := os.Stat(filepath.Join(dir, "samples.jsonl")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("samples.jsonl exists (%v), want none", err)
	}
}

func TestSampleRefusesANonEmptyEvidenceDirectory(t *testing.T) {
	useFake(t, &fakeLab{uid: testUID})
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "old"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), liveArgs(dir), &bytes.Buffer{}); err == nil ||
		!strings.Contains(err.Error(), "not empty") {
		t.Fatalf("run() = %v, want the directory refused", err)
	}
}

// A sampler stopped before its -duration leaves its own run blocked, and
// still writes what it took.
func TestSampleStoppedEarlyIsBlocked(t *testing.T) {
	useFake(t, &fakeLab{uid: testUID})
	dir := filepath.Join(t.TempDir(), "evidence")
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Millisecond)
	defer cancel()
	args := liveArgs(dir)
	args[len(args)-3] = "10s"
	if err := run(ctx, args, &bytes.Buffer{}); !errors.Is(err, errBlocked) {
		t.Fatalf("run() = %v, want %v", err, errBlocked)
	}
	data, err := os.ReadFile(filepath.Join(dir, "sampler.json"))
	if err != nil {
		t.Fatal(err)
	}
	var res result
	if err := json.Unmarshal(data, &res); err != nil {
		t.Fatal(err)
	}
	if res.Evaluation.Verdict != soak.Blocked || res.Run.StoppedEarly == "" {
		t.Fatalf("sampler.json = %+v, want blocked and stopped early", res)
	}
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func samplesFile(t *testing.T, dir string, at ...time.Time) string {
	t.Helper()
	var b strings.Builder
	for _, a := range at {
		line, err := json.Marshal(soak.Sample{At: a, FinishedAt: a,
			Nodes:   []soak.Node{{Name: "worker-1"}},
			Pods:    []soak.Pod{{Namespace: "soak", Name: "ha-0", UID: "u0"}},
			Storage: []soak.NodeStorage{{Node: "worker-1"}}})
		if err != nil {
			t.Fatal(err)
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	return writeFile(t, dir, "samples.jsonl", b.String())
}

// -evaluate takes the window from the soak record and exits with an error
// when a gap over five minutes leaves the soak blocked.
func TestEvaluateJudgesTheSoakRecordWindow(t *testing.T) {
	start := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	record := writeFile(t, dir, "record.json",
		`{"startedAt":"2026-12-08T00:00:00Z","endedAt":"2026-12-08T00:10:00Z","checks":[]}`)

	var every []time.Time
	for m := 0; m <= 10; m++ {
		every = append(every, start.Add(time.Duration(m)*time.Minute))
	}
	var out bytes.Buffer
	err := run(context.Background(), []string{flagEvaluate, samplesFile(t, dir, every...), flagSoakRecord, record}, &out)
	if err != nil || !strings.Contains(out.String(), `"verdict": "complete"`) {
		t.Fatalf("run(-evaluate, every minute) = %v, %s", err, out.String())
	}

	gappy := []time.Time{start, start.Add(5*time.Minute + time.Second), start.Add(10 * time.Minute)}
	out.Reset()
	err = run(context.Background(), []string{flagEvaluate, samplesFile(t, dir, gappy...), flagSoakRecord, record}, &out)
	if !errors.Is(err, errBlocked) || !strings.Contains(out.String(), `"verdict": "blocked"`) {
		t.Fatalf("run(-evaluate, gap of 5m1s) = %v, %s; want blocked", err, out.String())
	}
}

func TestEvaluateRefusesASoakWithoutAnEnd(t *testing.T) {
	dir := t.TempDir()
	record := writeFile(t, dir, "record.json", `{"startedAt":"2026-12-08T00:00:00Z","checks":[]}`)
	err := run(context.Background(), []string{flagEvaluate, samplesFile(t, dir), flagSoakRecord, record}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("run(-evaluate, no endedAt) = %v, want it refused as blocked", err)
	}
}

func TestEvaluateRefusesALineThatIsNotASample(t *testing.T) {
	dir := t.TempDir()
	record := writeFile(t, dir, "record.json", `{"startedAt":"2026-12-08T00:00:00Z","endedAt":"2026-12-08T00:10:00Z"}`)
	samples := writeFile(t, dir, "samples.jsonl", `{"at":"2026-12-08T00:00:00Z"}`+"\n"+`{"at":"2026-12-08T00:0`)
	err := run(context.Background(), []string{flagEvaluate, samples, flagSoakRecord, record}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "line 2 is not a sample") {
		t.Fatalf("run(-evaluate, cut line) = %v, want line 2 named", err)
	}
}

func TestParseRequiresEveryInput(t *testing.T) {
	full := liveArgs("dir")
	for i := 0; i < len(full); i += 2 {
		args := append(append([]string{}, full[:i]...), full[i+2:]...)
		if _, err := parse(args); err == nil {
			t.Errorf("parse() without %s = nil error, want one", full[i])
		}
	}
	if _, err := parse([]string{flagEvaluate, "samples.jsonl"}); err == nil {
		t.Error("parse(-evaluate without -soak-record) = nil error, want one")
	}
}
