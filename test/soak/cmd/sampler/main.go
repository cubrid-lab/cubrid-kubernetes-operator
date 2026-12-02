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

// Command sampler records, once a minute and only through kubectl get, the
// node storage, volume use, container restarts, node pressure and member Pod
// sysctls of a 24-hour soak, for docs/testing/soak-acceptance.md. With
// -evaluate it judges a recorded samples.jsonl against the soak's window
// instead: a gap over five minutes without a complete sample leaves the soak
// blocked. It changes nothing in the cluster.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/installed"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/soak"
)

// interval is the time between two samples' starts, and readTimeout bounds
// each kubectl call. Tests shorten them.
var (
	interval    = time.Minute
	readTimeout = 15 * time.Second
)

// errBlocked makes the command exit 1 after it has written its result.
var errBlocked = errors.New("the samples leave the soak blocked")

// openKubectl returns a kubectl bound to a snapshot of the selected context,
// and a function that removes the snapshot. Tests replace it.
var openKubectl = func(path, contextName string) (soak.Kubectl, func() error, error) {
	t, err := installed.OpenTarget(path, contextName)
	if err != nil {
		return nil, nil, err
	}
	k := func(ctx context.Context, args ...string) ([]byte, error) {
		cmd := t.Kubectl(ctx, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			// kubectl's error output can name the API server; it goes to this
			// host's terminal only, never into the evidence.
			_, _ = fmt.Fprintf(os.Stderr, "kubectl %v: %s\n", args, bytes.TrimSpace(stderr.Bytes()))
			return nil, err
		}
		return stdout.Bytes(), nil
	}
	return k, t.Close, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type config struct {
	kubeconfig, context, clusterUID string
	namespace, operatorNamespace    string
	evidenceDir                     string
	duration                        time.Duration
	evaluate, soakRecord            string
}

func parse(args []string) (config, error) {
	var c config
	flags := flag.NewFlagSet("sampler", flag.ContinueOnError)
	flags.StringVar(&c.kubeconfig, "kubeconfig", "", "kubeconfig file")
	flags.StringVar(&c.context, "context", "", "kubeconfig context of the lab")
	flags.StringVar(&c.clusterUID, "cluster-uid", "", "expected kube-system namespace UID, from the lab's inventory")
	flags.StringVar(&c.namespace, "namespace", "", "namespace of the soak cluster")
	flags.StringVar(&c.operatorNamespace, "operator-namespace", "", "namespace of the installed Operator")
	flags.StringVar(&c.evidenceDir, "evidence-dir", "",
		"empty directory outside the lab for samples.jsonl and sampler.json")
	flags.DurationVar(&c.duration, "duration", 0, "how long to sample; longer than the soak")
	flags.StringVar(&c.evaluate, "evaluate", "", "judge this samples.jsonl instead of sampling")
	flags.StringVar(&c.soakRecord, "soak-record", "",
		"with -evaluate: the soak's SOAK/record.json, whose startedAt and endedAt are the window")
	if err := flags.Parse(args); err != nil {
		return c, err
	}
	if flags.NArg() != 0 {
		return c, fmt.Errorf("unexpected arguments %q", flags.Args())
	}
	if c.evaluate != "" {
		if c.soakRecord == "" {
			return c, errors.New("-evaluate needs -soak-record")
		}
		return c, nil
	}
	for name, value := range map[string]string{"kubeconfig": c.kubeconfig, "context": c.context,
		"cluster-uid": c.clusterUID, "namespace": c.namespace, "operator-namespace": c.operatorNamespace,
		"evidence-dir": c.evidenceDir} {
		if value == "" {
			return c, fmt.Errorf("-%s is required", name)
		}
	}
	if c.duration <= 0 {
		return c, errors.New("-duration must be positive")
	}
	return c, nil
}

func run(ctx context.Context, args []string, out io.Writer) error {
	cfg, err := parse(args)
	if err != nil {
		return err
	}
	if cfg.evaluate != "" {
		return evaluate(cfg, out)
	}
	return sample(ctx, cfg)
}

// evaluate judges the samples file against the soak record's window and
// writes the evaluation to out.
func evaluate(cfg config, out io.Writer) error {
	samples, err := readSamples(cfg.evaluate)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(cfg.soakRecord)
	if err != nil {
		return err
	}
	var record struct {
		StartedAt *time.Time `json:"startedAt"`
		EndedAt   *time.Time `json:"endedAt"`
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return fmt.Errorf("could not read %s: %w", cfg.soakRecord, err)
	}
	if record.StartedAt == nil || record.EndedAt == nil {
		return fmt.Errorf("%s has no startedAt or endedAt: the soak has no window to judge, and is blocked", cfg.soakRecord)
	}
	e, err := soak.Evaluate(samples, *record.StartedAt, *record.EndedAt)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(e); err != nil {
		return err
	}
	if e.Verdict != soak.Complete {
		return errBlocked
	}
	return nil
}

// readSamples reads one sample per line. A line that is not a sample, such as
// a last line cut short when the sampler was killed, is an error: the
// reviewer decides, and the file is not silently trimmed.
func readSamples(path string) ([]soak.Sample, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var samples []soak.Sample
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for line := 1; scanner.Scan(); line++ {
		var s soak.Sample
		if err := json.Unmarshal(scanner.Bytes(), &s); err != nil {
			return nil, fmt.Errorf("%s line %d is not a sample: %w", path, line, err)
		}
		samples = append(samples, s)
	}
	return samples, scanner.Err()
}

// runRecord is what sampler.json says about the run besides its evaluation.
type runRecord struct {
	StartedAt            time.Time `json:"startedAt"`
	EndedAt              time.Time `json:"endedAt"`
	StoppedEarly         string    `json:"stoppedEarly,omitempty"`
	KubernetesClusterUID string    `json:"kubernetesClusterUID"`
	Namespaces           []string  `json:"namespaces"`
	Interval             string    `json:"interval"`
	ReadTimeout          string    `json:"readTimeout"`
	Duration             string    `json:"duration"`
}

type result struct {
	Run runRecord `json:"run"`
	// Evaluation covers the sampler's own run, not the soak's window, which
	// -evaluate judges from the soak record.
	Evaluation soak.Evaluation `json:"evaluation"`
}

func sample(ctx context.Context, cfg config) (err error) {
	if entries, err := os.ReadDir(cfg.evidenceDir); err == nil && len(entries) > 0 {
		return fmt.Errorf("-evidence-dir %s is not empty", cfg.evidenceDir)
	}
	if err := os.MkdirAll(cfg.evidenceDir, 0o750); err != nil {
		return err
	}
	k, closeTarget, err := openKubectl(cfg.kubeconfig, cfg.context)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeTarget()) }()
	if err := soak.CheckClusterUID(ctx, k, cfg.clusterUID); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(cfg.evidenceDir, "samples.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o640)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	namespaces := []string{cfg.namespace}
	if cfg.operatorNamespace != cfg.namespace {
		namespaces = append(namespaces, cfg.operatorNamespace)
	}
	reader := soak.Reader{Kubectl: k, Namespaces: namespaces, ReadTimeout: readTimeout, Now: time.Now}
	rec := runRecord{StartedAt: time.Now().UTC(), KubernetesClusterUID: cfg.clusterUID, Namespaces: namespaces,
		Interval: interval.String(), ReadTimeout: readTimeout.String(), Duration: cfg.duration.String()}
	end := rec.StartedAt.Add(cfg.duration)
	var samples []soak.Sample
	for next := rec.StartedAt; ; {
		s := reader.Take(ctx)
		if ctx.Err() != nil {
			rec.StoppedEarly = "stopped by a signal"
			break
		}
		line, err := json.Marshal(s)
		if err != nil {
			return err
		}
		if _, err := file.Write(append(line, '\n')); err != nil {
			rec.StoppedEarly = "could not write samples.jsonl: " + err.Error()
			break
		}
		samples = append(samples, s)
		// The next sample starts at the next whole interval from the start;
		// an interval a slow sample overran is skipped, not made up.
		for !next.After(time.Now()) {
			next = next.Add(interval)
		}
		if next.After(end) {
			break
		}
		select {
		case <-ctx.Done():
			rec.StoppedEarly = "stopped by a signal"
		case <-time.After(time.Until(next)):
		}
		if rec.StoppedEarly != "" {
			break
		}
	}
	rec.EndedAt = time.Now().UTC()
	evalEnd := end
	if rec.EndedAt.Before(end) {
		evalEnd = rec.EndedAt
	}
	e, evalErr := soak.Evaluate(samples, rec.StartedAt, evalEnd)
	if evalErr != nil {
		return evalErr
	}
	if rec.StoppedEarly != "" {
		e.Verdict = soak.Blocked
		e.Reasons = append(e.Reasons, "the sampler ended before its -duration: "+rec.StoppedEarly)
	}
	data, err := json.MarshalIndent(result{Run: rec, Evaluation: e}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(cfg.evidenceDir, "sampler.json"), append(data, '\n'), 0o640); err != nil {
		return err
	}
	if e.Verdict != soak.Complete {
		return errBlocked
	}
	return nil
}
