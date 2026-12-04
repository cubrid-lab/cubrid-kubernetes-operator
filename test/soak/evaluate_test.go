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

package soak

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

// Names shared by the tests of this package.
const (
	testNamespace = "soak"
	testPod       = "ha-0"
	testNode      = "worker-1"
	testNode2     = "worker-2"
	diskPressure  = "DiskPressure"
	verbGet       = "get"
	resourcePods  = "pods"
	flagRaw       = "--raw"
	condReady     = "Ready"
	resourcePod   = "pod"
)

var soakStart = time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)

// minute returns the time m minutes (and s seconds) after the soak's start.
func minute(m, s int) time.Time {
	return soakStart.Add(time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
}

// complete returns a sample that holds what a successful reading holds: a
// named node, a Pod of the soak namespace and the kubelet's storage summary of
// that node, with no per-volume or file system figure (the contract permits
// leaving them out).
func complete(at time.Time) Sample {
	return Sample{At: at, FinishedAt: at.Add(2 * time.Second),
		Nodes:   []Node{{Name: testNode, Conditions: map[string]string{condReady: statusTrue}}},
		Pods:    []Pod{pod(testPod, "a", 0)},
		Storage: []NodeStorage{{Node: testNode}}}
}

// timesOnly returns a sample with consistent times and no observation.
func timesOnly(at time.Time) Sample { return Sample{At: at, FinishedAt: at.Add(2 * time.Second)} }

func incomplete(at time.Time) Sample {
	s := complete(at)
	s.Errors = []string{"kubectl get nodes -o json: timeout"}
	return s
}

// everyMinute returns a complete sample each minute from minute first to
// minute last, both included.
func everyMinute(first, last int) []Sample {
	var out []Sample
	for m := first; m <= last; m++ {
		out = append(out, complete(minute(m, 0)))
	}
	return out
}

// A soak sampled every minute, with samples at its start and end, has no gap
// and is complete. Each of the other cases leaves one stretch of the window
// without a complete sample: up to 5 minutes it is still complete, and from
// 5 minutes and one second it is blocked, wherever in the window it falls.
func TestEvaluateBlocksTheSoakOnAGapOverFiveMinutes(t *testing.T) {
	end := minute(24*60, 0)
	cases := map[string]struct {
		samples []Sample
		want    string
		gap     time.Duration
	}{
		"a sample every minute": {everyMinute(0, 24*60), Complete, 0},
		"exactly five minutes between two samples": {
			slices.Concat(everyMinute(0, 100), everyMinute(105, 24*60)), Complete, 0},
		"five minutes and one second between two samples": {
			slices.Concat(everyMinute(0, 100), []Sample{complete(minute(105, 1))}, everyMinute(106, 24*60)),
			Blocked, 5*time.Minute + time.Second},
		"the first sample five minutes and one second after the start": {
			slices.Concat([]Sample{complete(minute(5, 1))}, everyMinute(6, 24*60)),
			Blocked, 5*time.Minute + time.Second},
		"the first sample exactly five minutes after the start": {everyMinute(5, 24*60), Complete, 0},
		"the last sample five minutes and one second before the end": {
			slices.Concat(everyMinute(0, 24*60-6), []Sample{complete(minute(24*60-6, 59))}),
			Blocked, 5*time.Minute + time.Second},
		"the last sample exactly five minutes before the end": {everyMinute(0, 24*60-5), Complete, 0},
		"six incomplete samples in a row": {
			slices.Concat(everyMinute(0, 100),
				[]Sample{incomplete(minute(101, 0)), incomplete(minute(102, 0)), incomplete(minute(103, 0)),
					incomplete(minute(104, 0)), incomplete(minute(105, 0)), incomplete(minute(106, 0))},
				everyMinute(107, 24*60)),
			Blocked, 7 * time.Minute},
		"four incomplete samples in a row": {
			slices.Concat(everyMinute(0, 100),
				[]Sample{incomplete(minute(101, 0)), incomplete(minute(102, 0)), incomplete(minute(103, 0)),
					incomplete(minute(104, 0))},
				everyMinute(105, 24*60)),
			Complete, 0},
		"no sample at all": {nil, Blocked, 24 * time.Hour},
		"only incomplete samples": {[]Sample{incomplete(minute(1, 0)), incomplete(minute(2, 0))},
			Blocked, 24 * time.Hour},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e, err := Evaluate(tc.samples, soakStart, end)
			if err != nil {
				t.Fatalf("Evaluate() error = %v", err)
			}
			if e.Verdict != tc.want {
				t.Fatalf("Evaluate() verdict = %s, want %s (gaps %+v)", e.Verdict, tc.want, e.Gaps)
			}
			if tc.want == Complete {
				if len(e.Gaps) != 0 || len(e.Reasons) != 0 {
					t.Fatalf("Evaluate() = %+v, want no gap and no reason", e)
				}
				return
			}
			if len(e.Gaps) != 1 || e.Gaps[0].Seconds != tc.gap.Seconds() {
				t.Fatalf("Evaluate() gaps = %+v, want one of %s", e.Gaps, tc.gap)
			}
			if len(e.Reasons) != 1 || !strings.Contains(e.Reasons[0], "no complete sample from") {
				t.Fatalf("Evaluate() reasons = %q, want one naming the gap", e.Reasons)
			}
		})
	}
}

// Samples taken before the soak started or after it ended do not cover its
// window: a sampler that stopped at minute 600 is blocked even though it
// sampled well before the soak.
func TestEvaluateIgnoresSamplesOutsideTheWindow(t *testing.T) {
	before := []Sample{complete(soakStart.Add(-10 * time.Minute)), complete(soakStart.Add(-time.Minute))}
	e, err := Evaluate(slices.Concat(before, everyMinute(0, 600)), soakStart, minute(24*60, 0))
	if err != nil {
		t.Fatal(err)
	}
	if e.Verdict != Blocked || e.Samples != 601 || e.CompleteSamples != 601 {
		t.Fatalf("Evaluate() = %+v, want blocked over 601 samples in the window", e)
	}
	if len(e.Gaps) != 1 || !e.Gaps[0].From.Equal(minute(600, 0)) || !e.Gaps[0].To.Equal(minute(24*60, 0)) {
		t.Fatalf("Evaluate() gaps = %+v, want one from minute 600 to the end", e.Gaps)
	}
}

// The order of the samples in the file does not matter: a reversed list
// gives the same verdict and gaps.
func TestEvaluateDoesNotDependOnTheOrderOfTheSamples(t *testing.T) {
	samples := slices.Concat(everyMinute(0, 100), everyMinute(110, 24*60))
	want, err := Evaluate(samples, soakStart, minute(24*60, 0))
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(samples)
	got, err := Evaluate(samples, soakStart, minute(24*60, 0))
	if err != nil {
		t.Fatal(err)
	}
	if got.Verdict != Blocked || !slices.Equal(got.Gaps, want.Gaps) {
		t.Fatalf("Evaluate(reversed) = %+v, want blocked with gaps %+v", got, want.Gaps)
	}
}

func TestEvaluateRefusesAnEmptyWindow(t *testing.T) {
	if _, err := Evaluate(nil, soakStart, soakStart); err == nil {
		t.Fatal("Evaluate(from == to) error = nil, want an error")
	}
}

func pod(name, uid string, restarts int32) Pod {
	return Pod{Namespace: testNamespace, Name: name, UID: uid,
		Containers: []Container{{Name: "cubrid", RestartCount: restarts}}}
}

// A rise of a restart count and a Pod replaced under the same name are each
// listed once, between the two samples that saw them; a sample that did not
// read the Pods lists nothing.
func TestEvaluateListsRestartsAndReplacedPods(t *testing.T) {
	samples := []Sample{
		{At: minute(0, 0), Pods: []Pod{pod(testPod, "a", 0), pod("ha-1", "b", 0)}},
		{At: minute(1, 0), Pods: []Pod{pod(testPod, "a", 1), pod("ha-1", "b", 0)}},
		{At: minute(2, 0), Errors: []string{"pods not read"}},
		{At: minute(3, 0), Pods: []Pod{pod(testPod, "a", 1), pod("ha-1", "c", 0)}},
	}
	e, err := Evaluate(samples, soakStart, minute(4, 0))
	if err != nil {
		t.Fatal(err)
	}
	want := []Restart{
		{Namespace: testNamespace, Pod: testPod, Container: "cubrid", Between: minute(0, 0), And: minute(1, 0),
			What: "restart count 0, then 1"},
		{Namespace: testNamespace, Pod: "ha-1", Between: minute(1, 0), And: minute(3, 0),
			What: "Pod replaced: uid b, then c"},
	}
	if !slices.Equal(e.Restarts, want) {
		t.Fatalf("Evaluate() restarts = %+v, want %+v", e.Restarts, want)
	}
}

// A node's pressure, or a Ready condition that is not True or was not
// reported, is one interval per run of consecutive samples that read the
// nodes; a sample without the node list neither ends nor extends it.
func TestEvaluateMergesNodePressureIntoIntervals(t *testing.T) {
	healthy := Node{Name: testNode, Conditions: map[string]string{condReady: statusTrue, diskPressure: "False"}}
	disk := Node{Name: testNode, Conditions: map[string]string{condReady: statusTrue, diskPressure: statusTrue}}
	noReady := Node{Name: testNode2, Conditions: map[string]string{}}
	samples := []Sample{
		{At: minute(0, 0), Nodes: []Node{healthy}},
		{At: minute(1, 0), Nodes: []Node{disk, noReady}},
		{At: minute(2, 0), Errors: []string{"nodes not read"}},
		{At: minute(3, 0), Nodes: []Node{disk}},
		{At: minute(4, 0), Nodes: []Node{healthy}},
		{At: minute(5, 0), Nodes: []Node{disk}},
	}
	e, err := Evaluate(samples, soakStart, minute(6, 0))
	if err != nil {
		t.Fatal(err)
	}
	want := []Pressure{
		{Node: testNode, Condition: diskPressure, Status: statusTrue, First: minute(1, 0), Last: minute(3, 0), Samples: 2},
		{Node: testNode2, Condition: condReady, Status: "absent", First: minute(1, 0), Last: minute(1, 0), Samples: 1},
		{Node: testNode, Condition: diskPressure, Status: statusTrue, First: minute(5, 0), Last: minute(5, 0), Samples: 1},
	}
	if !slices.Equal(e.Pressure, want) {
		t.Fatalf("Evaluate() pressure = %+v, want %+v", e.Pressure, want)
	}
}

// A line with a start but no finish, or a finish before its start, cannot be a
// reading that finished, so it must not supply coverage of the window.
func TestEvaluateDoesNotCountASampleWithoutAConsistentFinish(t *testing.T) {
	invalid := map[string]func(at time.Time) Sample{
		"no finishedAt":      func(at time.Time) Sample { return Sample{At: at} },
		"finish before at":   func(at time.Time) Sample { return Sample{At: at, FinishedAt: at.Add(-time.Second)} },
		"no at, with finish": func(at time.Time) Sample { return Sample{FinishedAt: at} },
	}
	for name, mk := range invalid {
		t.Run(name, func(t *testing.T) {
			var samples []Sample
			for m := 0; m <= 10; m++ {
				samples = append(samples, mk(minute(m, 0)))
			}
			e, err := Evaluate(samples, minute(0, 0), minute(10, 0))
			if err != nil {
				t.Fatal(err)
			}
			if e.Verdict != Blocked || e.CompleteSamples != 0 {
				t.Fatalf("verdict %q with %d complete samples, want blocked with none", e.Verdict, e.CompleteSamples)
			}
		})
	}
	valid := complete(minute(0, 0))
	if !valid.Complete() {
		t.Fatal("a sample with a later finish and no errors must stay complete")
	}
	same := complete(minute(0, 0))
	same.FinishedAt = same.At
	if !same.Complete() {
		t.Fatal("a finish equal to the start is consistent")
	}
}

// The evaluation reports the longest spacing it saw, separately from the limit,
// and always carries the restart and pressure lists, empty when none were found.
func TestEvaluateReportsTheObservedLongestGapAndAlwaysListsRestartsAndPressure(t *testing.T) {
	samples := []Sample{complete(minute(0, 0)), complete(minute(1, 0)), complete(minute(4, 30)), complete(minute(5, 0))}
	e, err := Evaluate(samples, minute(0, 0), minute(5, 0))
	if err != nil {
		t.Fatal(err)
	}
	if e.MaxGapSeconds != MaxGap.Seconds() {
		t.Fatalf("limit %v, want %v", e.MaxGapSeconds, MaxGap.Seconds())
	}
	if e.LongestGapSeconds != 210 {
		t.Fatalf("longest gap %v, want 210", e.LongestGapSeconds)
	}
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"longestGapSeconds":210`, `"restarts":[]`, `"pressure":[]`} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("output %s lacks %s", raw, want)
		}
	}
}

// A reading that holds no observation cannot show that the lab was read, so it
// must not cover the soak, however consistent its times are: the verdict stays
// blocked and an empty restart or pressure list is not taken as "none found".
// Each case is 1,441 samples one minute apart across 24 hours.
func TestEvaluateCountsOnlyASampleThatHoldsWhatItObserved(t *testing.T) {
	mk := map[string]func(at time.Time) Sample{
		"timestamps only": timesOnly,
		"empty node and storage lists": func(at time.Time) Sample {
			s := complete(at)
			s.Nodes, s.Storage = []Node{}, []NodeStorage{}
			return s
		},
		"a node without its storage observation": func(at time.Time) Sample {
			s := complete(at)
			s.Storage = nil
			return s
		},
		"storage of another node only": func(at time.Time) Sample {
			s := complete(at)
			s.Storage = []NodeStorage{{Node: testNode2}}
			return s
		},
		"a node without a name": func(at time.Time) Sample {
			s := complete(at)
			s.Nodes[0].Name = ""
			return s
		},
		"no Pod of the soak namespaces": func(at time.Time) Sample {
			s := complete(at)
			s.Pods = nil
			return s
		},
		"a finish before the start": func(at time.Time) Sample {
			s := complete(at)
			s.FinishedAt = at.Add(-time.Second)
			return s
		},
		"a read error": func(at time.Time) Sample {
			s := complete(at)
			s.Errors = []string{"kubectl get nodes -o json: timeout"}
			return s
		},
	}
	for name, f := range mk {
		t.Run(name, func(t *testing.T) {
			var samples []Sample
			for m := 0; m <= 24*60; m++ {
				samples = append(samples, f(minute(m, 0)))
			}
			if samples[0].Complete() {
				t.Fatal("Complete() = true, want false")
			}
			e, err := Evaluate(samples, soakStart, minute(24*60, 0))
			if err != nil {
				t.Fatal(err)
			}
			if e.Verdict != Blocked || e.Samples != 1441 || e.CompleteSamples != 0 ||
				e.LongestGapSeconds != (24*time.Hour).Seconds() || len(e.Reasons) == 0 {
				t.Fatalf("Evaluate() = verdict %s, %d complete of %d, longest gap %v, reasons %q; want blocked with none complete",
					e.Verdict, e.CompleteSamples, e.Samples, e.LongestGapSeconds, e.Reasons)
			}
			if len(e.Restarts) != 0 || len(e.Pressure) != 0 {
				t.Fatalf("Evaluate() listed restarts %+v and pressure %+v from samples that observed none", e.Restarts, e.Pressure)
			}
		})
	}

	var samples []Sample
	for m := 0; m <= 24*60; m++ {
		samples = append(samples, complete(minute(m, 0)))
	}
	e, err := Evaluate(samples, soakStart, minute(24*60, 0))
	if err != nil {
		t.Fatal(err)
	}
	if e.Verdict != Complete || e.CompleteSamples != 1441 || e.LongestGapSeconds != 60 {
		t.Fatalf("Evaluate(observed) = %s with %d complete, longest gap %v; want complete, 1441, 60",
			e.Verdict, e.CompleteSamples, e.LongestGapSeconds)
	}
}
