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
	"errors"
	"fmt"
	"slices"
	"time"
)

// MaxGap is the longest time the soak window may go without a complete
// sample. A longer gap leaves the soak blocked (docs/testing/soak-acceptance.md).
const MaxGap = 5 * time.Minute

// Verdicts of an evaluation. The sampler never passes a soak: complete only
// says that its samples cover the window.
const (
	Complete = "complete"
	Blocked  = "blocked"
)

// statusTrue is a condition status of True.
const statusTrue = "True"

// pressureConditions are the node conditions that report pressure when True.
var pressureConditions = []string{"MemoryPressure", "DiskPressure", "PIDPressure"}

// Gap is an interval of the window with no complete sample.
type Gap struct {
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	Seconds float64   `json:"seconds"`
}

// Restart is a container whose restart count rose, or a Pod replaced under the
// same name, between two samples in which the Pod was read.
type Restart struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Container string `json:"container,omitempty"`
	// Between is the time of the earlier sample, and And the later one.
	Between time.Time `json:"between"`
	And     time.Time `json:"and"`
	// What says what changed: the restart counts or the Pod UIDs.
	What string `json:"what"`
}

// Pressure is an interval of samples in which a node reported a pressure
// condition True, or its Ready condition not True.
type Pressure struct {
	Node      string    `json:"node"`
	Condition string    `json:"condition"`
	Status    string    `json:"status"`
	First     time.Time `json:"first"`
	Last      time.Time `json:"last"`
	Samples   int       `json:"samples"`
}

// Evaluation is the sampler's account of one soak window.
type Evaluation struct {
	Verdict string    `json:"verdict"`
	Reasons []string  `json:"reasons,omitempty"`
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	// MaxGapSeconds is the allowed limit. LongestGapSeconds is the longest
	// stretch of the window without a complete sample that was observed,
	// whether or not it is over the limit.
	MaxGapSeconds     float64 `json:"maxGapSeconds"`
	LongestGapSeconds float64 `json:"longestGapSeconds"`
	Samples           int     `json:"samples"`
	CompleteSamples   int     `json:"completeSamples"`
	Gaps              []Gap   `json:"gaps,omitempty"`
	// Restarts and Pressure are always present, empty when none were found, so
	// "none found" cannot be mistaken for "not computed".
	Restarts []Restart  `json:"restarts"`
	Pressure []Pressure `json:"pressure"`
}

// Evaluate judges the samples taken in [from, to]. The window is blocked when
// it goes more than MaxGap without a complete sample: from its start to the
// first complete sample, between two of them, or from the last one to its
// end. A gap of exactly MaxGap is not over it. Samples outside the window are
// ignored, and the order they are given in does not matter.
func Evaluate(samples []Sample, from, to time.Time) (Evaluation, error) {
	if !to.After(from) {
		return Evaluation{}, errors.New("the soak window must end after it starts")
	}
	in := make([]Sample, 0, len(samples))
	for _, s := range samples {
		if !s.At.Before(from) && !s.At.After(to) {
			in = append(in, s)
		}
	}
	slices.SortStableFunc(in, func(a, b Sample) int { return a.At.Compare(b.At) })
	e := Evaluation{From: from.UTC(), To: to.UTC(), MaxGapSeconds: MaxGap.Seconds(), Samples: len(in)}

	last := from
	for _, s := range in {
		if !s.Complete() {
			continue
		}
		e.CompleteSamples++
		e.addGap(last, s.At)
		last = s.At
	}
	e.addGap(last, to)

	e.Restarts = restarts(in)
	e.Pressure = pressure(in)
	if e.Restarts == nil {
		e.Restarts = []Restart{}
	}
	if e.Pressure == nil {
		e.Pressure = []Pressure{}
	}
	e.Verdict = Complete
	if len(e.Gaps) > 0 {
		e.Verdict = Blocked
		for _, g := range e.Gaps {
			e.Reasons = append(e.Reasons, fmt.Sprintf("no complete sample from %s to %s (%.0f s, over %.0f s)",
				g.From.Format(time.RFC3339), g.To.Format(time.RFC3339), g.Seconds, MaxGap.Seconds()))
		}
	}
	return e, nil
}

func (e *Evaluation) addGap(from, to time.Time) {
	if d := to.Sub(from).Seconds(); d > e.LongestGapSeconds {
		e.LongestGapSeconds = d
	}
	if d := to.Sub(from); d > MaxGap {
		e.Gaps = append(e.Gaps, Gap{From: from.UTC(), To: to.UTC(), Seconds: d.Seconds()})
	}
}

// restarts lists each rise of a container's restart count and each Pod
// replaced under the same name, between consecutive samples that read the
// Pod's namespace. A sample that did not read a Pod changes nothing.
func restarts(samples []Sample) []Restart {
	type seen struct {
		at  time.Time
		pod Pod
	}
	var out []Restart
	last := map[string]seen{}
	for _, s := range samples {
		for _, p := range s.Pods {
			key := p.Namespace + "/" + p.Name
			prev, ok := last[key]
			last[key] = seen{at: s.At, pod: p}
			if !ok {
				continue
			}
			if prev.pod.UID != p.UID {
				out = append(out, Restart{Namespace: p.Namespace, Pod: p.Name, Between: prev.at, And: s.At,
					What: fmt.Sprintf("Pod replaced: uid %s, then %s", prev.pod.UID, p.UID)})
				continue
			}
			for _, c := range p.Containers {
				for _, pc := range prev.pod.Containers {
					if pc.Name == c.Name && c.RestartCount != pc.RestartCount {
						out = append(out, Restart{Namespace: p.Namespace, Pod: p.Name, Container: c.Name,
							Between: prev.at, And: s.At,
							What: fmt.Sprintf("restart count %d, then %d", pc.RestartCount, c.RestartCount)})
					}
				}
			}
		}
	}
	return out
}

// pressure merges, per node and condition, the samples in which the node
// reported pressure or was not Ready into intervals of consecutive samples
// that read the node list.
func pressure(samples []Sample) []Pressure {
	var out []Pressure
	open := map[string]int{}
	for _, s := range samples {
		if s.Nodes == nil {
			continue
		}
		still := map[string]bool{}
		for _, n := range s.Nodes {
			for _, b := range badConditions(n) {
				key := n.Name + "/" + b.Condition + "/" + b.Status
				still[key] = true
				if i, ok := open[key]; ok {
					out[i].Last = s.At
					out[i].Samples++
					continue
				}
				open[key] = len(out)
				out = append(out, Pressure{Node: n.Name, Condition: b.Condition, Status: b.Status,
					First: s.At, Last: s.At, Samples: 1})
			}
		}
		for key := range open {
			if !still[key] {
				delete(open, key)
			}
		}
	}
	return out
}

// badConditions returns, in a fixed order, the node's pressure conditions that
// are True and its Ready condition when it is not True or was not reported
// (status "absent").
func badConditions(n Node) []Pressure {
	var out []Pressure
	if status, ok := n.Conditions["Ready"]; !ok {
		out = append(out, Pressure{Condition: "Ready", Status: "absent"})
	} else if status != statusTrue {
		out = append(out, Pressure{Condition: "Ready", Status: status})
	}
	for _, cond := range pressureConditions {
		if n.Conditions[cond] == statusTrue {
			out = append(out, Pressure{Condition: cond, Status: statusTrue})
		}
	}
	return out
}
