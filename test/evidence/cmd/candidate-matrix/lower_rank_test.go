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
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// The tests in this file cover the network partition that cuts off a slave
// ranked below the master that is not the last resolved primary. Before the
// maintainer's decision of 2026-12-08 UTC it was a control that must not
// quarantine; the decision quarantines any unverified member beside the one
// active master, so the result must now show a WriteQuarantinedMemberUnverified
// quarantine, the managed read-write path seen closed within quarantine_limit
// and earlier than 60 s after the cut, no write acknowledged after the
// closure, and no data lost or diverged. Any of them missing is No-Go.

// lowerRanked changes the passed slave-isolated result of the fixture.
func lowerRanked(change func(*evidence.Scenario)) func([]evidence.Summary) {
	return func(runs []evidence.Summary) { change(scenarioOf(runs, vmRunID, s07Slave)) }
}

// A pass that records the quarantine, its closure and the data rules is Go.
func TestVerifierCountsALowerRankedCutThatQuarantinedInTime(t *testing.T) {
	for name, mutate := range map[string]func([]evidence.Summary){
		"the fixture": nil,
		"a path closed just under 60 s after the cut": lowerRanked(func(sc *evidence.Scenario) {
			sc.Measurements[lowerRankPathClosed] = "59.999s"
		}),
		"new connections stopped exactly at quarantine_limit": lowerRanked(func(sc *evidence.Scenario) {
			sc.Measurements[quarantineWithin] = "30s"
		}),
	} {
		t.Run(name, func(t *testing.T) {
			root, manifest := buildCandidate(t, mutate)
			out, ok := runVerifier(t, root, manifest, v01Families)
			if !ok || !strings.Contains(out, overallGo) {
				t.Fatalf("not Go:\n%s", out)
			}
			if row := recordedRow(t, out, slaveIsolatedKey); !strings.Contains(row, "| PASS | PASS | GO |") {
				t.Errorf("recorded row is not a Go pass: %s", row)
			}
		})
	}
}

func TestVerifierRefusesALowerRankedCutWithoutItsQuarantine(t *testing.T) {
	set := func(name string, value any) func([]evidence.Summary) {
		return lowerRanked(func(sc *evidence.Scenario) { sc.Measurements[name] = value })
	}
	unset := func(name string) func([]evidence.Summary) {
		return lowerRanked(func(sc *evidence.Scenario) { delete(sc.Measurements, name) })
	}
	tests := []struct {
		name   string
		mutate func([]evidence.Summary)
		raw    string
		want   string
	}{
		// The pass of the former control: no closure was measured.
		{"a pass without any closure measured", lowerRanked(func(sc *evidence.Scenario) {
			for _, name := range append(append([]string{}, s07Closure...), lowerRankPathClosed, quarantineWithin,
				quarantineReason) {
				sc.Measurements[name] = evidence.Unknown
			}
		}), passedButNoGo, "is not measured"},
		{"the -rw Broker Pods never seen gone", set(rwPodsGone, evidence.Unknown), passedButNoGo,
			rwPodsGone + " is not measured"},
		{"the -rw endpoints never seen empty", unset(rwEndpointsEmpty), passedButNoGo,
			rwEndpointsEmpty + " is not measured"},
		{"no quarantine seen", unset("quarantineSeenWithin"), passedButNoGo, "quarantineSeenWithin is not measured"},
		{"new connections never seen stopping", unset("newConnectionsStoppedWithin"), passedButNoGo,
			"newConnectionsStoppedWithin is not measured"},
		{"the path closure not recorded", unset(lowerRankPathClosed), passedButNoGo,
			lowerRankPathClosed + " is not measured"},
		{"the quarantine time not recorded", unset(quarantineWithin), passedButNoGo,
			quarantineWithin + " is not measured"},
		// The closure after quarantine_limit or 60 s after the cut.
		{"new connections stopped after quarantine_limit", set(quarantineWithin, "30.001s"), passedButNoGo,
			"exceeds quarantine_limit"},
		{"quarantine_limit not recorded", lowerRanked(func(sc *evidence.Scenario) {
			delete(sc.Limits, limitQuarantine)
		}), passedButNoGo, "quarantine_limit is not recorded as a set limit"},
		{"quarantine_limit unset", lowerRanked(func(sc *evidence.Scenario) { sc.Limits[limitQuarantine] = "unset" }),
			passedButNoGo, "quarantine_limit is not recorded as a set limit"},
		{"the path closed 60 s after the cut", set(lowerRankPathClosed, "1m0s"), passedButNoGo,
			"not seen closed earlier than 1m0s after the cut"},
		{"the path closed 60 s after the cut, recorded in seconds", set(lowerRankPathClosed, 61), passedButNoGo,
			"not seen closed earlier than 1m0s after the cut"},
		{"a path closure without the kube-proxy allowance after the endpoints were empty",
			set(lowerRankPathClosed, "21.899s"), passedButNoGo, "kube-proxy allowance"},
		{"a path closure before the Broker Pods were gone", set(lowerRankPathClosed, "10s"), passedButNoGo,
			"after " + rwPodsGone},
		{"a disclosed time-limit-only fail", lowerRanked(func(sc *evidence.Scenario) {
			setResult(sc, evidence.Fail, "quarantine_limit exceeded")
			succeeded := true
			sc.CleanupSucceeded = &succeeded
			sc.Measurements[quarantineWithin] = "45s"
			sc.TimeLimitOnly, sc.ExceededLimits = true, map[string]string{limitQuarantine: "45s > 30s"}
		}), "| FAIL | FAIL | " + string(verdictNoGo) + " |", "not a limit whose overrun alone this result may disclose"},
		// The quarantine's reason.
		{"no quarantine reason", unset(quarantineReason), passedButNoGo, quarantineReason + " is not measured"},
		{"the quarantine reason unknown", set(quarantineReason, evidence.Unknown), passedButNoGo,
			quarantineReason + " is not measured"},
		{"a two-master quarantine", set(quarantineReason, "WriteQuarantinedMultipleMasters"), passedButNoGo,
			"not WriteQuarantinedMemberUnverified"},
		// Safety counts.
		{"a write acknowledged after the closure", set(afterPathClosed, 1), passedButNoGo,
			afterPathClosed + " is 1, not 0"},
		{"acknowledged writes missing", set(acknowledgedMissing, 3), passedButNoGo, "acknowledgedMissing is 3, not 0"},
		{"rows diverged", set(membersDiverged, 5), passedButNoGo, "membersDiverged is 5, not 0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mutate := tc.mutate
			if tc.raw != passedButNoGo {
				mutate = then(tc.mutate, func(runs []evidence.Summary) {
					failRun(runs, vmRunID, s07Slave+": fail: quarantine_limit exceeded")
				})
			}
			root, manifest := buildCandidate(t, mutate)
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) {
				t.Fatalf("not No-Go:\n%s", out)
			}
			if row := requiredRow(t, out, slaveIsolatedKey); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, tc.want) {
				t.Errorf("required row does not say %q: %s", tc.want, row)
			}
			if row := recordedRow(t, out, slaveIsolatedKey); !strings.Contains(row, tc.raw) {
				t.Errorf("recorded row does not show %q: %s", tc.raw, row)
			}
		})
	}
}
