//go:build e2e
// +build e2e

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

package e2e

import (
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
)

// The member rebuild step (S10) may pass only when the observation of the
// rebuilt member's health was kept and showed the Operator first reporting
// the member healthy once it held every comparison row. An observation that
// could not show it, or was not kept, blocks a pass; a fail or a blocked
// result keeps its own result and reason.
func TestMemberRebuildHealthGateBlocksAPassWithoutTheObservation(t *testing.T) {
	pass := evidence.Scenario{ID: "S10", Result: evidence.Pass, Reason: "within rebuild_limit"}
	failed := evidence.Scenario{ID: "S10", Result: evidence.Fail, Reason: "rebuild_limit exceeded"}
	limitUnset := evidence.Scenario{ID: "S10", Result: evidence.Blocked, Reason: faults.ReasonTimeLimitUnset}
	observed := faults.RebuildHealthVerdict{Result: evidence.Pass, Reason: "first reported healthy with every row"}
	unobserved := faults.RebuildHealthVerdict{Result: evidence.Blocked, Reason: "no read of its rows succeeded"}
	for _, tc := range []struct {
		name    string
		in      evidence.Scenario
		health  faults.RebuildHealthVerdict
		notKept bool
		result  evidence.Result
		reason  string
	}{
		{"observed and kept", pass, observed, false, evidence.Pass, "within rebuild_limit"},
		{"not observed", pass, unobserved, false, evidence.Blocked,
			"whether the rebuilt member was reported healthy before its data matched was not observed: " +
				"no read of its rows succeeded"},
		{"no observation at all", pass, faults.RebuildHealthVerdict{}, false, evidence.Blocked, "was not observed"},
		{"observation not kept", pass, observed, true, evidence.Blocked,
			"the observation of the rebuilt member's health was not kept as evidence"},
		{"a fail stays a fail", failed, unobserved, true, evidence.Fail, "rebuild_limit exceeded"},
		{"a blocked result keeps its reason", limitUnset, unobserved, false, evidence.Blocked,
			faults.ReasonTimeLimitUnset},
	} {
		got := memberRebuildHealthGate(tc.in, tc.health, tc.notKept)
		if got.Result != tc.result || !strings.Contains(got.Reason, tc.reason) {
			t.Errorf("%s: result = %s %q, want %s with %q", tc.name, got.Result, got.Reason, tc.result, tc.reason)
		}
	}
}
