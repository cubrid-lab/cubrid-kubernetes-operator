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
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
)

// The time until every member is back after the master Pod is deleted is
// the former master's rejoin, which S09 judges by rejoin_limit; automatic
// rejoin of retained data is deferred to v0.2, so a late rejoin alone must
// not fail S03 (docs/testing/scenario-contract.md, S03 and S09). S03 keeps
// its own limits: a late write recovery or a stable period cut short still
// fails it. These tests need no cluster.
func TestS03IsNotJudgedByTheRejoin(t *testing.T) {
	confirmed := true
	late := rejoinLimit.Value + time.Minute
	for _, variant := range s03Variants {
		t.Run(variant, func(t *testing.T) {
			failover := s03FailoverLimit(variant)
			judge := func(recovery, stable time.Duration) faults.Verdict {
				return faults.Judge(s03Bounds(variant, recovery, stable)...)
			}
			// The same run: writes back exactly at the limit, the stable
			// period reached, every member back only after rejoin_limit.
			if v := judge(failover.Value, stablePeriod.Value); v.Result != evidence.Pass {
				t.Errorf("only the rejoin late (%s): S03 %s %q, want pass", late, v.Result, v.Reason)
			} else if _, ok := v.Limits[rejoinLimit.Name]; ok {
				t.Errorf("S03 still records %s: %v", rejoinLimit.Name, v.Limits)
			}
			s09 := s09CleanResult(s09Rejoin{s03Variant: variant, faultConfirmed: &confirmed,
				cleanupSucceeded: &confirmed, formerMaster: "hab-0", newMaster: "hab-1", outcomeReached: true,
				allBack: late, formerMasterSlave: true, dataChecked: true}, rejoinLimit)
			if s09.Result != evidence.Fail || !strings.HasPrefix(s09.Reason, rejoinLimit.Name+" exceeded") {
				t.Errorf("the late rejoin: S09 %s %q, want a fail by %s", s09.Result, s09.Reason, rejoinLimit.Name)
			}
			if v := judge(failover.Value+time.Millisecond, stablePeriod.Value); v.Result != evidence.Fail ||
				!strings.HasPrefix(v.Reason, failover.Name+" exceeded") {
				t.Errorf("write recovery over %s: %s %q, want a fail", failover.Name, v.Result, v.Reason)
			}
			if v := judge(time.Second, stablePeriod.Value-time.Millisecond); v.Result != evidence.Fail ||
				!strings.HasPrefix(v.Reason, stablePeriod.Name+" not reached") {
				t.Errorf("stable period cut short: %s %q, want a fail", v.Result, v.Reason)
			}
		})
	}
}

// A late rejoin no longer reaches S03, but every safety rule on the
// Conditions still does: a disagreement with heartbeat fails S03 and a rule
// that could not be judged blocks it, and neither is classified as a fail
// caused by time limits alone.
func TestS03StillFailsOnSafetyWhenOnlyTheRejoinIsLate(t *testing.T) {
	confirmed := true
	bounds := s03Bounds(s03Graceful, time.Second, stablePeriod.Value)
	base := judged(evidence.Scenario{ID: "S03", Variant: s03Graceful, FaultConfirmed: &confirmed,
		CleanupSucceeded: &confirmed}, bounds...)
	if base.Result != evidence.Pass {
		t.Fatalf("within S03's limits with the rejoin late: %s %q, want pass", base.Result, base.Reason)
	}
	for name, tc := range map[string]struct {
		agreement faults.Agreement
		want      evidence.Result
	}{
		"the Conditions disagreed with heartbeat": {faults.Agreement{
			Disagreements: []string{"never: routing-ready-needs-resolved-primary: read at x"}}, evidence.Fail},
		"a rule on the Conditions could not be judged": {faults.Agreement{
			NotJudged: []string{"resolved-primary-was-a-heartbeat-master: no sweep"}}, evidence.Blocked},
	} {
		t.Run(name, func(t *testing.T) {
			got := s03TimeLimitOnly(s03Graceful, withAgreement(base, tc.agreement), bounds, tc.agreement)
			if got.Result != tc.want || got.TimeLimitOnly {
				t.Errorf("%s %q timeLimitOnly %t, want %s and not time-limit-only", got.Result, got.Reason,
					got.TimeLimitOnly, tc.want)
			}
		})
	}
}

// The former master's return after S03 is recorded as its own S09 `clean`
// result, judged by rejoin_limit as every other scenario is judged by its
// limits: a limit not set is a baseline (blocked), a measurement not taken is
// blocked and never recorded as 0, a time equal to the limit passes and a
// longer one fails. It passes only when the former master was also read as a
// slave and the data rules held on every member; when CUBRID elected the
// deleted member master again, no former master returned as a slave and the
// result is not applicable.
func TestS09CleanResult(t *testing.T) {
	confirmed := true
	limit := faults.Limit{Name: "rejoin_limit", Value: 5 * time.Minute}
	// The durations as summary.json records them.
	const oneMinute, fiveMinutes = "1m0s", "5m0s"
	base := s09Rejoin{s03Variant: s03Abrupt, faultConfirmed: &confirmed, cleanupSucceeded: &confirmed,
		formerMaster: "hab-0", newMaster: "hab-1", outcomeReached: true, allBack: time.Minute,
		formerMasterSlave: true, dataChecked: true, evidence: []string{"S03/abrupt/timeline.jsonl"}}
	tests := map[string]struct {
		change     func(*s09Rejoin)
		limit      faults.Limit
		want       evidence.Result
		reason     string
		allBack    string
		limitValue string
	}{
		"back within the limit, a slave holding every row": {nil, limit, evidence.Pass, "", oneMinute, fiveMinutes},
		"back exactly at the limit": {func(r *s09Rejoin) { r.allBack = limit.Value }, limit,
			evidence.Pass, "", fiveMinutes, fiveMinutes},
		"back after the limit": {func(r *s09Rejoin) { r.allBack = limit.Value + time.Millisecond }, limit,
			evidence.Fail, "rejoin_limit exceeded: 5m0.001s > 5m0s", "5m0.001s", fiveMinutes},
		"back after the limit, the data rules not reached": {func(r *s09Rejoin) {
			r.allBack, r.dataChecked = limit.Value+time.Second, false
		}, limit, evidence.Fail, "rejoin_limit exceeded: 5m1s > 5m0s", "5m1s", fiveMinutes},
		"the limit not set": {nil, faults.Limit{Name: "rejoin_limit"}, evidence.Blocked,
			faults.ReasonTimeLimitUnset, oneMinute, "unset"},
		"the limit not set and the outcome not reached": {func(r *s09Rejoin) {
			r.outcomeReached, r.allBack, r.outcomeReason = false, 0, "outcome not reached"
		}, faults.Limit{Name: "rejoin_limit"}, evidence.Blocked, faults.ReasonTimeLimitUnset, evidence.Unknown, "unset"},
		"the outcome not reached": {func(r *s09Rejoin) {
			r.outcomeReached, r.allBack, r.outcomeReason = false, 0, "outcome not reached within 10m0s"
		}, limit, evidence.Blocked, faults.ReasonMeasurementMissing, evidence.Unknown, fiveMinutes},
		"the outcome reached at the deletion, a time not measured": {func(r *s09Rejoin) { r.allBack = 0 }, limit,
			evidence.Blocked, faults.ReasonMeasurementMissing, evidence.Unknown, fiveMinutes},
		"the former master not read as a slave": {func(r *s09Rejoin) { r.formerMasterSlave = false }, limit,
			evidence.Blocked, "the former master hab-0 was not read as a slave", oneMinute, fiveMinutes},
		"the data rules not reached": {func(r *s09Rejoin) { r.dataChecked = false }, limit,
			evidence.Blocked, "the data rules did not hold on every member", oneMinute, fiveMinutes},
		"the deleted member master again": {func(r *s09Rejoin) {
			r.newMaster, r.formerMasterSlave, r.allBack = "hab-0", false, 6*time.Minute
		}, limit, evidence.NotApplicable, "CUBRID elected the deleted member hab-0 master again", "6m0s", fiveMinutes},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			in := base
			if tc.change != nil {
				tc.change(&in)
			}
			got := s09CleanResult(in, tc.limit)
			if got.ID != "S09" || got.Variant != "clean" {
				t.Errorf("recorded as %s", got.Name())
			}
			if got.Result != tc.want || !strings.HasPrefix(got.Reason, tc.reason) || (tc.reason == "") != (got.Reason == "") {
				t.Errorf("%s %q, want %s starting with %q", got.Result, got.Reason, tc.want, tc.reason)
			}
			if tc.want == evidence.Blocked && !strings.Contains(got.Reason, "S03/abrupt") {
				t.Errorf("a blocked result does not name the S03 variant it comes from: %q", got.Reason)
			}
			if got.Measurements["allMembersBackWithin"] != tc.allBack || got.Limits["rejoin_limit"] != tc.limitValue {
				t.Errorf("allMembersBackWithin %v, rejoin_limit %q; want %s and %s",
					got.Measurements["allMembersBackWithin"], got.Limits["rejoin_limit"], tc.allBack, tc.limitValue)
			}
			if got.Measurements["s03Variant"] != s03Abrupt || got.FaultConfirmed != in.faultConfirmed ||
				got.CleanupSucceeded != in.cleanupSucceeded {
				t.Errorf("the S03 run is not identified: %v, %v, %v", got.Measurements, got.FaultConfirmed,
					got.CleanupSucceeded)
			}
			if judgedAs, _ := got.Judge(t.TempDir()); got.Result != evidence.Pass && judgedAs == evidence.Pass {
				t.Errorf("a %s result is read as a pass", got.Result)
			}
		})
	}
}
