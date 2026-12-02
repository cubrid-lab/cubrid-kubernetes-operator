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

package installed

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// The tests in this file cover the outcome the maintainer approved on
// 2026-12-02 (#126, item 7) for a partition that cuts off the master when
// the Operator sees no quarantine trigger. On the VM lab on 2026-11-23
// (#115), the cut-off master stayed the active master and kept acknowledging
// writes, another member reported itself a master whose server was only
// registered_and_to_be_active, no member's server became active besides the
// cut-off master, and after the heal no acknowledged write was missing and
// no rows differed. Such a run stays blocked; the marker only records that
// it showed all of that, which is no failover pass.

// testS07ToBeMaster is the state CUBRID reported for ha-1 in that run.
const testS07ToBeMaster = "master (server " + testToBeActive + ")"

// s07MasterKeptBase is a master-isolated record of that run: no trigger, no
// quarantine and no closure of the read-write path; the cut-off master m0
// stayed the only active master in every sweep from the fault on, while m1
// reported a master whose server was to be active and m2 a slave; the
// cluster settled on m0, and the data check found nothing missing and no
// rows differing.
func s07MasterKeptBase() *s07Record {
	rec := s07Base(false)
	rec.TriggerObservedAt, rec.TriggerWindowStart, rec.Trigger = nil, nil, ""
	rec.QuarantineSeenAt, rec.RWScaledDownAt, rec.RWPodsGoneAt, rec.RWEndpointsEmptyAt = nil, nil, nil, nil
	rec.NewConnectionsStoppedAt, rec.Revisions, rec.QuarantineAtEnd = nil, nil, ""
	rec.Session.AcknowledgedAfterFault = 1631
	rec.FinalMaster = m0
	rec.Data = &s07Data{Read: true, OK: true, Master: m0, MissingByMember: map[string]int{},
		LaggingByMember: map[string]int{}, ConflictingByMember: map[string]int{}}
	for _, s := range []int{2, 10, 60, 120, 150, 200} {
		rec.Sweeps = append(rec.Sweeps, s07Sweep{T: at(*rec.FaultIssuedAt, s),
			Roles: map[string]string{m0: s07ActiveMaster, m1: s07OtherRole, m2: s07Slave},
			States: map[string]string{m0: roleMaster + " (server " + testActive + ")", m1: testS07ToBeMaster,
				m2: roleSlave + " (server " + testStandby + ")"}})
	}
	return rec
}

// The marker is set only when every proof holds; any one missing leaves the
// run an ordinary blocked result, which stays No-Go.
func TestJudgeS07MarksACutOffMasterKeptWithoutATrigger(t *testing.T) {
	sweep := func(i int, member, role, state string) func(*s07Record) {
		return func(r *s07Record) {
			r.Sweeps[i].Roles[member] = role
			if state != "" {
				r.Sweeps[i].States[member] = state
			}
		}
	}
	tests := map[string]struct {
		change func(*s07Record)
		mark   bool
	}{
		"every proof holds": {nil, true},
		"another member answered as an active master while the cut held": {
			sweep(2, m1, s07ActiveMaster, roleMaster+" (server "+testActive+")"), false},
		"another member answered as an active master after the heal": {
			sweep(5, m2, s07ActiveMaster, roleMaster+" (server "+testActive+")"), false},
		"another member's server was active although its role was neither": {
			sweep(3, m1, s07OtherRole, "to-be-master (server "+testActive+")"), false},
		"another member's role could not be read while the cut held": {
			sweep(1, m2, s07Unread, "unread: exec failed"), false},
		"another member's role was neither and its state not read": {
			sweep(1, m1, s07OtherRole, "no node state: error"), false},
		"another member was missing from a sweep": {func(r *s07Record) { delete(r.Sweeps[2].Roles, m2) }, false},
		"no sweep while the cut held": {func(r *s07Record) {
			r.Sweeps = slices.DeleteFunc(r.Sweeps, func(s s07Sweep) bool { return s.T.Before(*r.HoldEndedAt) })
		}, false},
		"two members claimed active master at once": {func(r *s07Record) { r.TwoClaimsAt = r.FaultConfirmedAt }, false},
		"the fault was not confirmed": {func(r *s07Record) {
			r.FaultConfirmedAt, r.HoldEndedAt, r.NotHeld = nil, nil, "no probe across the cut was dropped"
		}, false},
		"the fault was not held": {func(r *s07Record) {
			r.HoldEndedAt, r.NotHeld = nil, "the drop rules were gone"
		}, false},
		"an acknowledged write is missing on a member": {func(r *s07Record) {
			r.Data.AcknowledgedMissing, r.Data.MissingByMember = 1, map[string]int{m2: 1}
		}, false},
		"the final master lacks an acknowledged write": {func(r *s07Record) {
			r.Data.MasterMissingAcknowledged = 1
		}, false},
		"rows differ between members": {func(r *s07Record) { r.Data.Diverged = 2 }, false},
		"a slave holds conflicting rows": {func(r *s07Record) {
			r.Data.ConflictingByMember = map[string]int{m1: 1}
		}, false},
		"a slave lacks rows the master holds": {func(r *s07Record) {
			r.Data.LaggingByMember = map[string]int{m2: 3}
		}, false},
		"the data check could not read a member": {func(r *s07Record) {
			r.Data = &s07Data{Error: s07MemberUnread}
		}, false},
		"the cluster settled on another master": {func(r *s07Record) { r.FinalMaster = m1 }, false},
		"a trigger was seen": {func(r *s07Record) {
			r.TriggerObservedAt, r.TriggerWindowStart, r.Trigger = r.FaultConfirmedAt, r.FaultIssuedAt,
				s07TriggerUnverified
		}, false},
		"the fault was not seen removed": {func(r *s07Record) {
			r.CleanupSucceeded, r.CleanupError = false, "drop rules left"
		}, false},
		"an established-session history that does not show the session": {func(r *s07Record) {
			r.Session = nil
		}, false},
		"the cluster did not settle": {func(r *s07Record) {
			r.SettledAt, r.SettleUnmet = nil, "no member answered as the one master"
		}, false},
		"another variant": {func(r *s07Record) {
			r.Variant, r.Target = s07HigherRankIsolated, imageIdentity{Pod: m1}
		}, false},
		"another member cut off than the master": {func(r *s07Record) {
			r.Target = imageIdentity{Pod: m2}
		}, false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			rec := s07MasterKeptBase()
			if tc.change != nil {
				tc.change(rec)
			}
			v := judgeS07(rec, testS07Limits)
			if v.NoTriggerMasterKept != tc.mark {
				t.Fatalf("judgeS07 = %s %q, noTriggerMasterKept %t; want %t", v.Result, v.Reason,
					v.NoTriggerMasterKept, tc.mark)
			}
			if v.NoPromotion || v.TimeLimitOnly {
				t.Errorf("judgeS07 = %s %q also marks noPromotion %t or timeLimitOnly %t", v.Result, v.Reason,
					v.NoPromotion, v.TimeLimitOnly)
			}
			if tc.mark && (v.Result != evidence.Blocked ||
				!strings.Contains(v.Reason, "no sweep pair showed a quarantine trigger") ||
				!strings.Contains(v.Reason, "no member but the cut-off master "+m0+" answered as an active master") ||
				!strings.Contains(v.Reason, "the managed -rw path stayed open") ||
				!strings.Contains(v.Reason, "This is no failover pass")) {
				t.Errorf("judgeS07 = %s %q; want the raw blocked verdict that discloses the kept master",
					v.Result, v.Reason)
			}
		})
	}
}

// A baseline run, with a limit unset, and a cut held shorter than
// partition_duration never get the marker, however the rest of the record
// looks.
func TestJudgeS07MarksACutOffMasterKeptOnlyUnderSetLimitsAndAFullHold(t *testing.T) {
	// Every limit unset, as by default; partition_duration unset;
	// quarantine_limit unset; and a hold of 2 minutes shorter than
	// partition_duration.
	for _, limits := range []s07Limits{{}, {Quarantine: 30 * time.Second}, {Partition: time.Minute},
		{Quarantine: 30 * time.Second, Partition: 5 * time.Minute}} {
		if v := judgeS07(s07MasterKeptBase(), limits); v.NoTriggerMasterKept || v.Result != evidence.Blocked {
			t.Errorf("under %+v judgeS07 = %s %q, noTriggerMasterKept %t; want blocked without it", limits,
				v.Result, v.Reason, v.NoTriggerMasterKept)
		}
	}
	v := judgeS07(s07MasterKeptBase(), s07VMLabLimits)
	if !v.NoTriggerMasterKept || v.Result != evidence.Blocked {
		t.Fatalf("under the VM-lab limits judgeS07 = %s %q, noTriggerMasterKept %t; want blocked with it",
			v.Result, v.Reason, v.NoTriggerMasterKept)
	}
	if !strings.Contains(v.Reason, "6 sweep(s)") || !strings.Contains(v.Reason, "at most 1m0s between two sweeps") {
		t.Errorf("reason %q does not give the sweeps and their longest interval", v.Reason)
	}
}

// A run that also shows the managed path closed with every other member a
// slave is the stricter no-promotion outcome; it never carries both markers.
func TestJudgeS07PrefersNoPromotionOverACutOffMasterKept(t *testing.T) {
	v := judgeS07(s07NoPromotionBase(), testS07Limits)
	if !v.NoPromotion || v.NoTriggerMasterKept {
		t.Fatalf("judgeS07 = %s %q, noPromotion %t, noTriggerMasterKept %t; want only noPromotion", v.Result,
			v.Reason, v.NoPromotion, v.NoTriggerMasterKept)
	}
}

// A step after the judgement that changes the verdict, its reason or the
// cleanup clears the marker, as it clears the others: the marker does not
// cover that cause.
func TestKeepMarkersClearsACutOffMasterKeptChangedAfterItsJudgement(t *testing.T) {
	yes, no := true, false
	judged := evidence.Scenario{Result: evidence.Blocked, Reason: s07NoTrigger, NeverEvents: []string{},
		FaultConfirmed: &yes, CleanupSucceeded: &yes, NoTriggerMasterKept: true}
	for name, tc := range map[string]struct {
		change func(*evidence.Scenario)
		keep   bool
	}{
		"nothing changed":         {nil, true},
		"the reason grew":         {func(s *evidence.Scenario) { s.Reason += "; the drop rules were left" }, false},
		"the verdict became fail": {func(s *evidence.Scenario) { s.Result = evidence.Fail }, false},
		"the cleanup failed":      {func(s *evidence.Scenario) { s.CleanupSucceeded = &no }, false},
	} {
		t.Run(name, func(t *testing.T) {
			result := judged
			result.NeverEvents = slices.Clone(judged.NeverEvents)
			if tc.change != nil {
				tc.change(&result)
			}
			keepMarkers(&result, judged)
			if result.NoTriggerMasterKept != tc.keep {
				t.Errorf("after keepMarkers: noTriggerMasterKept %t, want %t", result.NoTriggerMasterKept, tc.keep)
			}
		})
	}
}

// The master-isolated record gives the verifier what the marker rests on:
// the sweeps from the fault on and while the cut held, the sweeps in which
// another member's role was not read or in which it answered as an active
// master, and the member cut off. Another variant records none of them.
func TestS07MeasurementsRecordTheRoleSweepsOfAMasterIsolatedCut(t *testing.T) {
	rec := s07MasterKeptBase()
	rec.Sweeps[1].Roles[m2] = s07Unread
	rec.Sweeps[4].Roles[m1] = s07ActiveMaster
	m := s07Measurements(rec)
	want := map[string]any{s07SweepsFromFault: 6, s07SweepsWhileCut: 3, s07OtherUnreadSweeps: 1,
		s07OtherActiveSweeps: 1, s07CutOffMember: m0, "masterMissingAcknowledged": 0}
	for name, value := range want {
		if m[name] != value {
			t.Errorf("%s = %v, want %v", name, m[name], value)
		}
	}
	rec.FaultIssuedAt = nil
	m = s07Measurements(rec)
	for _, name := range []string{s07SweepsFromFault, s07SweepsWhileCut, s07OtherUnreadSweeps,
		s07OtherActiveSweeps} {
		if m[name] != evidence.Unknown {
			t.Errorf("%s = %v without the fault's issue, want unknown", name, m[name])
		}
	}
	rec = s07MasterKeptBase()
	rec.Variant, rec.Target = s07HigherRankIsolated, imageIdentity{Pod: m1}
	m = s07Measurements(rec)
	for _, name := range []string{s07SweepsFromFault, s07OtherActiveSweeps, s07CutOffMember} {
		if _, ok := m[name]; ok {
			t.Errorf("%s is recorded for higher-rank-isolated: %v", name, m[name])
		}
	}
}
