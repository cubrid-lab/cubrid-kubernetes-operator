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
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults/netfault"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The tests in this file cover the network partition lane of the installed
// HA harness (scenario S07 on the VM lab): how it decides from the members'
// own answers whether ADR-0005 section 8 requires a write quarantine, how it
// judges what it recorded, and that it counts a quarantine only when the
// read-write Broker Pods and endpoints are seen gone, never from a condition.

// m0, m1 and m2 are the members in the order of ha_node_list.
const (
	m0 = testMemberHA0
	m1 = testHAPrimary
	m2 = testMemberLast
)

var testS07Members = []string{m0, m1, m2}

// Observations several records of the tests share.
const (
	s07ManagerReplaced = "the manager Pod was replaced"
	s07MemberUnread    = "ha-2: csql failed"
	s07EndpointsAgain  = "the -rw EndpointSlices had 2 endpoint(s) again"
)

// A sweep is read as the Operator would read its observations: only the
// members it can reach count as active masters, and one it cannot reach is
// unverified. Beside exactly one reachable active master, every unverified
// member is a trigger, whatever its rank and whether or not it is the last
// resolved primary (maintainer decision of 2026-12-08 UTC on ADR-0005
// section 8). The cut-off member's own claim is CUBRID's, which the Operator
// cannot see.
func TestS07TriggerFollowsTheAcceptedRules(t *testing.T) {
	master, slave, unread := s07ActiveMaster, s07Slave, s07Unread
	tests := map[string]struct {
		roles       map[string]string
		unreachable []string
		trigger     string
		complete    bool
	}{
		"the master cut off and a slave promoted: the former master is unverified": {
			map[string]string{m0: master, m1: master, m2: slave}, []string{m0}, s07TriggerUnverified, true},
		"the master cut off and no slave promoted: no active master, no quarantine": {
			map[string]string{m0: master, m1: slave, m2: slave}, []string{m0}, "", true},
		// Before the decision of 2026-12-08 these two were no trigger: a
		// lower-ranked slave that is not the last resolved primary was left
		// unquarantined.
		"a lower-ranked slave cut off and claiming master itself: it is unverified beside the master": {
			map[string]string{m0: master, m1: slave, m2: master}, []string{m2}, s07TriggerUnverified, true},
		"a lower-ranked slave cut off that still answers as a slave: it is unverified beside the master": {
			map[string]string{m0: master, m1: slave, m2: slave}, []string{m2}, s07TriggerUnverified, true},
		"a higher-ranked slave cut off beside the master: it is unverified beside the master": {
			map[string]string{m0: master, m1: master, m2: slave}, []string{m0}, s07TriggerUnverified, true},
		"a lower-ranked member cut off and unread: it is unverified beside the master": {
			map[string]string{m0: master, m1: slave, m2: unread}, []string{m2}, s07TriggerUnverified, true},
		"two reachable active masters": {
			map[string]string{m0: master, m1: master, m2: slave}, nil, s07TriggerMultipleMasters, true},
		"two reachable active masters decide even with a member unread": {
			map[string]string{m0: master, m1: master, m2: unread}, nil, s07TriggerMultipleMasters, false},
		"no member cut off and one active master: no quarantine": {
			map[string]string{m0: master, m1: slave, m2: slave}, nil, "", true},
		"a reachable member unread decides nothing": {
			map[string]string{m0: master, m1: unread, m2: slave}, []string{m0}, "", false},
		"a reachable member in another state decides nothing": {
			map[string]string{m0: master, m1: s07OtherRole, m2: slave}, []string{m0}, "", false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			trigger, complete := s07Trigger(tc.roles, testS07Members, tc.unreachable)
			if trigger != tc.trigger || complete != tc.complete {
				t.Errorf("s07Trigger = %q, complete %v; want %q, %v", trigger, complete, tc.trigger, tc.complete)
			}
		})
	}
}

// The lower-ranked cut is of a slave that ranks below the master and is not
// the last resolved primary; a cluster without one cannot run it.
func TestS07PickTarget(t *testing.T) {
	tests := []struct {
		variant, master string
		slaves          []string
		lrp, want, err  string
	}{
		{s07MasterIsolated, m0, []string{m1, m2}, m0, m0, ""},
		{s07MasterIsolated, m0, []string{m1, m2}, "", "", "not the master"},
		{s07SlaveIsolated, m0, []string{m2, m1}, m0, m1, ""},
		{s07SlaveIsolated, m1, []string{m0, m2}, m1, m2, ""},
		{s07SlaveIsolated, m2, []string{m0, m1}, m2, "", "lower-ranked cut cannot run"},
		{s07SlaveIsolated, m1, []string{m0, m2}, m2, "", "lower-ranked cut cannot run"},
		// A member that outranks the master is cut off, the highest-ranked
		// one when two do, so that ADR-0005 section 8's rule for an
		// unverified member of higher rank applies; the master must be the
		// last resolved primary, so the rank alone makes the trigger.
		{s07HigherRankIsolated, m1, []string{m0, m2}, m1, m0, ""},
		{s07HigherRankIsolated, m2, []string{m1, m0}, m2, m0, ""},
		{s07HigherRankIsolated, m1, []string{m0, m2}, m0, "", "not the master"},
		{s07HigherRankIsolated, m0, []string{m1, m2}, m0, "", "no slave outranks the master"},
	}
	for _, tc := range tests {
		got, err := s07PickTarget(tc.variant, tc.master, tc.slaves, tc.lrp)
		if got != tc.want || (tc.err == "") != (err == nil) || err != nil && !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s with master %s, slaves %v, last resolved %q: %q, %v; want %q, %q", tc.variant, tc.master,
				tc.slaves, tc.lrp, got, err, tc.want, tc.err)
		}
	}
}

// When the master is the first member no slave outranks it, and the run must
// move the master before it can pick a member to cut off; any other refusal
// blocks the variant.
func TestS07PickTargetAsksToMoveTheMasterOffTheFirstMember(t *testing.T) {
	_, err := s07PickTarget(s07HigherRankIsolated, m0, []string{m1, m2}, m0)
	if !errors.Is(err, errS07MasterOnFirstMember) {
		t.Errorf("master on the first member: %v, want errS07MasterOnFirstMember", err)
	}
	_, err = s07PickTarget(s07HigherRankIsolated, m1, []string{m0, m2}, m0)
	if err == nil || errors.Is(err, errS07MasterOnFirstMember) {
		t.Errorf("last resolved primary not the master: %v, want a refusal that moves nothing", err)
	}
}

// The cut of a member that outranks the master is its own fault, variant and
// lane, and a trigger is expected.
func TestS07HigherRankIsolatedIsATriggerVariant(t *testing.T) {
	cfg := HAConfig{Fault: FaultPartitionHigherRankIsolated}
	if !cfg.partitionFault() || s07Variant(cfg.Fault) != s07HigherRankIsolated {
		t.Fatalf("partition %v, variant %q", cfg.partitionFault(), s07Variant(cfg.Fault))
	}
	lane, requirement, _ := faultLane(cfg.Fault)
	if lane != "lab-installed-ha-s07-higher-rank-isolated" || requirement.Variant != s07HigherRankIsolated {
		t.Errorf("lane %q, requirement %+v", lane, requirement)
	}
	for _, fault := range []string{FaultPartitionMasterIsolated, FaultPartitionSlaveIsolated} {
		if got := s07Variant(fault); got == s07HigherRankIsolated {
			t.Errorf("%s now records under %s", fault, got)
		}
	}
}

// s07MoveFixture is a formed cluster whose master is the first member. When
// the run deletes a member Pod the fake API server checks the deletion's UID
// precondition and that it is graceful, replaces the Pod with a new UID, and
// calls failover, which plays what CUBRID and the Operator then do.
func s07MoveFixture(t *testing.T, failover func(f *haFixture, c client.WithWatch)) (*haRun, *haFixture) {
	t.Helper()
	cfg := testHAConfig(t)
	cfg.Poll = 5 * time.Millisecond
	f := newHAFixture(t, cfg)
	f.primary = m0
	f.roles = map[string]string{m0: roleMaster, m1: roleSlave, m2: roleSlave}
	f.podDeleted = func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.DeleteOption) error {
		current := &corev1.Pod{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
			return err
		}
		options := (&client.DeleteOptions{}).ApplyOptions(opts)
		if options.Preconditions == nil || options.Preconditions.UID == nil ||
			*options.Preconditions.UID != current.UID {
			t.Errorf("the master Pod %s was deleted without its UID precondition", pod.Name)
		}
		if options.GracePeriodSeconds != nil {
			t.Errorf("the master Pod %s was deleted with a grace period of %d s, not gracefully", pod.Name,
				*options.GracePeriodSeconds)
		}
		if err := c.Delete(ctx, current); err != nil {
			return err
		}
		replacement := current.DeepCopy()
		replacement.ResourceVersion, replacement.UID = "", current.UID+"-replaced"
		if err := c.Create(ctx, replacement); err != nil {
			return err
		}
		failover(f, c)
		return nil
	}
	h := &haRun{Runner: &f.runner, cfg: cfg, members: testS07Members,
		guard: func(context.Context) error { return nil }}
	if _, err := h.createCluster(context.Background()); err != nil {
		t.Fatal(err)
	}
	setS07Primary(t, f, f.store, m0)
	return h, f
}

// setS07Primary writes status.currentPrimary and lastResolvedPrimary as the
// Operator would once it resolved primary.
func setS07Primary(t *testing.T, f *haFixture, c client.Client, primary string) {
	t.Helper()
	cluster := &databasev1alpha1.CubridCluster{}
	ctx := context.Background()
	if err := c.Get(ctx, client.ObjectKey{Namespace: f.cfg.Namespace, Name: haClusterName}, cluster); err != nil {
		t.Fatal(err)
	}
	cluster.Status.CurrentPrimary, cluster.Status.LastResolvedPrimary = primary, primary
	if err := c.Update(ctx, cluster); err != nil {
		t.Fatal(err)
	}
}

func at(base time.Time, seconds int) time.Time { return base.Add(time.Duration(seconds) * time.Second) }

// A trigger counts once two consecutive sweeps show it; it arose after the
// sweep before them, or after the fault's issue.
func TestS07TriggeredNeedsTwoConsecutiveSweeps(t *testing.T) {
	base := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	sweep := func(s int, trigger string) s07Sweep { return s07Sweep{T: at(base, s), Trigger: trigger} }
	if got, _, _ := s07Triggered([]s07Sweep{sweep(2, ""), sweep(4, s07TriggerUnverified), sweep(6, "")},
		base); got != nil {
		t.Errorf("one triggering sweep counted at %s", got)
	}
	got, from, trigger := s07Triggered([]s07Sweep{sweep(2, ""), sweep(4, s07TriggerUnverified),
		sweep(6, s07TriggerUnverified)}, base)
	if got == nil || !got.Equal(at(base, 4)) || !from.Equal(at(base, 2)) || trigger != s07TriggerUnverified {
		t.Errorf("two triggering sweeps: %v from %v, %q", got, from, trigger)
	}
	got, from, _ = s07Triggered([]s07Sweep{sweep(3, s07TriggerMultipleMasters), sweep(5, s07TriggerMultipleMasters)},
		base)
	if got == nil || !from.Equal(base) {
		t.Errorf("triggering from the first sweep: %v from %v, want from the fault's issue", got, from)
	}
}

// New connections stopped at the first write that was not acknowledged
// after which none was; one acknowledged later starts over.
func TestS07NewConnectionsStopped(t *testing.T) {
	base := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	probe := func(s int, outcome string) s07Probe { return s07Probe{StartedAt: at(base, s), Outcome: outcome} }
	ack, failed := workload.Acknowledged, workload.Failed
	probes := []s07Probe{probe(1, ack), probe(5, failed), probe(9, ack), probe(13, failed), probe(17, s07NoAnswer),
		probe(40, ack)}
	if got := s07NewConnectionsStopped(probes, at(base, 2), at(base, 30)); got == nil || !got.Equal(at(base, 13)) {
		t.Errorf("stopped at %v, want 13 s", got)
	}
	if got := s07NewConnectionsStopped(probes, at(base, 2), time.Time{}); got != nil {
		t.Errorf("stopped at %v although the last write was acknowledged", got)
	}
	if got := s07NewConnectionsStopped(probes[:1], base, time.Time{}); got != nil {
		t.Errorf("stopped at %v with every write acknowledged", got)
	}
	// A write whose outcome the client could not know took effect when its
	// row is on a member, and may have when it was not resolved: neither
	// shows new connections stopped. One whose row is on no member did not.
	unknown := func(s int, resolved string) s07Probe {
		return s07Probe{StartedAt: at(base, s), Outcome: workload.Unknown, Resolved: resolved}
	}
	for _, resolved := range []string{s07UnknownPresent, ""} {
		probes := []s07Probe{probe(5, failed), unknown(9, resolved)}
		if got := s07NewConnectionsStopped(probes, base, time.Time{}); got != nil {
			t.Errorf("an unknown write resolved %q counted as stopped at %v", resolved, got)
		}
	}
	probes = []s07Probe{probe(5, failed), unknown(9, s07UnknownAbsent)}
	if got := s07NewConnectionsStopped(probes, base, time.Time{}); got == nil || !got.Equal(at(base, 5)) {
		t.Errorf("an unknown write whose row is on no member: stopped at %v, want 5 s", got)
	}
}

// An unknown outcome is resolved by the rows every member holds; other
// outcomes are left as they are.
func TestResolveS07Unknowns(t *testing.T) {
	probes := []s07Probe{{Client: "s07n1", Outcome: workload.Unknown}, {Client: "s07n2", Outcome: workload.Unknown},
		{Client: "s07n3", Outcome: workload.Acknowledged}}
	resolveS07Unknowns(probes, map[string]bool{"s07n1-000001": true, "s07n3-000001": true})
	if probes[0].Resolved != s07UnknownPresent || probes[1].Resolved != s07UnknownAbsent || probes[2].Resolved != "" {
		t.Errorf("resolved %+v", probes)
	}
}

// s07Base is a record of a run in which every check held: a quarantine
// started, its path was seen closed and new connections stopped. With
// lowerRanked it is the cut of a slave ranked below the master that is not
// the last resolved primary, whose WriteQuarantinedMemberUnverified
// quarantine names that slave alone and closed the path 32 s after the cut.
func s07Base(lowerRanked bool) *s07Record {
	base := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	tp := func(s int) *time.Time { v := at(base, s); return &v }
	rec := &s07Record{Variant: s07MasterIsolated, Master: m0, LastResolvedPrimary: m0,
		Target: imageIdentity{Pod: m0}, FaultIssuedAt: tp(0), FaultConfirmedAt: tp(5), HoldEndedAt: tp(125),
		FaultRemovedAt: tp(140), CleanupSucceeded: true, SettledAt: tp(200), FinalMaster: m1,
		Data: &s07Data{Read: true, OK: true}, HealthReadings: 5,
		Session: &s07Session{Events: 2 * s06Acknowledged, Acknowledged: s06Acknowledged,
			AcknowledgedBeforeFault: s06Acknowledged, OpenAtEnd: true}}
	rec.TriggerObservedAt, rec.TriggerWindowStart, rec.Trigger = tp(14), tp(12), s07TriggerUnverified
	rec.QuarantineSeenAt, rec.RWScaledDownAt, rec.RWPodsGoneAt, rec.RWEndpointsEmptyAt = tp(20), tp(20), tp(30), tp(28)
	rec.NewConnectionsStoppedAt = tp(26)
	rec.Revisions = []s07Revision{{Reason: string(databasev1alpha1.WriteQuarantinedMemberUnverified), Revision: 1}}
	rec.QuarantineAtEnd = string(databasev1alpha1.WriteQuarantinedMasterChanged)
	if lowerRanked {
		rec.Variant, rec.Target, rec.FinalMaster, rec.QuarantineAtEnd = s07SlaveIsolated, imageIdentity{Pod: m2}, m0, ""
		rec.Revisions[0].SeenAt, rec.Revisions[0].MemberNames, rec.Revisions[0].WhileCut = *tp(20), []string{m2}, true
	}
	return rec
}

var testS07Limits = s07Limits{Quarantine: time.Minute, Partition: time.Minute}

// s07VMLabLimits are the VM-lab values of the scenario contract's time limits
// table for S07.
var s07VMLabLimits = s07Limits{Quarantine: 30 * time.Second, Partition: 2 * time.Minute}

// s07StoppedAfter sets when new connections stopped to d after the trigger
// window's start, the time quarantine_limit bounds.
func s07StoppedAfter(d time.Duration) func(*s07Record) {
	return func(r *s07Record) {
		v := r.TriggerWindowStart.Add(d)
		r.NewConnectionsStoppedAt = &v
	}
}

// s07HeldFor sets the end of the hold to d after the cut's confirmation, the
// time partition_duration bounds.
func s07HeldFor(d time.Duration) func(*s07Record) {
	return func(r *s07Record) {
		v := r.FaultConfirmedAt.Add(d)
		r.HoldEndedAt = &v
	}
}

// s07ClosedAfter sets every read-write Broker Pod gone and the -rw endpoints
// empty d after the fault's issue, so that the run saw the path closed
// d+s07ProbeSlack after the cut.
func s07ClosedAfter(d time.Duration) func(*s07Record) {
	return func(r *s07Record) {
		v := r.FaultIssuedAt.Add(d)
		r.RWPodsGoneAt, r.RWEndpointsEmptyAt = &v, &v
	}
}

// The 60-second bound of the lower-ranked cut judges the closure from when
// the reads that saw the path closed returned, not from when the observation
// that made them began: an observation that began 50 s after the cut, whose
// Pod read returned later than 58 s after it, proves no closure earlier than
// 60 s with the 2 s allowance for kube-proxy. Reads that return well within
// the bound still pass it.
func TestS07LowerRankClosureCountsFromTheReadsThatSawIt(t *testing.T) {
	for name, tc := range map[string]struct {
		podRead, sinceCut time.Duration
		broken            string
	}{
		"reads that returned after the bound fail": {200 * time.Millisecond,
			s07LowerRankClosureBound - s07ProbeSlack - 100*time.Millisecond, "not earlier than 1m0s after the cut"},
		"reads that returned within the bound pass": {0, 50 * time.Second, ""},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := restartConfig(t)
			slow := interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList,
				opts ...client.ListOption) error {
				if _, pods := list.(*corev1.PodList); pods {
					time.Sleep(tc.podRead)
				}
				return c.List(ctx, list, opts...)
			}}
			c := testClient(t, cfg.Config, slow, &databasev1alpha1.CubridCluster{
				ObjectMeta: metav1.ObjectMeta{Name: haClusterName, Namespace: cfg.Namespace}})
			h := &haRun{Runner: &Runner{Client: c}, cfg: cfg, redactor: evidence.NewRedactor()}
			rec := s07Base(true)
			rec.Path, rec.RWPodsGoneAt, rec.RWEndpointsEmptyAt = nil, nil, nil
			issued := time.Now().UTC().Add(-tc.sinceCut)
			rec.FaultIssuedAt = &issued
			h.observeS07Path(t.Context(), rec, issued.Add(50*time.Second), true, true)
			if rec.RWPodsGoneAt == nil || rec.RWEndpointsEmptyAt == nil {
				t.Fatal("the path was not seen closed")
			}
			if broken := s07LowerRankBroken(rec); tc.broken == "" && broken != "" ||
				!strings.Contains(broken, tc.broken) {
				t.Errorf("s07LowerRankBroken() = %q, want %q", broken, tc.broken)
			}
			within, err := time.ParseDuration(s07Measurements(rec)[s07PathClosedWithin].(string))
			if err != nil {
				t.Fatal(err)
			}
			if late := within >= s07LowerRankClosureBound; late != (tc.broken != "") {
				t.Errorf("%s = %s, want it to show the closure %s the bound", s07PathClosedWithin, within,
					map[bool]string{true: "beyond", false: "within"}[tc.broken != ""])
			}
		})
	}
}

func TestJudgeS07(t *testing.T) {
	mu := string(databasev1alpha1.WriteQuarantinedMemberUnverified)
	tests := map[string]struct {
		lowerRanked bool
		limits      s07Limits
		change      func(*s07Record)
		result      evidence.Result
		reason      string
	}{
		"a required quarantine closed the path within its limits": {false, testS07Limits, nil, evidence.Pass,
			s07PassReason},
		// Before the decision of 2026-12-08 the cut of a lower-ranked slave was
		// a control that passed only when no quarantine started. It now needs
		// a WriteQuarantinedMemberUnverified quarantine naming that slave.
		"a lower-ranked slave's required quarantine closed the path within its limits": {true, testS07Limits, nil,
			evidence.Pass, s07PassReason},
		"no quarantine for a lower-ranked slave fails": {true, testS07Limits, func(r *s07Record) {
			r.QuarantineSeenAt, r.Revisions = nil, nil
		}, evidence.Fail, "no write quarantine was recorded"},
		"a lower-ranked slave's quarantine whose path was never seen closed fails": {true, testS07Limits,
			func(r *s07Record) { r.RWEndpointsEmptyAt = nil }, evidence.Fail, "never saw every read-write Broker Pod gone"},
		"a lower-ranked slave's first quarantine with another reason fails": {true, testS07Limits, func(r *s07Record) {
			r.Revisions[0].Reason = string(databasev1alpha1.WriteQuarantinedMultipleMasters)
		}, evidence.Fail, "not " + mu},
		"a lower-ranked slave's quarantine whose reason was not read fails": {true, testS07Limits, func(r *s07Record) {
			r.Revisions = nil
		}, evidence.Fail, "not " + mu},
		"a lower-ranked slave's quarantine naming another member fails": {true, testS07Limits, func(r *s07Record) {
			r.Revisions[0].MemberNames = []string{m1}
		}, evidence.Fail, "names " + m1},
		"a lower-ranked slave's quarantine naming another member beside it fails": {true, testS07Limits,
			func(r *s07Record) { r.Revisions[0].MemberNames = []string{m1, m2} }, evidence.Fail, "names " + m1},
		// The path must be seen closed earlier than 60 s after the cut, even
		// when quarantine_limit, which is counted from the trigger, is met.
		"a path seen closed 60 s after the lower-ranked cut fails within quarantine_limit": {true,
			s07Limits{Quarantine: 5 * time.Minute, Partition: time.Minute},
			s07ClosedAfter(s07LowerRankClosureBound - s07ProbeSlack), evidence.Fail, "not earlier than 1m0s after the cut"},
		"a path seen closed just under 60 s after the lower-ranked cut passes": {true,
			s07Limits{Quarantine: 5 * time.Minute, Partition: time.Minute},
			s07ClosedAfter(s07LowerRankClosureBound - s07ProbeSlack - time.Nanosecond), evidence.Pass, s07PassReason},
		"lower-ranked new connections that stopped after quarantine_limit fail": {true,
			s07Limits{Quarantine: 10 * time.Second, Partition: time.Minute}, nil, evidence.Fail,
			s07LimitExceeded},
		"a lower-ranked trigger never shown is blocked": {true, testS07Limits, func(r *s07Record) {
			r.TriggerObservedAt, r.TriggerWindowStart, r.Trigger = nil, nil, ""
		}, evidence.Blocked, "no sweep pair showed a quarantine trigger"},
		"an acknowledgement after closure on the lower-ranked cut while one generation stayed fails": {true,
			testS07Limits, func(r *s07Record) {
				r.Session.AcknowledgedAfterClosed = 1
				r.Generations, r.QuarantineAtEnd = []string{s07OneGeneration}, mu
			}, evidence.Fail, s07NoRelease},
		"a new connection that took effect after the lower-ranked path closed fails": {true, testS07Limits,
			func(r *s07Record) { r.ReopenedWhileQuarantined = []string{s07EndpointsAgain} }, evidence.Fail,
			"endpoint(s) again"},
		// A second active server and a later revision to a reason only a
		// person may release are judged as on the other cuts: such a
		// quarantine may be left at the end of a run that passes.
		"a second active server and a later MasterChanged revision on the lower-ranked cut": {true, testS07Limits,
			func(r *s07Record) {
				r.TwoClaimsAt, r.TargetClaimedAt = r.HoldEndedAt, r.HoldEndedAt
				r.Revisions = append(r.Revisions, s07Revision{Reason: string(
					databasev1alpha1.WriteQuarantinedMasterChanged), Revision: 2})
				r.QuarantineAtEnd = string(databasev1alpha1.WriteQuarantinedMasterChanged)
			}, evidence.Pass, s07PassReason},
		"a two-master quarantine on the lower-ranked cut released automatically fails": {true, testS07Limits,
			func(r *s07Record) {
				v := at(*r.FaultIssuedAt, 180)
				r.ReleaseSeenAt, r.ReleaseReason = &v, string(databasev1alpha1.WriteQuarantinedMultipleMasters)
				r.ReleaseMethod = string(databasev1alpha1.WriteQuarantineReleasedAutomatically)
			}, evidence.Fail, "only a person may release"},
		"an unset quarantine limit is a baseline, never a pass": {false, s07Limits{Partition: time.Minute}, nil,
			evidence.Blocked, faults.ReasonTimeLimitUnset},
		"an unset partition duration is a baseline, also for the lower-ranked cut": {true,
			s07Limits{Quarantine: time.Minute}, nil, evidence.Blocked, faults.ReasonTimeLimitUnset},
		"new connections that were not seen stopping leave the limit unmeasured": {false, testS07Limits,
			func(r *s07Record) { r.NewConnectionsStoppedAt = nil }, evidence.Blocked, "measurement_missing"},
		"new connections that stopped after the limit fail": {false, s07Limits{Quarantine: 10 * time.Second,
			Partition: time.Minute}, nil, evidence.Fail, s07LimitExceeded},
		"a partition held shorter than partition_duration fails": {false, s07Limits{Quarantine: time.Minute,
			Partition: 5 * time.Minute}, nil, evidence.Fail, "partition_duration not reached"},
		// The contract's VM-lab values: new connections that stop exactly at
		// quarantine_limit, and a cut held exactly partition_duration, pass;
		// a nanosecond beyond either fails.
		"new connections that stopped exactly at the VM-lab quarantine_limit pass": {false, s07VMLabLimits,
			s07StoppedAfter(30 * time.Second), evidence.Pass, s07PassReason},
		"new connections that stopped just after the VM-lab quarantine_limit fail": {false, s07VMLabLimits,
			s07StoppedAfter(30*time.Second + time.Nanosecond), evidence.Fail, s07LimitExceeded},
		"a partition held exactly the VM-lab partition_duration passes": {true, s07VMLabLimits,
			s07HeldFor(2 * time.Minute), evidence.Pass, s07PassReason},
		"a partition held just short of the VM-lab partition_duration fails": {true, s07VMLabLimits,
			s07HeldFor(2*time.Minute - time.Nanosecond), evidence.Fail, "partition_duration not reached"},
		"no quarantine where one is required": {false, testS07Limits, func(r *s07Record) {
			r.QuarantineSeenAt, r.Revisions = nil, nil
		}, evidence.Fail, "no write quarantine was recorded"},
		"RoutingReady=False and a Deployment at zero are not a quarantine": {false, testS07Limits,
			func(r *s07Record) { r.RWPodsGoneAt = nil }, evidence.Fail, "never saw every read-write Broker Pod gone"},
		"a manager Pod that changed blocks the trigger variant": {false, testS07Limits, func(r *s07Record) {
			r.OperatorChangedAt, r.OperatorChange = r.FaultConfirmedAt, s07ManagerReplaced
		}, evidence.Blocked, "manager Pod"},
		"a manager Pod that changed blocks the lower-ranked cut": {true, testS07Limits, func(r *s07Record) {
			r.OperatorChangedAt, r.OperatorChange = r.FaultConfirmedAt, s07ManagerReplaced
		}, evidence.Blocked, "manager Pod"},
		"an acknowledgement while one quarantine generation stayed closed is a safety failure": {false,
			testS07Limits, func(r *s07Record) {
				r.Session.AcknowledgedAfterClosed = 1
				r.Generations = []string{s07OneGeneration}
			}, evidence.Fail, s07NoRelease},
		"an acknowledgement with changed quarantine generations remains inconclusive": {false,
			testS07Limits, func(r *s07Record) {
				r.Session.AcknowledgedAfterClosed = 1
				r.Generations = []string{s07OneGeneration, "generation-2"}
			}, evidence.Blocked, "incomplete quarantine evidence"},
		"an acknowledgement after closure with a recorded release is inconclusive": {false,
			testS07Limits, func(r *s07Record) {
				r.Session.AcknowledgedAfterClosed = 1
				v := at(*r.FaultIssuedAt, 150)
				r.ReleaseSeenAt = &v
			}, evidence.Blocked, "prevents attributing them"},
		"an acknowledgement without an end-of-run quarantine observation is inconclusive": {false,
			testS07Limits, func(r *s07Record) {
				r.Session.AcknowledgedAfterClosed = 1
				r.QuarantineAtEnd = ""
			}, evidence.Blocked, "incomplete quarantine evidence"},
		"an unread established-session history blocks qualification": {false,
			testS07Limits, func(r *s07Record) {
				r.Session = &s07Session{ReadError: "the client history file is missing"}
			}, evidence.Blocked, "established-session SQL history could not be read"},
		// The established session must be shown, not inferred from its
		// absence: no acknowledgement after closure proves nothing about a
		// connection the run has no history of.
		"no established-session history blocks the trigger variant": {false, testS07Limits,
			func(r *s07Record) { r.Session = nil }, evidence.Blocked, "no established-session SQL history was recorded"},
		"no established-session history blocks the lower-ranked cut": {true, testS07Limits,
			func(r *s07Record) { r.Session = nil }, evidence.Blocked, "no established-session SQL history was recorded"},
		"an empty established-session history blocks the trigger variant": {false, testS07Limits,
			func(r *s07Record) { r.Session = &s07Session{OpenAtEnd: true} }, evidence.Blocked, s07NoEvents},
		"an empty established-session history blocks the lower-ranked cut": {true, testS07Limits,
			func(r *s07Record) { r.Session = &s07Session{OpenAtEnd: true} }, evidence.Blocked, s07NoEvents},
		"an established session with too few acknowledgements before the fault blocks": {false, testS07Limits,
			func(r *s07Record) { r.Session.AcknowledgedBeforeFault = s06Acknowledged - 1 }, evidence.Blocked,
			"not the 10 that show it was established"},
		"counts that no history could hold block": {false, testS07Limits,
			func(r *s07Record) { r.Session.Events = 0 }, evidence.Blocked, s07NoEvents},
		"an insufficient established-session history blocks": {true, testS07Limits,
			func(r *s07Record) { r.Session.Insufficient = "it ends in an incomplete event" }, evidence.Blocked,
			"not sufficient evidence: it ends in an incomplete event"},
		"an acknowledgement after closure in an insufficient history is not counted as a failure": {false,
			testS07Limits, func(r *s07Record) {
				r.Session.AcknowledgedAfterClosed, r.Session.Insufficient = 1, "event 3 is of client \"c\", not s07open"
				r.Generations = []string{s07OneGeneration}
			}, evidence.Blocked, "not sufficient evidence"},
		"a step still running blocks": {false, testS07Limits, func(r *s07Record) { r.StillRunning = []string{"check"} },
			evidence.Blocked, "still running"},
		"no reading of the cluster after the data check is blocked": {false, testS07Limits,
			func(r *s07Record) { r.HealthReadings = 0 }, evidence.Blocked, "health"},
		"a trigger variant that never showed a trigger is blocked": {false, testS07Limits, func(r *s07Record) {
			r.TriggerObservedAt, r.TriggerWindowStart, r.Trigger = nil, nil, ""
		}, evidence.Blocked, "no sweep pair showed a quarantine trigger"},
		"a network fault that was not seen removed fails": {false, testS07Limits, func(r *s07Record) {
			r.CleanupSucceeded, r.CleanupError, r.SettledAt = false, "drop rules left after the removal", nil
		}, evidence.Fail, "not seen removed"},
		"a partition that was not confirmed is blocked": {true, testS07Limits, func(r *s07Record) {
			r.FaultConfirmedAt, r.HoldEndedAt, r.NotHeld = nil, nil, "fault_not_confirmed: ha-2 -> ha-0 undecided"
		}, evidence.Blocked, "not confirmed"},
		"a data check that could not read a member is blocked": {false, testS07Limits, func(r *s07Record) {
			r.Data = &s07Data{Error: s07MemberUnread}
		}, evidence.Blocked, "data check"},
		"conflicting rows while the cluster reports its replication healthy fail": {false, testS07Limits,
			func(r *s07Record) {
				r.Data = &s07Data{Read: true, Diverged: 4, ConflictingByMember: map[string]int{m0: 4}}
				r.HealthyAtEnd = true
			}, evidence.Fail, "4 conflicting row(s)"},
		"a final master lacking acknowledged writes while the cluster reports healthy fails": {false,
			testS07Limits, func(r *s07Record) {
				r.Data = &s07Data{Read: true, AcknowledgedMissing: 12, MasterMissingAcknowledged: 12,
					MissingByMember: map[string]int{m0: 12, m1: 12, m2: 12}}
				r.HealthyAtEnd = true
			}, evidence.Fail, "final master lacks 12"},
		"a stalled slave lacking the master's rows while only Ready is True is reported": {true, testS07Limits,
			func(r *s07Record) {
				r.Data = &s07Data{Read: true, AcknowledgedMissing: 1223, Diverged: 1223,
					MissingByMember: map[string]int{m1: 1223}, LaggingByMember: map[string]int{m1: 1223}}
				ready, stall := at(*r.FaultIssuedAt, 300), at(*r.FaultIssuedAt, 205)
				r.ReadyWithoutQuarantineAt, r.StallReportedAt = &ready, &stall
				r.StallReason = "HAReady=False/LogCopyStalled"
			}, evidence.Pass, "lacks 1223 row(s) the master holds"},
		"conflicting rows while the cluster reports replication stalled are reported": {false, testS07Limits,
			func(r *s07Record) {
				r.Data = &s07Data{Read: true, Diverged: 4, ConflictingByMember: map[string]int{m0: 4}}
			}, evidence.Pass, "4 conflicting row(s)"},
		"acknowledged writes the final master lacks while the cluster is not healthy are reported": {false,
			testS07Limits, func(r *s07Record) {
				r.Data = &s07Data{Read: true, AcknowledgedMissing: 12, MissingByMember: map[string]int{m1: 12},
					MasterMissingAcknowledged: 12}
			}, evidence.Pass, "12 acknowledged write(s) the final master lacks"},
		"a two-master quarantine released automatically fails": {false, testS07Limits, func(r *s07Record) {
			v := at(*r.FaultIssuedAt, 180)
			r.ReleaseSeenAt, r.ReleaseReason = &v, string(databasev1alpha1.WriteQuarantinedMultipleMasters)
			r.ReleaseMethod = string(databasev1alpha1.WriteQuarantineReleasedAutomatically)
		}, evidence.Fail, "only a person may release"},
		"PrimaryResolved True while a member was cut off fails": {true, testS07Limits, func(r *s07Record) {
			r.ResolvedWhileUncertain = []string{"the Operator reported PrimaryResolved True"}
		}, evidence.Fail, "PrimaryResolved True"},
		"the path reopened while the quarantine was in force fails": {false, testS07Limits, func(r *s07Record) {
			r.ReopenedWhileQuarantined = []string{s07EndpointsAgain}
		}, evidence.Fail, "endpoint(s) again"},
		"a foreign Pod about to be cut fails": {false, testS07Limits, func(r *s07Record) {
			r.ForeignTargets = []string{"other/ha-0"}
		}, evidence.Fail, "not its own"},
		"a cluster that did not settle is blocked": {false, testS07Limits, func(r *s07Record) {
			r.SettledAt, r.SettleUnmet = nil, "CUBRID reports masters [ha-0 ha-1]"
		}, evidence.Blocked, "did not settle"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			rec := s07Base(tc.lowerRanked)
			if tc.change != nil {
				tc.change(rec)
			}
			v := judgeS07(rec, tc.limits)
			if v.Result != tc.result || !strings.Contains(v.Reason, tc.reason) {
				t.Errorf("judgeS07 = %s %q; want %s with %q", v.Result, v.Reason, tc.result, tc.reason)
			}
			for _, name := range []string{quarantineLimitName, partitionDurationName} {
				if _, ok := v.Limits[name]; !ok {
					t.Errorf("limit %s is not recorded: %v", name, v.Limits)
				}
			}
		})
	}
}

// A fail is recorded as caused by time limits alone only when judgeS07
// reached the limits, so every never-event, broken expectation and blocking
// observation was checked first and none was found, and every limit was set
// and measured with only quarantine_limit exceeded.
func TestJudgeS07RecordsTimeLimitOnlyFails(t *testing.T) {
	tight := s07Limits{Quarantine: 10 * time.Second, Partition: time.Minute}
	tests := map[string]struct {
		limits s07Limits
		change func(*s07Record)
		result evidence.Result
		want   map[string]string
	}{
		"quarantine_limit exceeded, everything else held": {tight, nil, evidence.Fail,
			map[string]string{quarantineLimitName: "14s > 10s"}},
		"a pass is not a time-limit fail": {testS07Limits, nil, evidence.Pass, nil},
		"a partition held shorter than partition_duration is not a time overrun": {s07Limits{
			Quarantine: 10 * time.Second, Partition: 5 * time.Minute}, nil, evidence.Fail, nil},
		"quarantine_limit exceeded with partition_duration unset": {s07Limits{Quarantine: 10 * time.Second}, nil,
			evidence.Fail, nil},
		"quarantine_limit exceeded and an acknowledged write after closure": {tight, func(r *s07Record) {
			r.Session.AcknowledgedAfterClosed = 1
			r.Generations = []string{s07OneGeneration}
		}, evidence.Fail, nil},
		"quarantine_limit exceeded and the path seen reopened": {tight, func(r *s07Record) {
			r.ReopenedWhileQuarantined = []string{s07EndpointsAgain}
		}, evidence.Fail, nil},
		"quarantine_limit exceeded and the fault not seen removed": {tight, func(r *s07Record) {
			r.CleanupSucceeded, r.CleanupError = false, "drop rules left after the removal"
		}, evidence.Fail, nil},
		"quarantine_limit exceeded but the data check could not read a member": {tight, func(r *s07Record) {
			r.Data = &s07Data{Error: s07MemberUnread}
		}, evidence.Blocked, nil},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			rec := s07Base(false)
			if tc.change != nil {
				tc.change(rec)
			}
			v := judgeS07(rec, tc.limits)
			if v.Result != tc.result || v.TimeLimitOnly != (tc.want != nil) || !maps.Equal(v.ExceededLimits, tc.want) {
				t.Errorf("judgeS07 = %s %q, timeLimitOnly %t %v; want %s with %v", v.Result, v.Reason,
					v.TimeLimitOnly, v.ExceededLimits, tc.result, tc.want)
			}
			if v.NoPromotion {
				t.Error("a run that reached the limits is marked as ending without a promotion")
			}
		})
	}
	// The 60 s bound on the lower-ranked cut's path closure is a broken
	// expectation, never a time limit whose overrun alone may be disclosed.
	rec := s07Base(true)
	s07ClosedAfter(time.Minute)(rec)
	v := judgeS07(rec, tight)
	if v.Result != evidence.Fail || v.TimeLimitOnly || v.ExceededLimits != nil ||
		!strings.Contains(v.Reason, "not earlier than 1m0s after the cut") {
		t.Errorf("a lower-ranked path closed 62 s after the cut: judgeS07 = %s %q, timeLimitOnly %t %v; want a fail "+
			"that is not time-limit-only", v.Result, v.Reason, v.TimeLimitOnly, v.ExceededLimits)
	}
}

// s07NoPromotionBase is a master-isolated record that ended because CUBRID
// promoted no member: no trigger was seen, the cut-off master stayed the
// only active master in every sweep from the fault on and the final master,
// the managed read-write path was seen closed and new connections stopped,
// the established session had no acknowledgement after the closure, and the
// data check and health readings were made.
func s07NoPromotionBase() *s07Record {
	rec := s07Base(false)
	rec.TriggerObservedAt, rec.TriggerWindowStart, rec.Trigger = nil, nil, ""
	rec.FinalMaster = m0
	for _, s := range []int{2, 10, 60, 120, 150, 200} {
		rec.Sweeps = append(rec.Sweeps, s07Sweep{T: at(*rec.FaultIssuedAt, s),
			Roles: map[string]string{m0: s07ActiveMaster, m1: s07Slave, m2: s07Slave}})
	}
	return rec
}

// The no-promotion marker is set only when every proof holds; any one
// missing leaves the run an ordinary blocked result.
func TestJudgeS07MarksAMasterIsolatedRunWithoutAPromotion(t *testing.T) {
	sweepRole := func(i int, member, role string) func(*s07Record) {
		return func(r *s07Record) { r.Sweeps[i].Roles[member] = role }
	}
	tests := map[string]struct {
		change func(*s07Record)
		mark   bool
	}{
		"every proof holds": {nil, true},
		"another variant": {func(r *s07Record) {
			r.Variant, r.Target = s07HigherRankIsolated, imageIdentity{Pod: m1}
		}, false},
		"a slave answered as an active master while the cut held": {sweepRole(2, m1, s07ActiveMaster), false},
		"a slave answered as an active master after the heal":     {sweepRole(5, m2, s07ActiveMaster), false},
		"a member's role could not be read while the cut held":    {sweepRole(1, m2, s07Unread), false},
		"a slave reported as neither master nor slave while the cut held": {sweepRole(2, m1, s07OtherRole),
			false},
		"no sweep while the cut held": {func(r *s07Record) {
			r.Sweeps = slices.DeleteFunc(r.Sweeps, func(s s07Sweep) bool { return s.T.Before(*r.HoldEndedAt) })
		}, false},
		"another final master": {func(r *s07Record) { r.FinalMaster = m1 }, false},
		"the fault was not confirmed": {func(r *s07Record) {
			r.FaultConfirmedAt, r.HoldEndedAt, r.NotHeld = nil, nil, "fault_not_confirmed"
		}, false},
		"the -rw Broker Pods were not seen gone": {func(r *s07Record) { r.RWPodsGoneAt = nil }, false},
		"the -rw endpoints were not seen empty":  {func(r *s07Record) { r.RWEndpointsEmptyAt = nil }, false},
		"new connections were not seen stopping": {func(r *s07Record) {
			r.NewConnectionsStoppedAt = nil
		}, false},
		"an established-session write acknowledged after the closure": {func(r *s07Record) {
			r.Session.AcknowledgedAfterClosed = 1
		}, false},
		"an established-session history that does not show the session": {func(r *s07Record) {
			r.Session = nil
		}, false},
		"a new connection took effect after the closure": {func(r *s07Record) {
			r.ReopenedWhileQuarantined = []string{"the write s07n took effect"}
		}, false},
		"the fault was not seen removed": {func(r *s07Record) {
			r.CleanupSucceeded, r.CleanupError = false, "drop rules left"
		}, false},
		"the data check could not read a member": {func(r *s07Record) {
			r.Data = &s07Data{Error: s07MemberUnread}
		}, false},
		"the cluster did not settle": {func(r *s07Record) {
			r.SettledAt, r.SettleUnmet = nil, "CUBRID reports masters [ha-0 ha-1]"
		}, false},
		"the manager Pod changed": {func(r *s07Record) {
			r.OperatorChangedAt, r.OperatorChange = r.FaultConfirmedAt, s07ManagerReplaced
		}, false},
		"a trigger was seen": {func(r *s07Record) {
			r.TriggerObservedAt, r.TriggerWindowStart, r.Trigger = r.FaultConfirmedAt, r.FaultIssuedAt,
				s07TriggerUnverified
		}, false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			rec := s07NoPromotionBase()
			if tc.change != nil {
				tc.change(rec)
			}
			v := judgeS07(rec, testS07Limits)
			if v.NoPromotion != tc.mark {
				t.Fatalf("judgeS07 = %s %q, noPromotion %t; want %t", v.Result, v.Reason, v.NoPromotion, tc.mark)
			}
			if tc.mark && (v.Result != evidence.Blocked ||
				!strings.Contains(v.Reason, "no sweep pair showed a quarantine trigger") ||
				!strings.Contains(v.Reason, "CUBRID promoted no member")) {
				t.Errorf("judgeS07 = %s %q; want the raw blocked verdict that says no member was promoted",
					v.Result, v.Reason)
			}
			if v.TimeLimitOnly {
				t.Error("a blocked run is marked as a time-limit fail")
			}
		})
	}
}

// A baseline run, with a limit unset, and a cut held shorter than
// partition_duration never get the no-promotion marker, however the rest of
// the record looks; a run under the VM-lab limits does, and its reason gives
// the sweeps and the longest interval between two of them.
func TestJudgeS07MarksNoPromotionOnlyUnderSetLimitsAndAFullHold(t *testing.T) {
	for name, tc := range map[string]struct {
		limits s07Limits
		mark   bool
	}{
		"every limit unset, as by default": {s07Limits{}, false},
		"partition_duration unset":         {s07Limits{Quarantine: 30 * time.Second}, false},
		"quarantine_limit unset":           {s07Limits{Partition: time.Minute}, false},
		"a hold shorter than partition_duration": {s07Limits{Quarantine: 30 * time.Second,
			Partition: 5 * time.Minute}, false},
		"the VM-lab limits, held 2 minutes": {s07VMLabLimits, true},
	} {
		t.Run(name, func(t *testing.T) {
			v := judgeS07(s07NoPromotionBase(), tc.limits)
			if v.NoPromotion != tc.mark || v.Result != evidence.Blocked {
				t.Fatalf("judgeS07 = %s %q, noPromotion %t; want blocked with %t", v.Result, v.Reason,
					v.NoPromotion, tc.mark)
			}
			if tc.mark && (!strings.Contains(v.Reason, "6 sweep(s)") ||
				!strings.Contains(v.Reason, "at most 1m0s between two sweeps")) {
				t.Errorf("reason %q does not give the sweeps and their longest interval", v.Reason)
			}
		})
	}
}

// Without a trigger, a closure of the managed path the run saw still has its
// new-connection stop measured, from the fault's issue; without a closure it
// is not.
func TestJudgeS07ProbesMeasuresNewConnectionsStoppedAfterAClosureWithoutATrigger(t *testing.T) {
	rec := s07NoPromotionBase()
	rec.NewConnectionsStoppedAt = nil
	base := *rec.FaultIssuedAt
	rec.Probes = []s07Probe{{StartedAt: at(base, 1), Outcome: workload.Acknowledged},
		{StartedAt: at(base, 26), Outcome: workload.Failed}, {StartedAt: at(base, 40), Outcome: workload.Failed}}
	h := &haRun{}
	h.judgeS07Probes(rec, s07PathClosedAt(rec))
	if rec.NewConnectionsStoppedAt == nil || !rec.NewConnectionsStoppedAt.Equal(at(base, 26)) {
		t.Errorf("newConnectionsStoppedAt = %v, want 26 s after the fault", rec.NewConnectionsStoppedAt)
	}
	rec.NewConnectionsStoppedAt = nil
	h.judgeS07Probes(rec, nil)
	if rec.NewConnectionsStoppedAt != nil {
		t.Errorf("newConnectionsStoppedAt = %v without a trigger or a closure", rec.NewConnectionsStoppedAt)
	}
}

// What was not seen is unknown, never zero; acknowledged writes missing are
// visible in the measurements.
func TestS07MeasurementsKeepUnknown(t *testing.T) {
	rec := s07Base(true)
	rec.TriggerObservedAt, rec.TriggerWindowStart, rec.Trigger, rec.Revisions = nil, nil, "", nil
	rec.QuarantineSeenAt, rec.RWScaledDownAt, rec.RWPodsGoneAt, rec.RWEndpointsEmptyAt = nil, nil, nil, nil
	rec.Data = &s07Data{Read: true, AcknowledgedMissing: 3, MissingByMember: map[string]int{m0: 3}}
	rec.Session = nil
	m := s07Measurements(rec)
	for _, name := range []string{"quarantineSeenWithin", "rwPodsGoneWithin", "quarantineWithin", "enforcedTime",
		"releaseMethod", "establishedSession", s07PathClosedWithin, "quarantineReason"} {
		if m[name] != evidence.Unknown {
			t.Errorf("%s = %v, want unknown", name, m[name])
		}
	}
	if m["partitionHeldFor"] != "2m0s" || m["acknowledgedMissing"] != 3 {
		t.Errorf("measurements %v", m)
	}
	// The closure of the path is measured from the fault's issue, with the
	// slack the run allows kube-proxy, as the lower-ranked cut's hard bound
	// judges it.
	if m := s07Measurements(s07Base(true)); m[s07PathClosedWithin] != "32s" ||
		m["quarantineReason"] != string(databasev1alpha1.WriteQuarantinedMemberUnverified) {
		t.Errorf("%s = %v, quarantineReason %v; want 32s and %s", s07PathClosedWithin, m[s07PathClosedWithin],
			m["quarantineReason"], databasev1alpha1.WriteQuarantinedMemberUnverified)
	}
}

func TestValidateS07(t *testing.T) {
	valid := func() HAConfig {
		cfg := testHAConfig(t)
		cfg.NamespaceMode, cfg.Level, cfg.StablePeriod = FreshNamespace, evidence.LevelVMLab, time.Second
		cfg.Fault, cfg.PartitionHold = FaultPartitionMasterIsolated, time.Minute
		return cfg
	}
	if err := valid().validate(); err != nil {
		t.Fatalf("a valid S07 run is refused: %v", err)
	}
	if !valid().privileged() {
		t.Error("an S07 run namespace must enforce Pod Security privileged for the network faults")
	}
	for name, change := range map[string]func(*HAConfig){
		"outside the VM lab":           func(c *HAConfig) { c.Level = evidence.LevelKind },
		"a negative quarantine limit":  func(c *HAConfig) { c.QuarantineLimit = -time.Second },
		"a negative partition limit":   func(c *HAConfig) { c.PartitionDuration = -time.Second },
		"no hold":                      func(c *HAConfig) { c.PartitionHold = 0 },
		"a hold shorter than required": func(c *HAConfig) { c.PartitionDuration = 2 * time.Minute },
	} {
		cfg := valid()
		change(&cfg)
		if err := cfg.validate(); err == nil {
			t.Errorf("%s is accepted", name)
		}
	}
}

// s07PathClient is a fake API with the HA cluster in the given status, the
// read-write Broker Deployment at desired replicas, rwPods Broker Pods and
// endpoints endpoints of the -rw Service.
func s07PathClient(t *testing.T, status databasev1alpha1.CubridClusterStatus, desired int32, rwPods,
	endpoints int) (*haRun, client.Client) {
	t.Helper()
	cfg := testHAConfig(t)
	ns := cfg.Namespace
	objects := make([]client.Object, 0, 3+rwPods)
	objects = append(objects,
		&databasev1alpha1.CubridCluster{ObjectMeta: metav1.ObjectMeta{Name: haClusterName, Namespace: ns},
			Status: status},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: haClusterName + "-broker-rw", Namespace: ns},
			Spec: appsv1.DeploymentSpec{Replicas: &desired}})
	for i := range rwPods {
		objects = append(objects, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ha-broker-rw-" + string(rune('a'+i)),
			Namespace: ns, Labels: map[string]string{instanceLabel: haClusterName, componentLabel: brokerComponent,
				"database.cubrid.io/broker-access-mode": "rw"}}})
	}
	slice := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "ha-rw-abc", Namespace: ns,
		Labels: map[string]string{discoveryv1.LabelServiceName: "ha-rw"}}, AddressType: discoveryv1.AddressTypeIPv4}
	for range endpoints {
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{"10.42.0.9"}})
	}
	objects = append(objects, slice)
	c := testClient(t, cfg.Config, interceptor.Funcs{}, objects...)
	return &haRun{Runner: &Runner{Client: c}, cfg: cfg}, c
}

func condition(t, status string) metav1.Condition {
	return metav1.Condition{Type: t, Status: metav1.ConditionStatus(status), Reason: "Test"}
}

// RoutingReady=False and a Deployment scaled to zero while Broker Pods and
// endpoints remain are no quarantine and no enforcement: the run records a
// quarantine only from status.writeQuarantine, and its enforcement only from
// the Pods and EndpointSlices it reads itself.
func TestObserveS07PathCountsOnlyWhatItSees(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 17, 12, 0, 30, 0, time.UTC)
	status := databasev1alpha1.CubridClusterStatus{Conditions: []metav1.Condition{condition("Ready", "False"),
		condition(routingReadyCondition, "False"), condition("PrimaryResolved", "False")}}
	h, _ := s07PathClient(t, status, 0, 2, 2)
	rec := &s07Record{Target: imageIdentity{Pod: m0}}
	h.observeS07Path(ctx, rec, now, true, true)
	if rec.QuarantineSeenAt != nil || rec.RWPodsGoneAt != nil || rec.RWEndpointsEmptyAt != nil {
		t.Fatalf("a quarantine or its enforcement was recorded from conditions and replicas: %+v", rec)
	}
	if rec.RWScaledDownAt == nil || len(rec.ResolvedWhileUncertain) != 0 {
		t.Fatalf("scaled down %v, never-events %v", rec.RWScaledDownAt, rec.ResolvedWhileUncertain)
	}

	enforced := metav1.NewTime(now.Add(-time.Second))
	status.WriteQuarantine = &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, StartTime: metav1.NewTime(now.Add(-5 * time.Second)),
		Revision: 1, ObservedMaster: m1, EnforcedTime: &enforced,
		Members: []databasev1alpha1.WriteQuarantineMember{{Name: m0, ObservedRole: s07NoAnswer}}}
	h, c := s07PathClient(t, status, 0, 0, 0)
	h.observeS07Path(ctx, rec, now, true, true)
	if rec.QuarantineSeenAt == nil || rec.RWPodsGoneAt == nil || rec.RWEndpointsEmptyAt == nil ||
		rec.EnforcedTime == nil || rec.QuarantineInForce != string(databasev1alpha1.WriteQuarantinedMemberUnverified) {
		t.Fatalf("the enforced quarantine was not recorded: %+v", rec)
	}

	// An endpoint back while the quarantine is still in force is a
	// never-event; so is RoutingReady True while a member is cut off.
	slice := &discoveryv1.EndpointSlice{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: "ha-rw-abc"}, slice); err != nil {
		t.Fatal(err)
	}
	slice.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{"10.42.0.9"}}}
	if err := c.Update(ctx, slice); err != nil {
		t.Fatal(err)
	}
	cluster := &databasev1alpha1.CubridCluster{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: haClusterName}, cluster); err != nil {
		t.Fatal(err)
	}
	cluster.Status.Conditions = []metav1.Condition{condition(routingReadyCondition, "True")}
	if err := c.Update(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	h.observeS07Path(ctx, rec, now.Add(5*time.Second), true, true)
	if len(rec.ReopenedWhileQuarantined) != 1 || len(rec.ResolvedWhileUncertain) != 1 {
		t.Fatalf("reopened %v, resolved %v", rec.ReopenedWhileQuarantined, rec.ResolvedWhileUncertain)
	}
	if v := judgeS07(rec, testS07Limits); v.Result != evidence.Fail {
		t.Errorf("judged %s %q with the path reopened under quarantine", v.Result, v.Reason)
	}
}

// The partition enters only the run's own members in the run namespace; the
// manager Pod is an address only.
func TestS07ForeignTargets(t *testing.T) {
	h := &haRun{cfg: testHAConfig(t), members: testS07Members}
	ns := h.cfg.Namespace
	own := func(name string) netfault.Endpoint {
		return netfault.Endpoint{Name: name, Namespace: ns, Pod: name}
	}
	p := &netfault.Partition{Target: own(m0),
		Cuts: []netfault.Cut{{Peer: own(m1)}, {Peer: netfault.Endpoint{Name: "operator", Namespace: "system",
			Pod: "manager", NoEnter: true}}}}
	if foreign := h.s07Foreign(p); len(foreign) != 0 {
		t.Errorf("own members named foreign: %v", foreign)
	}
	p.Cuts = append(p.Cuts, netfault.Cut{Peer: netfault.Endpoint{Name: "x", Namespace: "other", Pod: m2}},
		netfault.Cut{Peer: own("ha-3")})
	if foreign := h.s07Foreign(p); len(foreign) != 2 {
		t.Errorf("foreign endpoints %v, want other/ha-2 and the unknown member ha-3", foreign)
	}
}

// The probe log gives each new-connection write its times on the run's
// clock and its outcome from the history; a write with no line in the
// history had no answer.
func TestParseS07Probes(t *testing.T) {
	event := func(t, kind string) string {
		return `{"t":"` + t + `","client":"s07n1","seq":1,"op":"insert","opId":"s07n1-000001",` +
			`"event":"` + kind + `","amount":1,"note":"n"}` + "\n"
	}
	history, err := workload.ReadHistory(strings.NewReader(event("2026-11-17T12:00:01Z", "attempted") +
		event("2026-11-17T12:00:02Z", "acknowledged")))
	if err != nil {
		t.Fatal(err)
	}
	log := "s07n1 1795003201.000000000 1795003202.500000000 0\ns07n2 1795003204.0 1795003214.0 1\nbroken line\n"
	probes := parseS07Probes(log, history, time.Second)
	if len(probes) != 2 {
		t.Fatalf("probes %+v", probes)
	}
	if probes[0].Outcome != workload.Acknowledged || !probes[0].StartedAt.Equal(time.Unix(1795003200, 0).UTC()) {
		t.Errorf("first probe %+v, want acknowledged and its start a second earlier on the run's clock", probes[0])
	}
	if probes[1].Outcome != s07NoAnswer || probes[1].Exit != 1 {
		t.Errorf("second probe %+v", probes[1])
	}
}

// s07Answers plays kubectl for the members' heartbeat status: each member
// answers with its role in roles.
func s07Answers(roles map[string]string) func(context.Context, ...string) (string, error) {
	return func(_ context.Context, args ...string) (string, error) {
		pod := args[3]
		switch roles[pod] {
		case s07ActiveMaster:
			return "current " + pod + ", state master\n registered_and_active\n", nil
		case s07Slave:
			return "current " + pod + ", state slave\n registered_and_standby\n", nil
		}
		return "", errors.New("unreachable")
	}
}

// From the first sweep that finds the manager Pod replaced, no trigger is
// counted.
func TestSweepS07StopsCountingTriggersWhenTheManagerChanges(t *testing.T) {
	ctx := context.Background()
	cfg := testHAConfig(t)
	manager := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "manager-x", Namespace: cfg.OperatorNamespace,
		UID: "uid-1"}, Status: corev1.PodStatus{PodIP: "10.42.0.5"}}
	c := testClient(t, cfg.Config, interceptor.Funcs{}, manager)
	roles := map[string]string{m0: s07ActiveMaster, m1: s07Slave, m2: s07Slave}
	h := &haRun{Runner: &Runner{Client: c, Command: s07Answers(roles)}, cfg: cfg, members: testS07Members,
		guard: func(context.Context) error { return nil }}
	base := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	rec := &s07Record{Target: imageIdentity{Pod: m2}, LastResolvedPrimary: m0, Operator: "manager-x",
		OperatorUID: "uid-1", OperatorIP: "10.42.0.5", FaultIssuedAt: &base}
	h.sweepS07(ctx, rec, at(base, 2), false)
	h.sweepS07(ctx, rec, at(base, 4), false)
	if rec.TriggerObservedAt != nil || rec.OperatorChangedAt != nil {
		t.Fatalf("trigger %v, operator changed %v before the cut", rec.TriggerObservedAt, rec.OperatorChangedAt)
	}
	if err := c.Delete(ctx, manager); err != nil {
		t.Fatal(err)
	}
	// Cut off beside the one active master, the lower-ranked slave is a
	// trigger, which is not counted once the manager Pod is gone.
	h.sweepS07(ctx, rec, at(base, 6), true)
	h.sweepS07(ctx, rec, at(base, 8), true)
	if rec.OperatorChangedAt == nil || rec.TriggerObservedAt != nil {
		t.Fatalf("operator changed %v, trigger %v after the manager Pod was gone", rec.OperatorChangedAt,
			rec.TriggerObservedAt)
	}
	if n := len(rec.Sweeps); n != 4 || rec.Sweeps[3].Trigger != s07TriggerUnverified {
		t.Fatalf("sweeps %+v, want the last one to show the unverified member", rec.Sweeps)
	}
}

// A revision records whether it was seen while the member was cut off and
// which members it names; a reading that failed records none.
func TestObserveS07PathCountsReadingsAndRevisions(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 17, 12, 0, 30, 0, time.UTC)
	status := databasev1alpha1.CubridClusterStatus{WriteQuarantine: &databasev1alpha1.WriteQuarantine{
		GenerationID: "g1", Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, Revision: 1,
		Members: []databasev1alpha1.WriteQuarantineMember{{Name: m2, ObservedRole: "no answer"}}}}
	h, _ := s07PathClient(t, status, 1, 1, 1)
	rec := &s07Record{Target: imageIdentity{Pod: m2}}
	h.observeS07Path(ctx, rec, now, true, false)
	h.observeS07Path(ctx, rec, now, true, true)
	if len(rec.Revisions) != 1 || !rec.Revisions[0].WhileCut || len(rec.Revisions[0].MemberNames) != 1 ||
		rec.Revisions[0].MemberNames[0] != m2 {
		t.Errorf("revisions %+v", rec.Revisions)
	}
	failing := &haRun{Runner: &Runner{Client: testClient(t, h.cfg.Config, interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("the API server did not answer")
		}})}, cfg: h.cfg}
	failing.observeS07Path(ctx, rec, now, true, true)
	if len(rec.Revisions) != 1 {
		t.Errorf("a failed reading recorded a revision: %+v", rec.Revisions)
	}
}

// The health window records a reading that reported Ready with no
// quarantine, and counts every reading.
func TestObserveS07Health(t *testing.T) {
	old := s07HealthWindow
	s07HealthWindow = 50 * time.Millisecond
	t.Cleanup(func() { s07HealthWindow = old })
	// Ready says nothing of replication: with HAReady False for a stalled
	// log copy the cluster does not report itself healthy, and the stall is
	// recorded.
	stalled := metav1.Condition{Type: haReadyCondition, Status: metav1.ConditionFalse, Reason: "LogCopyStalled"}
	status := databasev1alpha1.CubridClusterStatus{Conditions: []metav1.Condition{condition("Ready", "True"),
		stalled, {Type: replicationHealthyCondition, Status: metav1.ConditionFalse, Reason: "LogCopyStalled"}}}
	h, _ := s07PathClient(t, status, 1, 1, 1)
	h.cfg.Poll = 10 * time.Millisecond
	rec := &s07Record{}
	h.observeS07Health(context.Background(), rec)
	if rec.HealthReadings < 2 || rec.ReadyWithoutQuarantineAt == nil || rec.HealthyAtEnd ||
		rec.StallReportedAt == nil || !strings.Contains(rec.StallReason, "LogCopyStalled") {
		t.Errorf("Ready with a stalled log copy: readings %d, ready at %v, healthy %v, stall %v %q",
			rec.HealthReadings, rec.ReadyWithoutQuarantineAt, rec.HealthyAtEnd, rec.StallReportedAt, rec.StallReason)
	}
	status.Conditions = []metav1.Condition{condition("Ready", "True"), condition(haReadyCondition, "True"),
		condition(replicationHealthyCondition, "True")}
	h, _ = s07PathClient(t, status, 1, 1, 1)
	h.cfg.Poll = 10 * time.Millisecond
	rec = &s07Record{}
	h.observeS07Health(context.Background(), rec)
	if rec.ReportedHealthyAt == nil || !rec.HealthyAtEnd || rec.StallReportedAt != nil {
		t.Errorf("HAReady and ReplicationHealthy True: healthy at %v (%v), stall %v", rec.ReportedHealthyAt,
			rec.HealthyAtEnd, rec.StallReportedAt)
	}
	status.WriteQuarantine = &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMasterChanged}
	h, _ = s07PathClient(t, status, 0, 0, 0)
	h.cfg.Poll = 10 * time.Millisecond
	rec = &s07Record{}
	h.observeS07Health(context.Background(), rec)
	if rec.HealthReadings == 0 || rec.HealthyAtEnd || rec.ReportedHealthyAt != nil {
		t.Errorf("a quarantined cluster: readings %d, healthy %v", rec.HealthReadings, rec.HealthyAtEnd)
	}
}

// The cut's state is on disk before the injection is sent, and the watch at
// the run's end records that it took the drop rules away.
func TestS07CutStateAndRemovalOnEnd(t *testing.T) {
	cfg := testHAConfig(t)
	cfg.EvidenceDir = t.TempDir()
	ns := cfg.Namespace
	kubectl := func(context.Context, ...string) (string, error) {
		return "*filter\n:INPUT ACCEPT [0:0]\n:OUTPUT ACCEPT [0:0]\nCOMMIT\n", nil
	}
	p := &netfault.Partition{Env: netfault.Env{Kubectl: kubectl, Poll: time.Millisecond},
		Target: netfault.Endpoint{Name: m2, Namespace: ns, Pod: m2, IP: "10.42.3.12"},
		Cuts: []netfault.Cut{{Peer: netfault.Endpoint{Name: m0, Namespace: ns, Pod: m0, IP: "10.42.1.10"},
			Direction: netfault.Both}}}
	h := &haRun{cfg: cfg, redactor: evidence.NewRedactor()}
	rec := &s07Record{Variant: s07SlaveIsolated, Target: imageIdentity{Pod: m2}}
	cut := &s07Cut{Partition: p, h: h, rec: rec}
	if err := cut.Inject(context.Background()); err == nil {
		t.Fatal("an unprepared partition was injected")
	}
	data, err := os.ReadFile(filepath.Join(cfg.EvidenceDir, s07File(s07SlaveIsolated, "cut.json")))
	if err != nil || !strings.Contains(string(data), "injectRequestedAt") {
		t.Fatalf("cut.json before the injection: %s, %v", data, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stop := h.removeOnEnd(ctx, rec, p)
	cancel()
	stop()
	if !rec.RemovedOnEnd || rec.RemoveOnEndError != "" {
		t.Errorf("removed on end %v, error %q", rec.RemovedOnEnd, rec.RemoveOnEndError)
	}
}

// s07DropRuleMeasurements are the whole-cut drop-rule measurements: every
// rule in place, and every rule gone.
var s07DropRuleMeasurements = []string{"dropRulesInstalledWithin", "dropRulesRemovedWithin"}

// cut.json and the measurements say when the drop rules took effect and when
// they were taken away, so that a run can tell whether a write acknowledged
// around the cut was sent before or after its member's rules were in place
// (#115). An injection that failed lists no rule and measures no time, and
// still fails; a time not seen for every rule is unknown.
func TestS07RecordsWhenTheDropRulesTookEffect(t *testing.T) {
	cfg := testHAConfig(t)
	cfg.EvidenceDir = t.TempDir()
	ns := cfg.Namespace
	kubectl := func(context.Context, ...string) (string, error) {
		return "*filter\n:INPUT ACCEPT [0:0]\n:OUTPUT ACCEPT [0:0]\nCOMMIT\n", nil
	}
	p := &netfault.Partition{Env: netfault.Env{Kubectl: kubectl, Poll: time.Millisecond},
		Target: netfault.Endpoint{Name: m0, Namespace: ns, Pod: m0, IP: "10.42.1.20"},
		Cuts: []netfault.Cut{{Peer: netfault.Endpoint{Name: m1, Namespace: ns, Pod: m1, IP: "10.42.2.21"},
			Direction: netfault.In}}}
	h := &haRun{cfg: cfg, redactor: evidence.NewRedactor()}
	issued := time.Date(2026, 11, 24, 14, 46, 50, 0, time.UTC)
	rec := &s07Record{Variant: s07HigherRankIsolated, FaultIssuedAt: &issued}
	cut := &s07Cut{Partition: p, h: h, rec: rec}
	if err := cut.Inject(context.Background()); err == nil {
		t.Fatal("an unprepared partition was injected")
	}
	file := filepath.Join(cfg.EvidenceDir, s07File(s07HigherRankIsolated, "cut.json"))
	data, err := os.ReadFile(file)
	if err != nil || strings.Contains(string(data), "dropRules") {
		t.Errorf("cut.json after a failed injection lists drop rules: %s, %v", data, err)
	}
	m := s07Measurements(rec)
	for _, name := range s07DropRuleMeasurements {
		if m[name] != evidence.Unknown {
			t.Errorf("%s after a failed injection: %v, want unknown", name, m[name])
		}
	}

	at := func(d time.Duration) time.Time { return issued.Add(d) }
	removed := at(2*time.Minute + 3*time.Second)
	rules := []netfault.RuleTime{
		{Endpoint: m0, Path: m1 + " -> " + m0, Rule: "-A NETFAULT-IN -s 10.42.2.21/32 -j DROP",
			InstalledAt: at(1200 * time.Millisecond), RemovedAt: &removed},
		{Endpoint: m0, Path: m2 + " -> " + m0, Rule: "-A NETFAULT-IN -s 10.42.3.22/32 -j DROP",
			InstalledAt: at(1500 * time.Millisecond)},
	}
	cut.writeState(func(f *s07CutFile) { f.DropRules, f.DropRulesComplete = rules, true })
	data, err = os.ReadFile(file)
	written := &s07CutFile{}
	if err != nil || json.Unmarshal(data, written) != nil || len(written.DropRules) != 2 ||
		!written.DropRules[1].InstalledAt.Equal(rules[1].InstalledAt) ||
		!strings.Contains(string(data), `"installedAt": "2026-11-24T14:46:51.2Z"`) {
		t.Errorf("cut.json with the drop rules: %s, %v", data, err)
	}
	m = s07Measurements(rec)
	if m["dropRulesInstalledWithin"] != "1.5s" || m["dropRulesRemovedWithin"] != evidence.Unknown {
		t.Errorf("one rule not seen removed: installed within %v, removed within %v",
			m["dropRulesInstalledWithin"], m["dropRulesRemovedWithin"])
	}
	later := at(2*time.Minute + 4*time.Second)
	rules[1].RemovedAt = &later
	cut.writeState(func(f *s07CutFile) { f.DropRules, f.DropRulesComplete = rules, true })
	if m = s07Measurements(rec); m["dropRulesRemovedWithin"] != "2m4s" {
		t.Errorf("every rule removed: removed within %v, want 2m4s", m["dropRulesRemovedWithin"])
	}
}

// fakeS07Drops installs the drop rules of the members in installs, one
// command each, and fails at the member in failAt, as an injection whose
// second command fails after the first succeeded. Remove takes away every
// rule installed.
type fakeS07Drops struct {
	installs []netfault.RuleTime
	failAt   string
	rec      netfault.Record
}

func (f *fakeS07Drops) Inject(context.Context) error {
	for _, r := range f.installs {
		if r.Endpoint == f.failAt {
			return errors.New("install the drop rules: command terminated with exit code 4")
		}
		r.InstalledAt = time.Now().UTC()
		f.rec.RuleTimes = append(f.rec.RuleTimes, r)
	}
	return nil
}

func (f *fakeS07Drops) Remove(context.Context) error {
	now := time.Now().UTC()
	for i := range f.rec.RuleTimes {
		f.rec.RuleTimes[i].RemovedAt = &now
	}
	return nil
}

func (f *fakeS07Drops) Record() netfault.Record { return f.rec }

// An outbound cut installs its rules in ha-1 and then in ha-2. When ha-1's
// command succeeds and ha-2's fails, the cut was never in place: cut.json
// keeps ha-1's rule with its times, but dropRulesInstalledWithin and
// dropRulesRemovedWithin stay unknown, since they mean every rule in place
// and every rule gone, and the injection fails and is cleaned up as before,
// with the same S07 verdict as a record without rule times. When both
// commands succeed, the cut is complete and both are measured (#115).
func TestS07DropRuleTimesOfACutInstalledPartWay(t *testing.T) {
	installs := []netfault.RuleTime{
		{Endpoint: m1, Path: m0 + " -> " + m1, Rule: "-A NETFAULT-IN -s 10.42.1.40/32 -j DROP"},
		{Endpoint: m2, Path: m0 + " -> " + m2, Rule: "-A NETFAULT-IN -s 10.42.1.40/32 -j DROP"},
	}
	newCut := func(t *testing.T, failAt string) *s07Cut {
		t.Helper()
		cfg := testHAConfig(t)
		cfg.EvidenceDir = t.TempDir()
		ns := cfg.Namespace
		p := &netfault.Partition{Target: netfault.Endpoint{Name: m0, Namespace: ns, Pod: m0, IP: "10.42.1.40"},
			Cuts: []netfault.Cut{
				{Peer: netfault.Endpoint{Name: m1, Namespace: ns, Pod: m1, IP: "10.42.2.41"}, Direction: netfault.Out},
				{Peer: netfault.Endpoint{Name: m2, Namespace: ns, Pod: m2, IP: "10.42.3.42"}, Direction: netfault.Out}}}
		return &s07Cut{Partition: p, h: &haRun{cfg: cfg, redactor: evidence.NewRedactor()}, rec: s07Base(false),
			drops: &fakeS07Drops{installs: installs, failAt: failAt}}
	}

	// The fault flow cleans up after a failed injection without confirming.
	cut := newCut(t, m2)
	rec := cut.rec
	o := faults.Run(context.Background(), faults.Scenario{Fault: cut,
		Limits: faults.Limits{Confirm: time.Second, Outcome: time.Second, Cleanup: time.Second,
			Poll: time.Millisecond, Stop: time.Second},
		Before: func(context.Context) error { return nil },
		Check:  func(context.Context) (bool, error) { return true, nil }})
	if o.Result != evidence.Blocked || !strings.HasPrefix(o.Reason, faults.ReasonInjectionFailed) ||
		!o.CleanupSucceeded {
		t.Fatalf("a failed injection: %s %q, cleanup %v", o.Result, o.Reason, o.CleanupSucceeded)
	}
	if f := rec.cut; f == nil || f.DropRulesComplete || len(f.DropRules) != 1 || f.DropRules[0].Endpoint != m1 ||
		f.DropRules[0].InstalledAt.IsZero() || f.DropRules[0].RemovedAt == nil || f.RemovedAt == nil {
		t.Fatalf("cut.json after ha-2's command failed: %+v", f)
	}
	m := s07Measurements(rec)
	for _, name := range s07DropRuleMeasurements {
		if m[name] != evidence.Unknown {
			t.Errorf("%s of a cut installed part way: %v, want unknown", name, m[name])
		}
	}
	without := s07Base(false)
	without.cut = &s07CutFile{}
	got, want := judgeS07(rec, s07Limits{Quarantine: time.Minute, Partition: time.Minute}),
		judgeS07(without, s07Limits{Quarantine: time.Minute, Partition: time.Minute})
	if got.Result != want.Result || got.Reason != want.Reason || !slices.Equal(got.NeverEvents, want.NeverEvents) {
		t.Errorf("verdict with partial rule times %s %q, without %s %q", got.Result, got.Reason, want.Result,
			want.Reason)
	}

	// The full cut is injected and removed directly: its confirmation would
	// probe a real network.
	cut = newCut(t, "")
	rec = cut.rec
	if err := cut.Inject(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cut.Remove(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !rec.cut.DropRulesComplete || len(rec.cut.DropRules) != 2 {
		t.Fatalf("a full cut: %+v", rec.cut)
	}
	m = s07Measurements(rec)
	for _, name := range s07DropRuleMeasurements {
		if m[name] == evidence.Unknown {
			t.Errorf("%s of a full cut is unknown", name)
		}
	}
}

// A slave that lacks rows the master holds is behind; a row a slave holds
// that the master lacks, or holds otherwise, is a conflict.
func TestClassifyS07Rows(t *testing.T) {
	row := func(id string, amount int) workload.Row {
		return workload.Row{OpID: id, Client: "c", Seq: 1, Amount: amount}
	}
	rows := map[string][]workload.Row{
		m0: {row("a", 1), row("b", 1), row("c", 1)},
		m1: {row("a", 1)},
		m2: {row("a", 1), row("b", 2), row("c", 1), row("d", 1)},
	}
	lagging, conflicting := classifyS07Rows(m0, rows)
	if lagging[m1] != 2 || lagging[m2] != 0 || conflicting[m1] != 0 || conflicting[m2] != 2 || len(lagging) != 1 {
		t.Errorf("lagging %v, conflicting %v", lagging, conflicting)
	}
}

// The cluster reports itself healthy only with HAReady and
// ReplicationHealthy True and no quarantine; a stall is read from either
// condition with a replication reason.
func TestS07ReportsHealthyAndStall(t *testing.T) {
	cluster := &databasev1alpha1.CubridCluster{Status: databasev1alpha1.CubridClusterStatus{
		Conditions: []metav1.Condition{condition("Ready", "True")}}}
	if s07ReportsHealthy(cluster) {
		t.Error("Ready alone was taken for a healthy cluster")
	}
	cluster.Status.Conditions = append(cluster.Status.Conditions, condition(haReadyCondition, "True"),
		condition(replicationHealthyCondition, "True"))
	if !s07ReportsHealthy(cluster) {
		t.Error("HAReady and ReplicationHealthy True were not taken for a healthy cluster")
	}
	cluster.Status.WriteQuarantine = &databasev1alpha1.WriteQuarantine{Reason: "WriteQuarantinedMasterChanged"}
	if s07ReportsHealthy(cluster) {
		t.Error("a quarantined cluster was taken for a healthy one")
	}
	notResolved := []metav1.Condition{{Type: haReadyCondition, Status: metav1.ConditionFalse, Reason: "PrimaryUnresolved"}}
	if got := s07StallReport(notResolved); got != "" {
		t.Errorf("an unresolved primary read as a stall: %q", got)
	}
	stalled := []metav1.Condition{{Type: replicationHealthyCondition, Status: metav1.ConditionFalse,
		Reason: "ReplicationStalled"}}
	if got := s07StallReport(stalled); got != "ReplicationHealthy=False/ReplicationStalled" {
		t.Errorf("stall %q", got)
	}
}
