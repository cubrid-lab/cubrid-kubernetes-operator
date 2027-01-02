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
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The tests in this file cover the node drain lane of the installed HA
// harness (scenario S15 on the VM lab, where every member's volume is bound
// to its node, so no member has a spare node to move to). They check how the
// lane judges what it recorded, that it only ever evicts its own Pods, that
// it makes the node schedulable again however the drain ends, and that a
// second member eviction must be refused by the PodDisruptionBudget.

const (
	testDrainNode   = "node-3"
	testSecondNode  = "node-1"
	testForeignNS   = "someone-else"
	testDrainTarget = testMemberLast
)

// pdbRefusal is the API server's answer to an eviction a PodDisruptionBudget
// refuses: 429 with the DisruptionBudget cause.

// testS15NotReleased and testS15AnotherReason are judge-case names and expected
// reason text for a quarantine never released and one held for another reason.
const (
	testS15NotReleased   = "not released"
	testS15AnotherReason = "another reason"
)

func pdbRefusal() error {
	err := apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 0)
	err.ErrStatus.Details.Causes = []metav1.StatusCause{{Type: policyv1.DisruptionBudgetCause,
		Message: "The disruption budget ha-database needs 2 healthy pods and has 2 currently"}}
	return err
}

func TestClassifyEviction(t *testing.T) {
	tests := map[string]struct {
		err  error
		want string
		code int32
	}{
		"allowed":               {nil, evictionEvicted, http.StatusCreated},
		"refused by the budget": {pdbRefusal(), evictionPDBBlocked, http.StatusTooManyRequests},
		"throttled by the server": {apierrors.NewTooManyRequests("rate limited", 1), evictionThrottled,
			http.StatusTooManyRequests},
		"forbidden to the account": {apierrors.NewForbidden(schema.GroupResource{Resource: "pods/eviction"},
			testMemberHA0, errors.New("no")), evictionError, http.StatusForbidden},
		"not an API answer": {errors.New("connection reset"), evictionError, 0},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			outcome, code, _ := classifyEviction(tc.err)
			if outcome != tc.want || code != tc.code {
				t.Fatalf("classifyEviction() = %q, %d; want %q, %d", outcome, code, tc.want, tc.code)
			}
		})
	}
}

// passingS15Record is what a drain of the variant's node records when every
// expectation held: one member evicted, the second refused by the budget,
// the replacement Pending behind its volume, the cluster degraded, a new
// connection's write acknowledged meanwhile, the node uncordoned and the
// member back.
func passingS15Record(variant string) *s15Record {
	t0 := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)
	at := func(s int) *time.Time {
		v := t0.Add(time.Duration(s) * time.Second)
		return &v
	}
	rec := &s15Record{Variant: variant, Master: testHAPrimary,
		TargetPod: imageIdentity{Pod: testDrainTarget, UID: "uid-2", Node: testDrainNode}, TargetNode: testDrainNode,
		SecondMember: testMemberHA0, CordonedByRun: true, CordonedAt: at(0), Uncordoned: true, UncordonedAt: at(100),
		PodDeletedAt: at(20), DrainFinishedAt: at(25), PendingAt: at(22), DegradedAt: at(23),
		SecondEviction: evictionPDBBlocked, SQLContinuedAt: at(45), RejoinedAt: at(200), FinalMaster: testHAPrimary}
	if variant == FaultDrainMasterNode {
		rec.TargetPod.Pod, rec.SecondMember = testHAPrimary, testMemberLast
		rec.NewMaster, rec.FinalMaster = testMemberHA0, testMemberHA0
	}
	rec.Evictions = []s15Eviction{
		{Pod: rec.TargetPod.Pod, Kind: evictMember, Node: testDrainNode, RequestedAt: *at(1), AnsweredAt: *at(1),
			Code: http.StatusCreated, Outcome: evictionEvicted},
		{Pod: "ha-broker-rw-1", Kind: evictBroker, Node: testDrainNode, RequestedAt: *at(2), AnsweredAt: *at(2),
			Code: http.StatusCreated, Outcome: evictionEvicted},
		{Pod: rec.SecondMember, Kind: evictMember, Node: testSecondNode, Second: true, RequestedAt: *at(40),
			AnsweredAt: *at(40), Code: http.StatusTooManyRequests, Outcome: evictionPDBBlocked},
	}
	// The open-connection client's SQL history was read completely and is its
	// own: a run that cannot show it does not pass.
	rec.OpenConnection = &s15OpenConnection{Acknowledged: 40, OpenAtEnd: true}
	return rec
}

// quarantineS15 turns a passing record into a drain in which no write
// through a new connection was acknowledged because the write quarantine
// closed the read-write path while the member was missing, and released it
// after the member rejoined.
func quarantineS15(rec *s15Record) {
	at := func(d *time.Time, s int) *time.Time {
		v := d.Add(time.Duration(s) * time.Second)
		return &v
	}
	rec.WriteQuarantinedAt = at(rec.CordonedAt, 30)
	rec.WriteQuarantineReason = string(databasev1alpha1.WriteQuarantinedMemberUnverified)
	rec.ReadWriteClosedAt = at(rec.CordonedAt, 33)
	rec.WriteQuarantineReleasedAt = at(rec.CordonedAt, 190)
	rec.WriteQuarantines = []s15Quarantine{{Reason: rec.WriteQuarantineReason, Members: []string{rec.TargetPod.Pod},
		From: *rec.WriteQuarantinedAt, Until: rec.WriteQuarantineReleasedAt}}
	rec.SQLContinuedAt = nil
}

func passingS15Clients() *clientAnswers {
	return &clientAnswers{stableMeasured: true, shortestStable: time.Minute, slowestRecovery: 5 * time.Second}
}

// testSQLHistory is in the reason of a run blocked by the open-connection
// client's SQL history.
const testSQLHistory = "SQL history"

var testS15Limits = s15Limits{Failover: 30 * time.Second, Drain: 5 * time.Minute, Stable: 30 * time.Second}

func TestJudgeS15(t *testing.T) {
	tests := map[string]struct {
		variant string
		change  func(*s15Record, *clientAnswers, *s15Limits) *clientAnswers
		want    evidence.Result
		reason  string
	}{
		"slave node drained as expected":                   {want: evidence.Pass},
		"master node drained as expected, as S03 graceful": {variant: FaultDrainMasterNode, want: evidence.Pass},
		"drain limit not set is a baseline": {
			change: func(_ *s15Record, c *clientAnswers, l *s15Limits) *clientAnswers { l.Drain = 0; return c },
			want:   evidence.Blocked, reason: faults.ReasonTimeLimitUnset},
		"failover limit not set is a baseline": {
			change: func(_ *s15Record, c *clientAnswers, l *s15Limits) *clientAnswers { l.Failover = 0; return c },
			want:   evidence.Blocked, reason: faults.ReasonTimeLimitUnset},
		"drain finish not measured": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers { r.DrainFinishedAt = nil; return c },
			want:   evidence.Blocked, reason: faults.ReasonMeasurementMissing},
		"drain over its limit": {
			change: func(_ *s15Record, c *clientAnswers, l *s15Limits) *clientAnswers {
				l.Drain = 10 * time.Second
				return c
			},
			want: evidence.Fail, reason: "drain_limit exceeded"},
		"clients recovered over failover_limit": {
			change: func(_ *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				c.slowestRecovery = time.Minute
				return c
			},
			want: evidence.Fail, reason: "failover_limit exceeded"},
		"two members evicted": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.Evictions[2].Code, r.Evictions[2].Outcome, r.SecondEviction = http.StatusCreated, evictionEvicted,
					evictionEvicted
				return c
			},
			want: evidence.Fail, reason: "two members were evicted"},
		"a foreign Pod eviction attempted": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.ForeignEvictions = []string{testForeignNS + "/web-0"}
				return c
			},
			want: evidence.Fail, reason: "not its own"},
		"node left cordoned": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.Uncordoned, r.UncordonedAt = false, nil
				return c
			},
			want: evidence.Fail, reason: "schedulable again"},
		"first eviction of a healthy cluster refused": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.Evictions[0].Code, r.Evictions[0].Outcome = http.StatusTooManyRequests, evictionPDBBlocked
				return c
			},
			want: evidence.Fail, reason: "refused the first member eviction"},
		"second eviction not refused by the budget but by the account": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.Evictions[2].Code, r.Evictions[2].Outcome, r.SecondEviction = http.StatusForbidden, evictionError,
					evictionError
				return c
			},
			want: evidence.Blocked, reason: "second member eviction"},
		"second eviction never attempted": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.Evictions, r.SecondEviction = r.Evictions[:2], ""
				return c
			},
			want: evidence.Blocked, reason: "second member eviction"},
		"replacement never seen Pending": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers { r.PendingAt = nil; return c },
			want:   evidence.Fail, reason: "Pending"},
		"cluster never reported degraded": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers { r.DegradedAt = nil; return c },
			want:   evidence.Fail, reason: "degraded"},
		"no new connection acknowledged while the member was missing": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.SQLContinuedAt = nil
				return c
			},
			want: evidence.Fail, reason: "new connection"},
		"master moved during a slave drain": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.MasterMoved = testMemberHA0
				return c
			},
			want: evidence.Fail, reason: "master moved"},
		"no promotion after the master's node was drained": {variant: FaultDrainMasterNode,
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers { r.NewMaster = ""; return c },
			want:   evidence.Fail, reason: "promoted"},
		"master changed a second time": {variant: FaultDrainMasterNode,
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.FinalMaster = testHAPrimary
				return c
			},
			want: evidence.Fail, reason: "second time"},
		"member did not rejoin": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers { r.RejoinedAt = nil; return c },
			want:   evidence.Fail, reason: "rejoin"},
		"clients not read": {
			change: func(_ *s15Record, _ *clientAnswers, _ *s15Limits) *clientAnswers { return nil },
			want:   evidence.Blocked, reason: faults.ReasonMeasurementMissing},
		"a client never recovered": {
			change: func(_ *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				c.notRecovered = s15Clients[:1]
				return c
			},
			want: evidence.Fail, reason: s15Clients[0]},
		// The SQL history of the client that held one connection open is
		// mandatory evidence, unlike its connection diagnostics: without it the
		// run cannot show that no acknowledged write of that client was lost,
		// so it is blocked; a confirmed never-event or broken expectation still
		// fails the run.
		"open-connection client's SQL history never read": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers { r.OpenConnection = nil; return c },
			want:   evidence.Blocked, reason: testSQLHistory},
		"open-connection client's SQL history unreadable": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.OpenConnection.ReadError = "exec: container not found"
				return c
			},
			want: evidence.Blocked, reason: "container not found"},
		"two members evicted with the SQL history unreadable": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.Evictions[2].Code, r.Evictions[2].Outcome, r.SecondEviction = http.StatusCreated, evictionEvicted,
					evictionEvicted
				r.OpenConnection.ReadError = "exec: container not found"
				return c
			},
			want: evidence.Fail, reason: "two members were evicted"},
		"replacement never seen Pending with the SQL history missing": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.PendingAt, r.OpenConnection = nil, nil
				return c
			},
			want: evidence.Fail, reason: "never seen Pending"},
		// With no spare node the replacement stays Pending and cannot answer,
		// so the write quarantine closes the managed write path until the
		// member returns (ADR-0005, #1220). For drain-slave-node the contract
		// accepts that in place of writes going on, if no write is
		// acknowledged after the closure and the quarantine is released after
		// the member rejoined.
		// The clients' recovery is then measured from the uncordon, for which
		// the contract keeps failover_limit unset until that path has its own
		// baselines: the limit given is the one measured from the eviction.
		"slave node drained with the read-write path closed by the write quarantine": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				return c
			},
			want: evidence.Blocked, reason: faults.ReasonTimeLimitUnset},
		"slave node drained with the read-write path first seen closed after the uncordon": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				late := r.UncordonedAt.Add(10 * time.Second)
				r.ReadWriteClosedAt = &late
				return c
			},
			want: evidence.Pass, reason: "write quarantine closed"},
		"write quarantine for another reason during a slave drain": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				r.WriteQuarantineReason = string(databasev1alpha1.WriteQuarantinedMultipleMasters)
				return c
			},
			want: evidence.Fail, reason: string(databasev1alpha1.WriteQuarantinedMultipleMasters)},
		"write quarantine for another reason while writes went on": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				t := r.SQLContinuedAt.Add(time.Minute)
				r.WriteQuarantinedAt = &t
				r.WriteQuarantineReason = string(databasev1alpha1.WriteQuarantinedMultipleMasters)
				return c
			},
			want: evidence.Fail, reason: string(databasev1alpha1.WriteQuarantinedMultipleMasters)},
		"write quarantine recorded but the read-write path never seen closed": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				r.ReadWriteClosedAt = nil
				return c
			},
			want: evidence.Fail, reason: "without an endpoint"},
		"write acknowledged early, then a write quarantine never seen closing the read-write path": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				continued := r.CordonedAt.Add(20 * time.Second) // before the quarantine at +30 s
				quarantineS15(r)
				r.SQLContinuedAt, r.ReadWriteClosedAt = &continued, nil
				return c
			},
			want: evidence.Fail, reason: "without an endpoint"},
		"write acknowledged early, then the quarantine closed the path and was released before the uncordon": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				continued := r.CordonedAt.Add(20 * time.Second) // before the quarantine at +30 s
				quarantineS15(r)
				early := r.CordonedAt.Add(40 * time.Second)
				r.SQLContinuedAt = &continued
				r.WriteQuarantineReleasedAt, r.WriteQuarantines[0].Until = &early, &early
				return c
			},
			want: evidence.Fail, reason: "uncordoned, while member"},
		"a new quarantine generation seen after the uncordon without a seen release": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				replaced := r.UncordonedAt.Add(10 * time.Second)
				first := r.WriteQuarantines[0]
				first.GenerationID, first.Until, first.Ended = "a", &replaced, s15QuarantineReplaced
				r.WriteQuarantines = []s15Quarantine{first, {GenerationID: "b", Reason: first.Reason,
					Members: first.Members, From: replaced, Until: r.WriteQuarantineReleasedAt, Ended: s15QuarantineReleased}}
				return c
			},
			want: evidence.Blocked, reason: "new generation"},
		"a new quarantine generation seen before the uncordon": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				replaced := r.CordonedAt.Add(45 * time.Second)
				first := r.WriteQuarantines[0]
				first.GenerationID, first.Until, first.Ended = "a", &replaced, s15QuarantineReplaced
				r.WriteQuarantines = []s15Quarantine{first, {GenerationID: "b", Reason: first.Reason,
					Members: first.Members, From: replaced, Until: r.WriteQuarantineReleasedAt, Ended: s15QuarantineReleased}}
				return c
			},
			want: evidence.Fail, reason: "uncordoned, while member"},
		"write quarantine not released after the member rejoined": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				r.WriteQuarantineReleasedAt = nil
				return c
			},
			want: evidence.Fail, reason: testS15NotReleased},
		"write acknowledged after the write quarantine closed the read-write path": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				r.AcknowledgedAfterClosure = []string{"s15n3"}
				return c
			},
			want: evidence.Fail, reason: "acknowledged after the write quarantine"},
		"quarantine reason changed after the first read": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				first := r.WriteQuarantines[0]
				changed := first.From.Add(20 * time.Second)
				first.Until = &changed
				r.WriteQuarantines = []s15Quarantine{first, {Reason: string(databasev1alpha1.WriteQuarantinedMultipleMasters),
					From: changed, Until: r.WriteQuarantineReleasedAt}}
				return c
			},
			want: evidence.Fail, reason: string(databasev1alpha1.WriteQuarantinedMultipleMasters)},
		"quarantine released before the uncordon and started again": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				early, again := r.CordonedAt.Add(40*time.Second), r.CordonedAt.Add(50*time.Second)
				members := r.WriteQuarantines[0].Members
				r.WriteQuarantines = []s15Quarantine{
					{Reason: r.WriteQuarantineReason, Members: members, From: *r.WriteQuarantinedAt, Until: &early},
					{Reason: r.WriteQuarantineReason, Members: members, From: again, Until: r.WriteQuarantineReleasedAt}}
				return c
			},
			want: evidence.Fail, reason: "before the node was uncordoned"},
		"quarantine for an unverified member that is not the drained one": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				r.WriteQuarantines[0].Members = []string{testMemberHA0}
				return c
			},
			want: evidence.Fail, reason: "not the drained member"},
		"quarantine released before the uncordon": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				early := r.CordonedAt.Add(40 * time.Second)
				r.WriteQuarantineReleasedAt, r.WriteQuarantines[0].Until = &early, &early
				return c
			},
			want: evidence.Fail, reason: "before the node was uncordoned"},
		"a writing client acknowledged after the write quarantine closed the read-write path": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				r.ClientsAcknowledgedAfterClosure = []string{"s15r1 op-7"}
				return c
			},
			want: evidence.Fail, reason: "operations of the clients"},
		"master node drained with the read-write path closed and no write acknowledged": {
			variant: FaultDrainMasterNode,
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				quarantineS15(r)
				return c
			},
			want: evidence.Fail, reason: "new connection"},
		"connection diagnostics not kept": {
			change: func(r *s15Record, c *clientAnswers, _ *s15Limits) *clientAnswers {
				r.OpenConnection.Diagnostics = ""
				return c
			},
			want: evidence.Pass},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			variant := tc.variant
			if variant == "" {
				variant = FaultDrainSlaveNode
			}
			rec, clients, limits := passingS15Record(variant), passingS15Clients(), testS15Limits
			if tc.change != nil {
				clients = tc.change(rec, clients, &limits)
			}
			v := judgeS15(rec, clients, limits)
			if v.Result != tc.want || !strings.Contains(v.Reason, tc.reason) {
				t.Fatalf("judgeS15() = %s %q; want %s with %q", v.Result, v.Reason, tc.want, tc.reason)
			}
			if v.Result == evidence.Pass && v.Measurements["drainWithin"] != "25s" {
				t.Errorf("drainWithin = %v, want 25s from the cordon to the drain's end", v.Measurements["drainWithin"])
			}
			if v.Limits[drainLimitName] == "" || v.Limits[failoverLimitName] == "" {
				t.Errorf("limits = %v, want drain_limit and failover_limit recorded", v.Limits)
			}
		})
	}
}

// s15Lab is a fake API server for the drain: it records each eviction it is
// asked for and answers it as budget says, allowing it by deleting the Pod.
type s15Lab struct {
	mu        sync.Mutex
	evictions []string
	// refuse answers every member eviction after the first with the budget's
	// refusal; allowAll lets a second member go, as a missing budget would.
	refuse bool
	// patch, when set, plays the API server for a node patch, and get for a
	// read.
	patch func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
		opts ...client.PatchOption) error
	get func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
		opts ...client.GetOption) error
	// list, when set, plays the API server for a list.
	list func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error
}

func (l *s15Lab) hooks() interceptor.Funcs {
	return interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey,
		obj client.Object, opts ...client.GetOption) error {
		if l.get != nil {
			return l.get(ctx, c, key, obj, opts...)
		}
		return c.Get(ctx, key, obj, opts...)
	}, List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if l.list != nil {
			return l.list(ctx, c, list, opts...)
		}
		return c.List(ctx, list, opts...)
	}, Patch: func(ctx context.Context, c client.WithWatch, obj client.Object,
		patch client.Patch, opts ...client.PatchOption) error {
		if l.patch != nil {
			return l.patch(ctx, c, obj, patch, opts...)
		}
		return c.Patch(ctx, obj, patch, opts...)
	}, SubResourceCreate: func(ctx context.Context, c client.Client, sub string,
		obj client.Object, _ client.Object, _ ...client.SubResourceCreateOption) error {
		if sub != "eviction" {
			return errors.New("unexpected subresource " + sub)
		}
		l.mu.Lock()
		members := 0
		for _, e := range l.evictions {
			if strings.Contains(e, "/ha-") && !strings.Contains(e, "broker") {
				members++
			}
		}
		l.evictions = append(l.evictions, obj.GetNamespace()+"/"+obj.GetName())
		l.mu.Unlock()
		if l.refuse && members > 0 && !strings.Contains(obj.GetName(), "broker") {
			return pdbRefusal()
		}
		return c.Delete(ctx, obj)
	}}
}

func s15Pod(namespace, name, node string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID("uid-" + name),
		Labels: map[string]string{instanceLabel: haClusterName,
			componentLabel: memberComponent}},
		Spec: corev1.PodSpec{NodeName: node}}
}

func newS15Run(t *testing.T, lab *s15Lab, objects ...client.Object) *haRun {
	t.Helper()
	cfg := testHAConfig(t)
	cfg.Level, cfg.Fault = evidence.LevelVMLab, FaultDrainSlaveNode
	nodes := make([]client.Object, 0, 3+len(objects))
	for _, name := range []string{testSecondNode, testMasterNode, testDrainNode} {
		nodes = append(nodes, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	c := testClient(t, cfg.Config, lab.hooks(), append(nodes, objects...)...)
	return &haRun{Runner: &Runner{Client: c}, cfg: cfg, redactor: evidence.NewRedactor(),
		members: clusterMembers(haClusterName),
		guard:   func(context.Context) error { return nil }}
}

func s15DrainRecord() *s15Record {
	return &s15Record{Variant: FaultDrainSlaveNode, Master: testHAPrimary, TargetNode: testDrainNode,
		TargetPod:    imageIdentity{Pod: testDrainTarget, UID: "uid-" + testDrainTarget, Node: testDrainNode},
		SecondMember: testMemberHA0, Evictions: []s15Eviction{}}
}

// withoutClosureSlack judges acknowledgements from the moment the path was
// seen closed, for the tests of how they are classified.
func withoutClosureSlack(t *testing.T) {
	t.Helper()
	slack := s15ClosureSlack
	s15ClosureSlack = 0
	t.Cleanup(func() { s15ClosureSlack = slack })
}

// A quarantine, each change of its reason and each release are recorded;
// a quarantine seen again after a release clears the release.
func TestS15QuarantineSeenRecordsEveryQuarantineAndItsRelease(t *testing.T) {
	t0 := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	unverified := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
	rec := &s15Record{}
	rec.quarantineSeen(nil, t0)
	if rec.WriteQuarantinedAt != nil || rec.WriteQuarantineReleasedAt != nil || len(rec.WriteQuarantines) != 0 {
		t.Fatalf("no quarantine seen yet, got %+v", rec)
	}
	rec.quarantineSeen(unverified, sec(1))
	rec.quarantineSeen(unverified, sec(2))
	rec.quarantineSeen(&databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMasterChanged}, sec(3))
	if !rec.WriteQuarantinedAt.Equal(sec(1)) ||
		rec.WriteQuarantineReason != string(databasev1alpha1.WriteQuarantinedMemberUnverified) {
		t.Fatalf("first quarantine = %v %q, want the first one seen", rec.WriteQuarantinedAt, rec.WriteQuarantineReason)
	}
	if len(rec.WriteQuarantines) != 2 || !rec.WriteQuarantines[0].Until.Equal(sec(3)) ||
		rec.WriteQuarantines[0].Ended != s15QuarantineReasonChanged ||
		rec.otherQuarantineReason() != string(databasev1alpha1.WriteQuarantinedMasterChanged) {
		t.Fatalf("quarantines = %+v, want the change of reason recorded", rec.WriteQuarantines)
	}
	rec.quarantineSeen(nil, sec(4))
	rec.quarantineSeen(nil, sec(5))
	if rec.WriteQuarantineReleasedAt == nil || !rec.WriteQuarantineReleasedAt.Equal(sec(4)) {
		t.Fatalf("release = %v, want the first read without a quarantine", rec.WriteQuarantineReleasedAt)
	}
	if rec.WriteQuarantines[1].Ended != s15QuarantineReleased {
		t.Fatalf("quarantines = %+v, want the second ended by a release", rec.WriteQuarantines)
	}
	rec.quarantineSeen(unverified, sec(6))
	if rec.WriteQuarantineReleasedAt != nil || len(rec.WriteQuarantines) != 3 {
		t.Fatalf("after a new quarantine: release %v, quarantines %+v; want no release and three entries",
			rec.WriteQuarantineReleasedAt, rec.WriteQuarantines)
	}
	if rec.replacedUnseen() != nil {
		t.Fatalf("a release was seen before the new quarantine, got a replacement at %v", rec.replacedUnseen())
	}
}

// Two generations of the same reason with no read in between that saw no
// quarantine are two quarantines, and the release between them was not seen.
func TestS15QuarantineSeenRecordsANewGenerationWithoutASeenRelease(t *testing.T) {
	t0 := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	gen := func(id string) *databasev1alpha1.WriteQuarantine {
		return &databasev1alpha1.WriteQuarantine{GenerationID: id, Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
	}
	rec := &s15Record{}
	rec.quarantineSeen(gen("a"), sec(1))
	rec.quarantineSeen(gen("b"), sec(2))
	rec.quarantineSeen(nil, sec(3))
	if len(rec.WriteQuarantines) != 2 || rec.WriteQuarantines[0].Ended != s15QuarantineReplaced ||
		rec.WriteQuarantines[1].Ended != s15QuarantineReleased {
		t.Fatalf("quarantines = %+v, want generation a replaced and generation b released", rec.WriteQuarantines)
	}
	if got := rec.replacedUnseen(); got == nil || !got.Equal(sec(2)) {
		t.Fatalf("replacedUnseen = %v, want when generation b was first seen", got)
	}
}

// An operation is judged by when it was acknowledged, wherever it started:
// one acknowledged after the read-write path was seen closed and no later
// than the last read that still showed the quarantine breaks the closed
// path, even when it was attempted before the closure. One acknowledged
// after that read and no later than the first read without the quarantine
// may have come after the release, so it is recorded as near the release,
// not judged; earlier and later acknowledgements and unanswered operations
// are neither.
func TestS15ClientsAcknowledgedWhileClosedAreJudgedByTheAcknowledgement(t *testing.T) {
	withoutClosureSlack(t)
	t0 := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	ev := func(n int, op, event string) workload.Event { return workload.Event{T: sec(n), OpID: op, Event: event} }
	unverified := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
	rec := &s15Record{}
	rec.quarantineSeen(unverified, sec(8))
	rec.readWriteSeenClosed(sec(10))
	rec.quarantineSeen(unverified, sec(98))
	rec.quarantineSeen(nil, sec(100))
	events := map[string][]workload.Event{
		"s15r1": {
			ev(3, "early", workload.Attempted), ev(9, "early", workload.Acknowledged),
			ev(5, "before", workload.Attempted), ev(12, "before", workload.Acknowledged),
			ev(20, "during", workload.Attempted), ev(21, "during", workload.Acknowledged),
			ev(30, "failed", workload.Attempted), ev(31, "failed", workload.Failed),
			ev(97, "edge", workload.Attempted), ev(99, "edge", workload.Acknowledged),
			ev(100, "late", workload.Attempted), ev(101, "late", workload.Acknowledged),
		},
		"s15r2":    {ev(40, "second", workload.Attempted), ev(41, "second", workload.Acknowledged)},
		"unlisted": {ev(40, "ignored", workload.Attempted), ev(41, "ignored", workload.Acknowledged)},
	}
	confirmed, near := rec.clientsAcknowledgedWhileClosed(events, s15Clients, 0)
	if want := []string{"s15r1 before", "s15r1 during", "s15r2 second"}; !slices.Equal(confirmed, want) {
		t.Fatalf("confirmed = %v, want %v", confirmed, want)
	}
	if want := []string{"s15r1 edge"}; !slices.Equal(near, want) {
		t.Fatalf("near the release = %v, want %v", near, want)
	}
	// The clients' clock runs 3 seconds ahead of the run's: on it the path
	// was seen closed at 13 and still closed at 101, so the acknowledgement
	// at 12 came before the closure and those at 99 and 101 within it.
	confirmed, _ = rec.clientsAcknowledgedWhileClosed(events, s15Clients[:1], 3*time.Second)
	if want := []string{"s15r1 during", "s15r1 edge", "s15r1 late"}; !slices.Equal(confirmed, want) {
		t.Fatalf("with an offset confirmed = %v, want %v", confirmed, want)
	}
}

// Each quarantine's closed path is judged on its own: a write between the
// release of one quarantine and the next is not a never-event, a change of
// reason within one generation keeps the path closed, and the time between
// a new quarantine and the read that sees -rw closed again is not judged.
func TestS15ClientsAcknowledgedWhileClosedJudgesEachQuarantine(t *testing.T) {
	withoutClosureSlack(t)
	t0 := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	ack := func(n int, op string) []workload.Event {
		return []workload.Event{{T: sec(n - 1), OpID: op, Event: workload.Attempted},
			{T: sec(n), OpID: op, Event: workload.Acknowledged}}
	}
	quarantine := func(gen string, reason databasev1alpha1.WriteQuarantineReason) *databasev1alpha1.WriteQuarantine {
		return &databasev1alpha1.WriteQuarantine{GenerationID: gen, Reason: reason}
	}
	rec := &s15Record{}
	rec.quarantineSeen(quarantine("a", databasev1alpha1.WriteQuarantinedMemberUnverified), sec(5))
	rec.readWriteSeenClosed(sec(10))
	rec.quarantineSeen(quarantine("a", databasev1alpha1.WriteQuarantinedMasterChanged), sec(16))
	rec.quarantineSeen(quarantine("a", databasev1alpha1.WriteQuarantinedMasterChanged), sec(18))
	rec.quarantineSeen(nil, sec(20))
	rec.readWriteSeenClosed(sec(22))
	rec.quarantineSeen(quarantine("b", databasev1alpha1.WriteQuarantinedMemberUnverified), sec(30))
	rec.readWriteSeenClosed(sec(32))
	rec.quarantineSeen(quarantine("b", databasev1alpha1.WriteQuarantinedMemberUnverified), sec(48))
	rec.quarantineSeen(nil, sec(50))
	var events []workload.Event
	for _, e := range [][]workload.Event{ack(15, "inA"), ack(17, "afterReasonChange"), ack(19, "nearA"),
		ack(25, "between"), ack(31, "beforeBClosedSeen"), ack(40, "inB"), ack(49, "nearB"), ack(60, "after")} {
		events = append(events, e...)
	}
	confirmed, near := rec.clientsAcknowledgedWhileClosed(map[string][]workload.Event{"s15r1": events},
		s15Clients[:1], 0)
	if want := []string{"s15r1 inA", "s15r1 afterReasonChange", "s15r1 inB"}; !slices.Equal(confirmed, want) {
		t.Fatalf("confirmed = %v, want %v", confirmed, want)
	}
	if want := []string{"s15r1 nearA", "s15r1 nearB"}; !slices.Equal(near, want) {
		t.Fatalf("near a release = %v, want %v", near, want)
	}
}

// A write through a new connection is judged once a later read shows
// whether the quarantine was still there: still there, its acknowledgement
// came while the path was closed; released, it may have come after the
// release and is recorded as near it. Neither counts as writes going on.
func TestS15ProbesAcknowledgedWhileClosedWaitForTheNextRead(t *testing.T) {
	withoutClosureSlack(t)
	t0 := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	probe := func(id string, from int, outcome string) s15Probe {
		return s15Probe{Client: id, StartedAt: sec(from), AnsweredAt: sec(from + 1), Outcome: outcome}
	}
	unverified := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
	rec := &s15Record{}
	rec.quarantineSeen(unverified, sec(1))
	rec.readWriteSeenClosed(sec(2))
	rec.probeAnswered(probe("s15n1", 3, workload.Acknowledged))
	rec.probeAnswered(probe("s15n2", 3, workload.Failed))
	rec.quarantineSeen(unverified, sec(5))
	if want := []string{"s15n1"}; !slices.Equal(rec.AcknowledgedAfterClosure, want) {
		t.Fatalf("after a read still closed: confirmed = %v, want %v", rec.AcknowledgedAfterClosure, want)
	}
	rec.probeAnswered(probe("s15n3", 6, workload.Acknowledged))
	rec.quarantineSeen(nil, sec(8))
	if want := []string{"s15n1"}; !slices.Equal(rec.AcknowledgedAfterClosure, want) {
		t.Fatalf("after the release: confirmed = %v, want %v", rec.AcknowledgedAfterClosure, want)
	}
	if want := []string{"s15n3"}; !slices.Equal(rec.AcknowledgedAfterClosureUnconfirmed, want) {
		t.Fatalf("after the release: near it = %v, want %v", rec.AcknowledgedAfterClosureUnconfirmed, want)
	}
	if rec.SQLContinuedAt != nil {
		t.Fatalf("SQLContinuedAt = %v, want none while the path was closed", rec.SQLContinuedAt)
	}
}

func TestJudgeS15MeasuresRecoveryFromTheUncordonWhenTheQuarantineClosedWrites(t *testing.T) {
	rec := passingS15Record(FaultDrainSlaveNode)
	quarantineS15(rec)
	v := judgeS15(rec, passingS15Clients(), testS15Limits)
	if v.Measurements["failoverFrom"] != s15FailoverFromUncordon || v.Measurements["readWriteClosedWithin"] != "32s" ||
		v.Measurements["writeQuarantineReleasedWithin"] != "1m30s" {
		t.Fatalf("measurements = %v", v.Measurements)
	}
	v = judgeS15(passingS15Record(FaultDrainSlaveNode), passingS15Clients(), testS15Limits)
	if v.Measurements["failoverFrom"] != s15FailoverFromEviction {
		t.Fatalf("failoverFrom = %v, want the member eviction when writes went on", v.Measurements["failoverFrom"])
	}
}

// The run evicts only the Pods of its own cluster in its own namespace: a Pod
// of another namespace, or of another release in the run's namespace, is
// refused before the API is asked, and recorded as an attempt that must fail
// the result.
func TestS15EvictsOnlyItsOwnPods(t *testing.T) {
	lab := &s15Lab{}
	own := s15Pod("cubrid-lab-ha", testDrainTarget, testDrainNode)
	foreign := s15Pod(testForeignNS, "web-0", testDrainNode)
	stranger := s15Pod("cubrid-lab-ha", "other-0", testDrainNode)
	stranger.Labels[instanceLabel] = "another-release"
	h := newS15Run(t, lab, own, foreign, stranger)
	rec := s15DrainRecord()
	for _, pod := range []*corev1.Pod{foreign, stranger} {
		if outcome := h.evict(t.Context(), rec, pod, evictMember, false); outcome != evictionError {
			t.Errorf("evicting %s/%s = %q, want it refused", pod.Namespace, pod.Name, outcome)
		}
	}
	if outcome := h.evict(t.Context(), rec, own, evictMember, false); outcome != evictionEvicted {
		t.Fatalf("evicting the run's member = %q, want it evicted", outcome)
	}
	if len(lab.evictions) != 1 || lab.evictions[0] != "cubrid-lab-ha/"+testDrainTarget {
		t.Fatalf("evictions sent to the API = %v, want only the run's own member", lab.evictions)
	}
	if len(rec.ForeignEvictions) != 2 {
		t.Fatalf("foreignEvictionsRefused = %v, want both refused Pods recorded", rec.ForeignEvictions)
	}
	if v := judgeS15(passingWith(rec.ForeignEvictions), passingS15Clients(), testS15Limits); v.Result != evidence.Fail {
		t.Fatalf("a run that attempted a foreign eviction is judged %s, want fail", v.Result)
	}
}

func passingWith(foreign []string) *s15Record {
	rec := passingS15Record(FaultDrainSlaveNode)
	rec.ForeignEvictions = foreign
	return rec
}

// However the drain ends, a node the run cordoned is made schedulable again;
// a node that was cordoned before is refused and left as it was.
func TestS15NodeDrainUncordonsWhenTheDrainFails(t *testing.T) {
	for name, cancel := range map[string]bool{"a broken expectation": false, "the run's end": true} {
		t.Run(name, func(t *testing.T) {
			lab := &s15Lab{refuse: true}
			h := newS15Run(t, lab, s15Pod("cubrid-lab-ha", testDrainTarget, testDrainNode))
			rec := s15DrainRecord()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			outcome := faults.Run(ctx, faults.Scenario{Fault: nodeDrain{h: h, rec: rec},
				Limits: faults.Limits{Confirm: time.Second, Outcome: time.Second, Cleanup: time.Second,
					Poll: time.Millisecond},
				Before: func(context.Context) error { return nil },
				Check: func(context.Context) (bool, error) {
					if cancel {
						stop()
						return false, nil
					}
					return false, errors.New("the second member eviction was allowed")
				}})
			if outcome.Result == evidence.Pass || !outcome.CleanupSucceeded {
				t.Fatalf("outcome = %+v, want a result that is not pass and a cleanup that succeeded", outcome)
			}
			node := &corev1.Node{}
			if err := h.Client.Get(t.Context(), client.ObjectKey{Name: testDrainNode}, node); err != nil {
				t.Fatal(err)
			}
			if node.Spec.Unschedulable || !rec.CordonedByRun || !rec.Uncordoned || rec.UncordonedAt == nil {
				t.Fatalf("node unschedulable %t, cordonedByRun %t, uncordoned %t; want the run's cordon undone",
					node.Spec.Unschedulable, rec.CordonedByRun, rec.Uncordoned)
			}
		})
	}
}

func TestS15NodeDrainRefusesANodeCordonedBefore(t *testing.T) {
	lab := &s15Lab{}
	h := newS15Run(t, lab, s15Pod("cubrid-lab-ha", testDrainTarget, testDrainNode))
	node := &corev1.Node{}
	if err := h.Client.Get(t.Context(), client.ObjectKey{Name: testDrainNode}, node); err != nil {
		t.Fatal(err)
	}
	node.Spec.Unschedulable = true
	if err := h.Client.Update(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	rec := s15DrainRecord()
	drain := nodeDrain{h: h, rec: rec}
	if err := drain.Inject(t.Context()); err == nil {
		t.Fatal("Inject() on a node cordoned before the run = nil, want a refusal")
	}
	if err := drain.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h.Client.Get(t.Context(), client.ObjectKey{Name: testDrainNode}, node); err != nil {
		t.Fatal(err)
	}
	if !node.Spec.Unschedulable || rec.CordonedByRun || len(lab.evictions) != 0 {
		t.Fatalf("node unschedulable %t, cordonedByRun %t, evictions %v; want the node left as it was and nothing "+
			"evicted", node.Spec.Unschedulable, rec.CordonedByRun, lab.evictions)
	}
}

// While the drained member is missing, a second member's eviction must be
// refused by the budget. One that is allowed is two members evicted at once.
func TestS15SecondEvictionMustBeRefusedByTheBudget(t *testing.T) {
	for name, tc := range map[string]struct {
		refuse  bool
		wantErr bool
		want    string
	}{
		"refused by the budget": {refuse: true, want: evictionPDBBlocked},
		"allowed":               {refuse: false, wantErr: true, want: evictionEvicted},
	} {
		t.Run(name, func(t *testing.T) {
			lab := &s15Lab{refuse: tc.refuse, evictions: []string{"cubrid-lab-ha/" + testDrainTarget}}
			h := newS15Run(t, lab, s15Pod("cubrid-lab-ha", testMemberHA0, testSecondNode))
			rec := s15DrainRecord()
			err := h.secondEviction(t.Context(), rec)
			if (err != nil) != tc.wantErr || rec.SecondEviction != tc.want {
				t.Fatalf("secondEviction() = %v, outcome %q; want error %t and %q", err, rec.SecondEviction,
					tc.wantErr, tc.want)
			}
			last := rec.Evictions[len(rec.Evictions)-1]
			if !last.Second || last.Pod != testMemberHA0 || last.RequestedAt.IsZero() || last.AnsweredAt.IsZero() {
				t.Fatalf("recorded eviction %+v, want the second member's request and answer with their times", last)
			}
		})
	}
}

// A change of the members a quarantine names, within one generation and
// reason, is recorded as a new entry with those members and does not end
// its closed span or count as a release.
func TestS15QuarantineSeenRecordsAChangeOfMembers(t *testing.T) {
	t0 := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	naming := func(members ...string) *databasev1alpha1.WriteQuarantine {
		q := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
			Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
		for _, m := range members {
			q.Members = append(q.Members, databasev1alpha1.WriteQuarantineMember{Name: m})
		}
		return q
	}
	rec := s15DrainRecord()
	rec.quarantineSeen(naming(testDrainTarget), sec(1))
	rec.readWriteSeenClosed(sec(2))
	rec.quarantineSeen(naming(testMemberHA0, testDrainTarget), sec(3))
	rec.quarantineSeen(nil, sec(5))
	if len(rec.WriteQuarantines) != 2 || rec.WriteQuarantines[0].Ended != s15QuarantineMembersChanged ||
		!slices.Equal(rec.WriteQuarantines[1].Members, []string{testMemberHA0, testDrainTarget}) {
		t.Fatalf("quarantines = %+v, want the change of members recorded", rec.WriteQuarantines)
	}
	if c := rec.closures(); len(c) != 1 || !c[0].Closed.Equal(sec(3)) {
		t.Fatalf("closures = %+v, want one span until the last read that showed the quarantine", c)
	}
	uncordoned := sec(4)
	rec.UncordonedAt = &uncordoned
	if rec.releasedBeforeUncordon() != nil || rec.unverifiedWithoutDrained() != "" {
		t.Fatalf("release before the uncordon %v, quarantine without the drained member %q; want neither",
			rec.releasedBeforeUncordon(), rec.unverifiedWithoutDrained())
	}
}

// After a release seen after the uncordon, the drained member's replacement
// counts as returned only once it is read Running. A replacement that is
// Pending, Failed or Succeeded cannot answer, so the release came before the
// member returned; one whose phase is Unknown or not yet set shows nothing
// and is read again.
func TestS15ReturnAfterReleaseNeedsARunningReplacement(t *testing.T) {
	for phase, want := range map[corev1.PodPhase]struct {
		returned bool
		early    string
	}{
		corev1.PodRunning:   {returned: true},
		corev1.PodPending:   {early: "still Pending on node " + testDrainNode},
		corev1.PodFailed:    {early: "Failed on node " + testDrainNode},
		corev1.PodSucceeded: {early: "Succeeded on node " + testDrainNode},
		corev1.PodUnknown:   {},
		"":                  {},
	} {
		t.Run(cmpOr(string(phase), "no phase"), func(t *testing.T) {
			replacement := s15Pod("cubrid-lab-ha", testDrainTarget, testDrainNode)
			replacement.UID = testReplacementUID
			replacement.Status.Phase = phase
			h := newS15Run(t, &s15Lab{}, replacement)
			rec := s15DrainRecord()
			rec.ReplacementUID = testReplacementUID
			t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
			rec.UncordonedAt = &t0
			released := t0.Add(time.Second)
			rec.WriteQuarantines = []s15Quarantine{{GenerationID: "g1",
				Reason: string(databasev1alpha1.WriteQuarantinedMemberUnverified), From: t0.Add(-time.Minute),
				LastSeen: t0, Until: &released, Ended: s15QuarantineReleased}}
			h.observeReturnAfterRelease(t.Context(), rec)
			if rec.returnedAfterRelease != want.returned || (want.early == "") != (rec.ReleasedBeforeReturn == "") ||
				!strings.Contains(rec.ReleasedBeforeReturn, want.early) {
				t.Fatalf("returned %t, released before return %q; want returned %t and %q", rec.returnedAfterRelease,
					rec.ReleasedBeforeReturn, want.returned, want.early)
			}
		})
	}
}

// The contract's closed-path expectations on the write quarantine (only the
// drained member's unverified-member reason, released once the member
// rejoined) are made for drain-slave-node. The master-node drain keeps its
// expectation that writes go on: a transient quarantine during CUBRID's
// failover, such as one for two masters, does not fail it by itself.
func TestJudgeS15LeavesTheMasterDrainsQuarantineToItsNeverEvents(t *testing.T) {
	for name, change := range map[string]func(*s15Record){
		testS15AnotherReason: func(rec *s15Record) {
			rec.WriteQuarantineReason = string(databasev1alpha1.WriteQuarantinedMultipleMasters)
			rec.WriteQuarantines[0].Reason = rec.WriteQuarantineReason
		},
		"another member":   func(rec *s15Record) { rec.WriteQuarantines[0].Members = []string{testMemberLast} },
		testS15NotReleased: func(rec *s15Record) { rec.WriteQuarantineReleasedAt, rec.WriteQuarantines[0].Until = nil, nil },
	} {
		t.Run(name, func(t *testing.T) {
			rec := passingS15Record(FaultDrainMasterNode)
			quarantineS15(rec)
			rec.ReadWriteClosedAt, rec.SQLContinuedAt = nil, rec.PendingAt
			change(rec)
			if v := judgeS15(rec, passingS15Clients(), testS15Limits); v.Result != evidence.Pass {
				t.Fatalf("drain-master-node = %s %q, want a pass", v.Result, v.Reason)
			}
			rec.Variant = FaultDrainSlaveNode
			if v := judgeS15(rec, passingS15Clients(), testS15Limits); v.Result != evidence.Fail {
				t.Fatalf("drain-slave-node = %s %q, want a fail", v.Result, v.Reason)
			}
		})
	}
}

// The clients' recovery is measured from the uncordon only when the write
// quarantine was seen closing the read-write path before the node was made
// schedulable again. A closure first seen after the uncordon, during the
// rejoin, does not show that writes were refused by design for the drain,
// so recovery stays measured from the member's eviction, which can only make
// it longer.
func TestS15MeasuresRecoveryFromTheEvictionWhenTheClosureCameAfterTheUncordon(t *testing.T) {
	rec := passingS15Record(FaultDrainSlaveNode)
	quarantineS15(rec)
	closed := rec.UncordonedAt.Add(10 * time.Second)
	rec.ReadWriteClosedAt = &closed
	v := judgeS15(rec, passingS15Clients(), testS15Limits)
	if v.Measurements["failoverFrom"] != s15FailoverFromEviction {
		t.Fatalf("failoverFrom = %v, want the member eviction for a closure first seen after the uncordon",
			v.Measurements["failoverFrom"])
	}
}

// A replacement read Running after one release counts as returned for that
// release only. A later quarantine's release is checked again, also when it
// is read after the member rejoined, during the stable period or while the
// clients stop: a replacement that can no longer answer then shows that the
// later release came before the member returned.
func TestS15ChecksTheMembersReturnAfterEveryRelease(t *testing.T) {
	h := newS15Run(t, &s15Lab{})
	ctx := t.Context()
	replacement := s15Pod(h.cfg.Namespace, testDrainTarget, testDrainNode)
	replacement.UID, replacement.Status.Phase = testReplacementUID, corev1.PodRunning
	cluster := &databasev1alpha1.CubridCluster{ObjectMeta: metav1.ObjectMeta{Namespace: h.cfg.Namespace,
		Name: haClusterName}}
	for _, obj := range []client.Object{replacement, cluster} {
		if err := h.Client.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	rec := s15DrainRecord()
	t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	rec.UncordonedAt = &t0
	show := func(generation string) {
		t.Helper()
		if err := h.Client.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
			t.Fatal(err)
		}
		cluster.Status.WriteQuarantine = nil
		if generation != "" {
			cluster.Status.WriteQuarantine = &databasev1alpha1.WriteQuarantine{GenerationID: generation,
				Reason:  databasev1alpha1.WriteQuarantinedMemberUnverified,
				Members: []databasev1alpha1.WriteQuarantineMember{{Name: testDrainTarget}}}
		}
		if err := h.Client.Update(ctx, cluster); err != nil {
			t.Fatal(err)
		}
		if !h.observeQuarantine(ctx, rec, time.Now().UTC()) {
			t.Fatal("the quarantine was not read")
		}
	}
	show("g1")
	show("")
	if !rec.returnedAfterRelease || rec.ReleasedBeforeReturn != "" {
		t.Fatalf("returned %t, released before return %q after the first release; want the Running "+
			"replacement counted as returned", rec.returnedAfterRelease, rec.ReleasedBeforeReturn)
	}
	replacement.Status.Phase = corev1.PodFailed
	if err := h.Client.Status().Update(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	show("g2")
	show("")
	if !strings.Contains(rec.ReleasedBeforeReturn, "Failed on node "+testDrainNode) {
		t.Fatalf("released before return = %q after the second release, want the Failed replacement named",
			rec.ReleasedBeforeReturn)
	}
}

// After a release seen after the uncordon, a read of the drained member that
// finds no Pod, or a Pod other than the replacement last read while the node
// was cordoned, does not show which Pod stood there at the release: the one
// the run knew may have run and answered before it went. Whether the release
// came before the member returned is then not known, so the closed path is
// blocked, not failed, and not passed when a later Pod runs.
func TestS15ReturnAfterReleaseIsUnknownWhenTheReplacementChanged(t *testing.T) {
	for name, replacement := range map[string]*corev1.Pod{
		"no Pod":            nil,
		"another Pending":   {Status: corev1.PodStatus{Phase: corev1.PodPending}},
		"another unplaced":  {Status: corev1.PodStatus{Phase: corev1.PodPending}},
		"another Running":   {Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		"another Succeeded": {Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newS15Run(t, &s15Lab{})
			if replacement != nil {
				pod := s15Pod(h.cfg.Namespace, testDrainTarget, testDrainNode)
				if name == "another unplaced" {
					pod.Spec.NodeName = ""
				}
				pod.UID, pod.Status = "later-replacement", replacement.Status
				if err := h.Client.Create(t.Context(), pod); err != nil {
					t.Fatal(err)
				}
			}
			rec := passingS15Record(FaultDrainSlaveNode)
			quarantineS15(rec)
			rec.ReplacementUID = testReplacementUID
			h.observeReturnAfterRelease(t.Context(), rec)
			if rec.ReleaseReturnUnknown == "" || rec.ReleasedBeforeReturn != "" || rec.returnedAfterRelease {
				t.Fatalf("unknown %q, released before return %q, returned %t; want the return not known",
					rec.ReleaseReturnUnknown, rec.ReleasedBeforeReturn, rec.returnedAfterRelease)
			}
			if v := judgeS15(rec, passingS15Clients(), testS15Limits); v.Result != evidence.Blocked {
				t.Fatalf("S15 = %s %q, want blocked", v.Result, v.Reason)
			}
		})
	}
}

// While the node is cordoned the run keeps the UID of the member's
// replacement as last read, the Pod whose return after a release is checked.
func TestS15ObservePendingKeepsTheReplacementLastRead(t *testing.T) {
	h := newS15Run(t, &s15Lab{})
	ctx := t.Context()
	rec := s15DrainRecord()
	for _, uid := range []types.UID{"first-replacement", "second-replacement"} {
		pod := s15Pod(h.cfg.Namespace, testDrainTarget, "")
		pod.UID, pod.Status.Phase = uid, corev1.PodPending
		if err := h.Client.Delete(ctx, pod); client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
		pod.ResourceVersion = ""
		if err := h.Client.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
		if err := h.observePending(ctx, rec, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
		if rec.ReplacementUID != string(uid) {
			t.Fatalf("replacement UID = %q, want %q", rec.ReplacementUID, uid)
		}
	}
}

// A read of the cluster's status shows it at some moment between the
// request and the answer. A quarantine it shows was in force no earlier than
// the request, so it is timed from the request; a release it shows came no
// later than the answer, so it is timed from the answer. Otherwise a
// quarantine released while the answer was on its way would seem in force
// later than it was, and a write acknowledged after the release would be
// judged as acknowledged while the path was closed.
func TestS15TimesAQuarantineReadFromTheRequestAndAReleaseFromTheAnswer(t *testing.T) {
	var requested, answered time.Time
	lab := &s15Lab{get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
		opts ...client.GetOption) error {
		if _, ok := obj.(*databasev1alpha1.CubridCluster); !ok {
			return c.Get(ctx, key, obj, opts...)
		}
		requested = time.Now().UTC()
		time.Sleep(5 * time.Millisecond)
		err := c.Get(ctx, key, obj, opts...)
		time.Sleep(5 * time.Millisecond)
		answered = time.Now().UTC()
		return err
	}}
	h := newS15Run(t, lab)
	ctx := t.Context()
	cluster := &databasev1alpha1.CubridCluster{ObjectMeta: metav1.ObjectMeta{Namespace: h.cfg.Namespace,
		Name: haClusterName}}
	if err := h.Client.Create(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	show := func(q *databasev1alpha1.WriteQuarantine) {
		t.Helper()
		if err := h.Client.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
			t.Fatal(err)
		}
		cluster.Status.WriteQuarantine = q
		if err := h.Client.Update(ctx, cluster); err != nil {
			t.Fatal(err)
		}
	}
	unverified := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason:  databasev1alpha1.WriteQuarantinedMemberUnverified,
		Members: []databasev1alpha1.WriteQuarantineMember{{Name: testDrainTarget}}}
	for name, read := range map[string]func(rec *s15Record){
		"while drained":   func(rec *s15Record) { h.observeQuarantine(ctx, rec, time.Now().UTC()) },
		"while rejoining": func(rec *s15Record) { _, _, _ = h.rejoined(ctx, rec) },
	} {
		t.Run(name, func(t *testing.T) {
			rec := s15DrainRecord()
			show(unverified)
			read(rec)
			if len(rec.WriteQuarantines) != 1 || rec.WriteQuarantines[0].LastSeen.After(requested) {
				t.Fatalf("quarantines = %+v, want one last seen no later than the request at %s",
					rec.WriteQuarantines, requested)
			}
			show(nil)
			read(rec)
			if until := rec.WriteQuarantines[0].Until; until == nil || until.Before(answered) {
				t.Fatalf("released at %v, want no earlier than the answer at %s", until, answered)
			}
		})
	}
}

// A write through a new connection that started within s15ClosureSlack after
// the path was seen closed is judged by when the client recorded its
// acknowledgement, turned to the run's clock, when the run knows it: past the
// slack and no later than a read that still showed the quarantine, it is the
// never-event, as for the clients that keep writing. Within the slack it is
// not judged; with no acknowledgement time it may have been acknowledged
// within the slack and is only recorded.
func TestS15ProbesAreJudgedByTheirAcknowledgementWhenKnown(t *testing.T) {
	slack := s15ClosureSlack
	s15ClosureSlack = 2 * time.Second
	t.Cleanup(func() { s15ClosureSlack = slack })
	t0 := time.Date(2026, 12, 19, 13, 0, 0, 0, time.UTC)
	sec := func(n float64) *time.Time {
		at := t0.Add(time.Duration(n * float64(time.Second)))
		return &at
	}
	unverified := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
	rec := &s15Record{}
	rec.quarantineSeen(unverified, *sec(0))
	rec.readWriteSeenClosed(*sec(1))
	for id, acknowledged := range map[string]*time.Time{"s15n7": sec(4), "s15n8": sec(2.5), "s15n9": nil} {
		rec.Probes = append(rec.Probes, s15Probe{Client: id, StartedAt: *sec(2), AnsweredAt: *sec(5),
			AcknowledgedAt: acknowledged, Outcome: workload.Acknowledged})
	}
	rec.quarantineSeen(unverified, *sec(10))
	if want := []string{"s15n7"}; !slices.Equal(rec.AcknowledgedAfterClosure, want) {
		t.Fatalf("judged by the acknowledgement = %v, want %v", rec.AcknowledgedAfterClosure, want)
	}
	if want := []string{"s15n9"}; !slices.Equal(rec.AcknowledgedAfterClosureUnconfirmed, want) {
		t.Fatalf("recorded without an acknowledgement time = %v, want %v", rec.AcknowledgedAfterClosureUnconfirmed,
			want)
	}
}

// With recovery measured from the uncordon the failover limit given for the
// run is not applied: it is the value measured from the eviction, and the
// contract keeps the closed path's limit unset until its own baselines. A
// run in which writes went on is still judged by it.
func TestJudgeS15LeavesTheFailoverLimitUnsetForRecoveryFromTheUncordon(t *testing.T) {
	rec := passingS15Record(FaultDrainSlaveNode)
	quarantineS15(rec)
	v := judgeS15(rec, passingS15Clients(), testS15Limits)
	if v.Result != evidence.Blocked || !strings.Contains(v.Reason, faults.ReasonTimeLimitUnset) ||
		v.Limits[failoverLimitName] != (faults.Limit{}).String() {
		t.Fatalf("closed path: judgeS15() = %s %q, limits %v; want a baseline with failover_limit unset", v.Result,
			v.Reason, v.Limits)
	}
	v = judgeS15(passingS15Record(FaultDrainSlaveNode), passingS15Clients(), testS15Limits)
	if v.Result != evidence.Pass || v.Limits[failoverLimitName] != testS15Limits.Failover.String() {
		t.Fatalf("writes went on: judgeS15() = %s %q, limits %v; want a pass judged by failover_limit", v.Result,
			v.Reason, v.Limits)
	}
}

// A release the cluster's status records for a quarantine generation that
// no read of the run showed in force, and that was not the last release
// before the drain, is a whole quarantine that started and ended between two
// reads: its reason, whether it closed -rw and when it was released are not
// known, so a slave-node drain is blocked, whichever write path it took.
func TestS15BlocksTheReleaseOfAQuarantineNeverSeen(t *testing.T) {
	release := func(gen string) *databasev1alpha1.WriteQuarantineRelease {
		return &databasev1alpha1.WriteQuarantineRelease{GenerationID: gen,
			Reason: databasev1alpha1.WriteQuarantinedMemberUnverified,
			Method: databasev1alpha1.WriteQuarantineReleasedAutomatically}
	}
	for name, change := range map[string]func(*s15Record){
		"closed path":       quarantineS15,
		"writes went on":    func(*s15Record) {},
		"seen before drain": nil,
	} {
		t.Run(name, func(t *testing.T) {
			rec := passingS15Record(FaultDrainSlaveNode)
			rec.ReleaseBeforeDrain = "released-before-drain"
			if change == nil {
				rec.releaseSeen(release(rec.ReleaseBeforeDrain))
				if v := judgeS15(rec, passingS15Clients(), testS15Limits); v.Result != evidence.Pass ||
					rec.UnseenRelease != "" {
					t.Fatalf("judgeS15() = %s %q, unseen %q; want the release from before the drain ignored",
						v.Result, v.Reason, rec.UnseenRelease)
				}
				return
			}
			change(rec)
			if len(rec.WriteQuarantines) > 0 {
				rec.WriteQuarantines[0].GenerationID = "seen"
				rec.releaseSeen(release("seen"))
			}
			if rec.UnseenRelease != "" {
				t.Fatalf("unseen = %q after the release of a quarantine the run saw", rec.UnseenRelease)
			}
			rec.releaseSeen(release("between-reads"))
			v := judgeS15(rec, passingS15Clients(), testS15Limits)
			if v.Result != evidence.Blocked || !strings.Contains(v.Reason, "between-reads") {
				t.Fatalf("judgeS15() = %s %q; want blocked on the release of generation between-reads", v.Result,
					v.Reason)
			}
		})
	}
}

// A closure of -rw seen after the last read that still showed the
// quarantine is taken back when the next read shows the quarantine
// released: it may have come after the release, so it does not show that
// the quarantine closed the path. A later read that still shows the same
// generation confirms it.
func TestS15TakesBackAClosureSeenAfterTheQuarantinesLastRead(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 14, 0, 0, 0, time.UTC)
	sec := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Second) }
	unverified := &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified}
	rec := &s15Record{Variant: FaultDrainSlaveNode}
	rec.quarantineSeen(unverified, sec(1))
	rec.readWriteSeenClosed(sec(3))
	rec.quarantineSeen(nil, sec(5))
	if rec.ReadWriteClosedAt != nil || rec.WriteQuarantines[0].ReadWriteClosedAt != nil || rec.closedByQuarantine() {
		t.Fatalf("closed at %v, quarantines %+v; want the closure taken back", rec.ReadWriteClosedAt,
			rec.WriteQuarantines)
	}
	rec = &s15Record{Variant: FaultDrainSlaveNode}
	rec.quarantineSeen(unverified, sec(1))
	rec.readWriteSeenClosed(sec(3))
	rec.quarantineSeen(unverified, sec(4))
	rec.quarantineSeen(nil, sec(5))
	if closed := rec.ReadWriteClosedAt; closed == nil || !closed.Equal(sec(3)) || len(rec.closures()) != 1 {
		t.Fatalf("closed at %v, closures %+v; want the closure a later read confirmed kept", closed, rec.closures())
	}
}

// A read of -rw's endpoints that failed while a quarantine kept the path
// closed leaves a gap in which a reopening would not have been seen: the
// run is blocked. A failed read before the closure leaves none.
func TestS15BlocksAnUnreadReadWriteServiceWhileClosed(t *testing.T) {
	lab := &s15Lab{}
	refused := errors.New("the API server refused the list")
	lab.list = func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
			return refused
		}
		return c.List(ctx, list, opts...)
	}
	h := newS15Run(t, lab)
	for name, after := range map[string]time.Duration{"while closed": 10 * time.Second, "before the closure": 0} {
		t.Run(name, func(t *testing.T) {
			rec := passingS15Record(FaultDrainSlaveNode)
			quarantineS15(rec)
			q := &rec.WriteQuarantines[0]
			closed := time.Now().UTC().Add(-after)
			q.From, q.LastSeen = closed.Add(-time.Minute), closed.Add(time.Hour)
			if after > 0 {
				q.ReadWriteClosedAt = &closed
			}
			h.observeEndpoints(t.Context(), rec)
			if len(rec.ReadWriteUnread) != 1 || !strings.Contains(rec.ReadWriteUnreadError, refused.Error()) {
				t.Fatalf("unread %v (%q), want the failed read of -rw recorded", rec.ReadWriteUnread,
					rec.ReadWriteUnreadError)
			}
			v := judgeS15(rec, passingS15Clients(), testS15Limits)
			if blocked := strings.Contains(v.Reason, "endpoints"); blocked != (after > 0) || v.Result != evidence.Blocked {
				t.Fatalf("judgeS15() = %s %q; want blocked on the unread endpoints %t", v.Result, v.Reason, after > 0)
			}
		})
	}
}

// The watch that undoes the cordon when the run's context ends writes the
// uncordon while a step may still read the record: the check of the member's
// return after a release reads it under the same lock (run with -race).
func TestS15ReadsTheUncordonUnderTheLockWhileTheRunEnds(t *testing.T) {
	lab := &s15Lab{}
	h := newS15Run(t, lab, s15Pod("cubrid-lab-ha", testDrainTarget, testDrainNode))
	rec := s15DrainRecord()
	ctx, cancel := context.WithCancel(t.Context())
	if err := (nodeDrain{h: h, rec: rec}).Inject(ctx); err != nil {
		t.Fatal(err)
	}
	released := time.Now().UTC()
	rec.WriteQuarantines = []s15Quarantine{{GenerationID: "g1", From: released, LastSeen: released,
		Until: &released, Ended: s15QuarantineReleased}}
	stop := h.uncordonOnEnd(ctx, rec)
	defer stop()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				h.observeReturnAfterRelease(t.Context(), rec)
			}
		}
	})
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for readDrainNode(t, h).Spec.Unschedulable {
		if time.Now().After(deadline) {
			t.Fatal("the node was still cordoned 2s after the run ended")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	close(done)
	wg.Wait()
	if !rec.Uncordoned || rec.ReleaseReturnUnknown == "" {
		t.Fatalf("uncordoned %t, return %q; want the uncordon and then the member's Pod read as gone",
			rec.Uncordoned, rec.ReleaseReturnUnknown)
	}
}
