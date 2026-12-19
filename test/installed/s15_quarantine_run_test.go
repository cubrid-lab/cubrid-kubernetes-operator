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
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// These tests run the slave-node drain through RunHA with a fixture that
// also plays the Operator's write quarantine (ADR-0005 section 8): when the
// slave's Pod is evicted, the status shows a WriteQuarantinedMemberUnverified
// quarantine naming it and the read-write Service loses its endpoint; once
// the node is schedulable again and the replacement runs, the quarantine is
// released and the endpoint comes back. The clients' histories are written
// on their own clock, which runs testS15ClockSkew ahead of the run's.

// testS15ClockSkew is how far the nodes' clocks run ahead of the run's in
// the quarantine runs, within maxClockOffset.
const testS15ClockSkew = 300 * time.Millisecond

// testS15ReleaseHold is how long after the node is first seen schedulable
// the fixture's replacement waits before it runs and the quarantine is
// released, so that the run reads the quarantine several times after the
// uncordon.
const testS15ReleaseHold = 40 * time.Millisecond

// s15QuarantineRun is what the fixture's quarantine did, on the run's clock.
type s15QuarantineRun struct {
	s *s15Cluster
	// closedAt is when the quarantine started and the endpoint went,
	// uncordonSeenAt when the replacement's node was first seen
	// schedulable, releasedAt when the quarantine was released.
	closedAt, uncordonSeenAt, releasedAt time.Time
	// quarantined is set from closedAt until releasedAt.
	quarantined bool
	// onRelease, when set, plays the Operator's release in place of the
	// fixture's own; it is called once the replacement runs.
	onRelease func(ctx context.Context, c client.WithWatch) error
	// openAckWhileClosed makes s15open acknowledge a write on its open
	// connection after the uncordon, while the quarantine still keeps the
	// read-write path closed.
	openAckWhileClosed bool
	// histories caches each client's history once it was made.
	histories map[string]string
}

// rwSlice is the read-write Service's EndpointSlice with the endpoint of
// the run's read-write Broker.
func rwSlice(namespace string) *discoveryv1.EndpointSlice {
	ready := true
	return &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: haClusterName + "-rw-abcde",
		Namespace: namespace, Labels: map[string]string{discoveryv1.LabelServiceName: haClusterName + "-rw"}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"10.0.0.7"},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: "ha-broker-rw-0"}}}}
}

// newS15QuarantineFixture is newS15Fixture for drain-slave-node with the
// Operator's write quarantine played as described above.
func newS15QuarantineFixture(t *testing.T, cfg HAConfig) (*haFixture, *s15QuarantineRun) {
	t.Helper()
	f, s := newS15Fixture(t, cfg, rwSlice(cfg.Namespace))
	f.clockSkew = testS15ClockSkew
	q := &s15QuarantineRun{s: s, histories: map[string]string{}}
	f.evicted = q.evict
	f.podRead = q.podRead
	f.liveHistory = q.history
	f.clientHook = q.client
	return f, q
}

// setQuarantine stores the quarantine, or none, in the cluster's status.
func (q *s15QuarantineRun) setQuarantine(ctx context.Context, c client.Client,
	wq *databasev1alpha1.WriteQuarantine, released *databasev1alpha1.WriteQuarantineRelease) error {
	cluster := &databasev1alpha1.CubridCluster{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: q.s.f.cfg.Namespace, Name: haClusterName}, cluster); err != nil {
		return err
	}
	cluster.Status.WriteQuarantine = wq
	if released != nil {
		cluster.Status.LastWriteQuarantineRelease = released
	}
	return c.Update(ctx, cluster)
}

// evict plays the eviction as newS15Fixture does and, for the first
// member, the quarantine the Operator starts beside it.
func (q *s15QuarantineRun) evict(ctx context.Context, c client.Client, obj client.Object) error {
	first := len(q.s.evicted) == 0
	if err := q.s.evict(ctx, c, obj); err != nil || !first || obj.GetName() != q.s.pending {
		return err
	}
	now := metav1.Now()
	if err := q.setQuarantine(ctx, c, &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, StartTime: now, Revision: 1,
		Members: []databasev1alpha1.WriteQuarantineMember{{Name: obj.GetName()}}}, nil); err != nil {
		return err
	}
	if err := c.Delete(ctx, rwSlice(q.s.f.cfg.Namespace)); err != nil {
		return err
	}
	q.s.f.mu.Lock()
	q.closedAt, q.quarantined = now.UTC(), true
	q.s.f.mu.Unlock()
	return nil
}

// podRead holds the replacement for testS15ReleaseHold after its node is
// first seen schedulable, then lets it run, releases the quarantine and
// gives the read-write Service its endpoint again.
func (q *s15QuarantineRun) podRead(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
	s := q.s
	if key.Name == s.pending && s.pending != "" {
		node := &corev1.Node{}
		if err := c.Get(ctx, client.ObjectKey{Name: s.pendingNode}, node); err != nil {
			return err
		}
		if node.Spec.Unschedulable {
			return s.podRead(ctx, c, key)
		}
		s.f.mu.Lock()
		if q.uncordonSeenAt.IsZero() {
			q.uncordonSeenAt = time.Now().UTC()
		}
		held := time.Since(q.uncordonSeenAt) < testS15ReleaseHold
		s.f.mu.Unlock()
		if held {
			return nil
		}
	}
	was := s.pending
	if err := s.podRead(ctx, c, key); err != nil || was == "" || s.pending != "" {
		return err
	}
	if q.onRelease != nil {
		if err := q.onRelease(ctx, c); err != nil {
			return err
		}
	} else if err := q.release(ctx, c); err != nil {
		return err
	}
	return nil
}

// release releases the quarantine automatically and gives the read-write
// Service its endpoint again.
func (q *s15QuarantineRun) release(ctx context.Context, c client.WithWatch) error {
	now := metav1.Now()
	if err := q.setQuarantine(ctx, c, nil, &databasev1alpha1.WriteQuarantineRelease{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, ReleaseTime: now,
		Method: databasev1alpha1.WriteQuarantineReleasedAutomatically, Revision: 1}); err != nil {
		return err
	}
	if err := c.Create(ctx, rwSlice(q.s.f.cfg.Namespace)); err != nil {
		return err
	}
	q.s.f.mu.Lock()
	q.releasedAt, q.quarantined = now.UTC(), false
	q.s.f.mu.Unlock()
	return nil
}

// client answers a write through a new connection with a refusal while the
// quarantine keeps the read-write path closed, and the open client's
// history as history does.
func (q *s15QuarantineRun) client(script string) (string, error, bool) {
	q.s.f.mu.Lock()
	quarantined := q.quarantined
	q.s.f.mu.Unlock()
	switch {
	case quarantined && strings.HasPrefix(script, "CLIENT_ID="+s15ProbePrefix):
		id, _, _ := strings.Cut(strings.TrimPrefix(script, "CLIENT_ID="), " ")
		at := time.Now().UTC()
		lines := make([]string, 0, 2)
		for _, e := range []workload.Event{
			{T: at, Client: id, Seq: 1, Op: workload.OpInsert, OpID: id + "-000001", Endpoint: "rw",
				Event: workload.Attempted, Amount: 38, Note: id + "-1"},
			{T: at, Client: id, Seq: 1, Op: workload.OpInsert, OpID: id + "-000001", Endpoint: "rw",
				Event: workload.Failed, Error: "connection refused"}} {
			data, _ := json.Marshal(e)
			lines = append(lines, string(data))
		}
		return strings.Join(lines, "\n") + "\n", nil, true
	case script == "cat /tmp/"+s15OpenClient+".jsonl":
		return q.history(s15OpenClient), nil, true
	}
	return q.s.client(script)
}

// s15Answer is one operation of a client's history: an insert attempted and
// answered at at, on the client's clock.
type s15Answer struct {
	at    time.Time
	event string
}

// s15History is the history of client id's operations, in order, and the
// rows its acknowledged inserts left.
func s15History(id string, answers []s15Answer) (string, []workload.Row) {
	var lines []string
	var rows []workload.Row
	for i, a := range answers {
		seq := i + 1
		opID, note, amount := fmt.Sprintf("%s-%06d", id, seq), fmt.Sprintf("%s-%d", id, seq), seq*37%1000+1
		answer := workload.Event{T: a.at, Client: id, Seq: seq, Op: workload.OpInsert, OpID: opID, Endpoint: "rw",
			Event: a.event}
		if a.event == workload.Failed {
			answer.Error = "connection refused"
		}
		for _, e := range []workload.Event{{T: a.at, Client: id, Seq: seq, Op: workload.OpInsert, OpID: opID,
			Endpoint: "rw", Event: workload.Attempted, Amount: amount, Note: note}, answer} {
			data, _ := json.Marshal(e)
			lines = append(lines, string(data))
		}
		if a.event == workload.Acknowledged {
			rows = append(rows, workload.Row{OpID: opID, Client: id, Seq: seq, Amount: amount, Note: note})
		}
	}
	return strings.Join(lines, "\n") + "\n", rows
}

// history is what client id recorded on its own clock: acknowledged writes
// before the quarantine; for the reconnecting clients refused ones while it
// held and acknowledged ones from 5 ms after its release; for s15open,
// whose connection the quarantine ended, one refused write when it
// started, or, with openAckWhileClosed, one acknowledged 5 ms after the
// uncordon instead.
func (q *s15QuarantineRun) history(id string) string {
	f := q.s.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if h, ok := q.histories[id]; ok {
		return h
	}
	clock := func(t time.Time, d time.Duration) time.Time { return t.Add(f.clockSkew + d) }
	var answers []s15Answer
	for i := range 5 {
		answers = append(answers, s15Answer{clock(q.closedAt, time.Duration(i-10)*time.Millisecond),
			workload.Acknowledged})
	}
	switch {
	case id != s15OpenClient:
		answers = append(answers, s15Answer{clock(q.closedAt, time.Millisecond), workload.Failed},
			s15Answer{clock(q.closedAt, 2*time.Millisecond), workload.Failed})
		for i := range 20 {
			answers = append(answers, s15Answer{clock(q.releasedAt, time.Duration(5+2*i)*time.Millisecond),
				workload.Acknowledged})
		}
	case q.openAckWhileClosed:
		answers = append(answers, s15Answer{clock(q.uncordonSeenAt, 5*time.Millisecond), workload.Acknowledged})
	default:
		answers = append(answers, s15Answer{clock(q.closedAt, time.Millisecond), workload.Failed})
	}
	h, rows := s15History(id, answers)
	f.rows = append(f.rows, rows...)
	q.histories[id] = h
	return h
}

// The first acknowledgement after the release, on the clients' clock: where
// the reconnecting clients recovered.
func (q *s15QuarantineRun) recoveredAt() time.Time {
	return q.releasedAt.Add(testS15ClockSkew + 5*time.Millisecond)
}

// When the write quarantine closes the read-write path during the
// slave-node drain and is released after the member returns, S15 passes on
// the closed path. The clients' clock runs ahead of the run's, so their
// recovery is measured from the uncordon converted to their clock, not from
// the eviction.
func TestRunS15PassesOnTheClosedPath(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	if err := f.runner.RunHA(t.Context(), cfg); err != nil {
		t.Fatalf("RunHA() = %v", err)
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Pass {
		t.Fatalf("S15 = %s %q, want a pass on the closed path", s15.Result, s15.Reason)
	}
	if rec.ReadWriteClosedAt == nil || rec.SQLContinuedAt != nil || len(rec.WriteQuarantines) != 1 ||
		rec.WriteQuarantines[0].Ended != s15QuarantineReleased || len(rec.ClientsAcknowledgedAfterClosure) != 0 ||
		len(rec.AcknowledgedAfterClosure) != 0 {
		t.Fatalf("record = %+v, want one quarantine that closed -rw, was released and saw no write", rec)
	}
	offset := time.Duration(rec.ClockOffsets["node-3"] * float64(time.Second))
	if (offset - testS15ClockSkew).Abs() > 50*time.Millisecond {
		t.Fatalf("client clock offset = %s, want about %s", offset, testS15ClockSkew)
	}
	want := q.recoveredAt().Sub(rec.UncordonedAt.Add(offset)).Round(time.Millisecond).String()
	if s15.Measurements["failoverFrom"] != s15FailoverFromUncordon || s15.Measurements["failoverWithin"] != want {
		t.Fatalf("failoverFrom %v, failoverWithin %v; want measured from the uncordon on the clients' clock: %s",
			s15.Measurements["failoverFrom"], s15.Measurements["failoverWithin"], want)
	}
}

// A write acknowledged on the connection s15open held open, after the
// uncordon but while the quarantine still kept the read-write path closed,
// is the contract's never-event: an empty EndpointSlice does not end the
// sessions already open.
func TestRunS15FailsWhenTheOpenConnectionIsAcknowledgedWhileClosed(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.openAckWhileClosed = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	want := s15OpenClient + " " + s15OpenClient + "-000006"
	if s15.Result != evidence.Fail || len(rec.ClientsAcknowledgedAfterClosure) != 1 ||
		rec.ClientsAcknowledgedAfterClosure[0] != want ||
		!strings.Contains(strings.Join(s15.NeverEvents, "; "), want) {
		t.Fatalf("S15 = %s %q, never-events %v, clientsAcknowledgedAfterClosure %v; want a fail naming %s",
			s15.Result, s15.Reason, s15.NeverEvents, rec.ClientsAcknowledgedAfterClosure, want)
	}
}

// The never-event an acknowledgement while the path was closed makes is in
// the result whatever ends the run after the clients' histories were read:
// here the data rules break too, and the summary still names it.
func TestRunS15KeepsTheClosedPathNeverEventWhenTheDataCheckFails(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.openAckWhileClosed = true
	history := f.liveHistory
	f.liveHistory = func(id string) string {
		h := history(id)
		if id == s15Clients[0] {
			// The first acknowledged write of s15r1 is on no member.
			f.mu.Lock()
			f.rows = slices.DeleteFunc(f.rows, func(r workload.Row) bool { return r.OpID == id+"-000001" })
			f.mu.Unlock()
		}
		return h
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	want := s15OpenClient + " " + s15OpenClient + "-000006"
	if s15.Result != evidence.Fail || !strings.Contains(strings.Join(s15.NeverEvents, "; "), want) {
		t.Fatalf("S15 = %s %q, never-events %v; want a fail whose never-events name %s", s15.Result, s15.Reason,
			s15.NeverEvents, want)
	}
}

// A run that ends during the stable period, before it read the clients'
// histories, still judges the histories it keeps: an acknowledgement on
// the open connection while the path was closed fails it, rather than
// leaving it blocked.
func TestRunS15JudgesTheKeptHistoriesWhenTheRunEndsEarly(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	cfg.StablePeriod = 10 * time.Second
	f, q := newS15QuarantineFixture(t, cfg)
	q.openAckWhileClosed = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q.onRelease = func(ctx context.Context, c client.WithWatch) error {
		time.AfterFunc(300*time.Millisecond, cancel)
		return q.release(ctx, c)
	}
	if err := f.runner.RunHA(ctx, cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	want := s15OpenClient + " " + s15OpenClient + "-000006"
	if rec.ClientsRead || len(rec.ClientHistories) == 0 {
		t.Fatalf("clientsRead %t, %d histories kept; want the run to end before it read them", rec.ClientsRead,
			len(rec.ClientHistories))
	}
	if s15.Result != evidence.Fail || !strings.Contains(strings.Join(s15.NeverEvents, "; "), want) {
		t.Fatalf("S15 = %s %q, never-events %v; want a fail whose never-events name %s", s15.Result, s15.Reason,
			s15.NeverEvents, want)
	}
}
