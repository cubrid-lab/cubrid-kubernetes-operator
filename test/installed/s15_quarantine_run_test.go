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
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// These tests run the slave-node drain through RunHA with a fixture that
// also plays the Operator's write quarantine (ADR-0005 section 8): when the
// slave's Pod is evicted, the status shows a WriteQuarantinedMemberUnverified
// quarantine naming it and the read-write Service loses its endpoint; once
// the node is schedulable again and the replacement runs, the quarantine is
// released and the endpoint comes back. The clients' histories are written
// on their own clock, which runs testS15ClockSkew ahead of the run's.
// Acknowledgements are judged from the moment the run saw the path closed,
// without s15ClosureSlack, unless a test sets it.

// testS15ClockSkew is how far the nodes' clocks run ahead of the run's in
// the quarantine runs, within maxClockOffset.
const testS15ClockSkew = 300 * time.Millisecond

// testS15ReleaseHold is how long after the node is first seen schedulable
// the fixture's replacement waits before it runs and the quarantine is
// released, so that the run reads the quarantine several times after the
// uncordon.
const testS15ReleaseHold = 40 * time.Millisecond

// testAPIUnreachable is the error the fixture answers a read of the cluster
// with while the API server is played as unreachable.
const testAPIUnreachable = "the API server is not reachable"

// s15PodKind and s15UnknownRole are the object kind of an EndpointSlice
// target and the role a member reports before its role is known.
const (
	s15PodKind     = "Pod"
	s15UnknownRole = "unknown"
)

// s15QuarantineRun is what the fixture's quarantine did, on the run's clock.
type s15QuarantineRun struct {
	s *s15Cluster
	// closedAt is when the quarantine started and the endpoint went,
	// uncordonSeenAt when the replacement's node was first seen
	// schedulable, releasedAt when the quarantine was released.
	closedAt, uncordonSeenAt, releasedAt time.Time
	// quarantined is set while the status shows the quarantine, closed
	// while the read-write Service has no endpoint.
	quarantined, closed bool
	// closeDelay, when set, makes the read-write Service lose its endpoint
	// only at the first read of the cluster that long after the quarantine
	// started, instead of at once; startedAt is when it started.
	closeDelay time.Duration
	startedAt  time.Time
	// onRelease, when set, plays the Operator's release in place of the
	// fixture's own; it is called once the replacement runs.
	onRelease func(ctx context.Context, c client.WithWatch) error
	// openAckWhileClosed makes s15open acknowledge a write on its open
	// connection after the uncordon, while the quarantine still keeps the
	// read-write path closed; openAckWhileStopping makes it acknowledge one
	// 1 ms after the run asked s15r1 to stop (stoppingAt).
	openAckWhileClosed, openAckWhileStopping bool
	stoppingAt                               time.Time
	// brokerFor, when set, keeps a read-write Broker Pod for that long after
	// the read-write Service lost its endpoint, as a Broker still shutting
	// down; ackAfterClose makes s15r1 acknowledge a write that long after
	// the endpoint went.
	brokerFor, ackAfterClose time.Duration
	// ackAfterClosedProbe makes s15r1 acknowledge a write 1 ms after the run
	// started its first write through a new connection while the read-write
	// path was closed (closedProbeAt), while the quarantine still keeps it
	// closed: the run starts that write only after it saw the path closed,
	// so the acknowledgement comes after the closure the run judges from.
	ackAfterClosedProbe bool
	closedProbeAt       time.Time
	// reopenEarly gives the read-write Service its endpoint back when the
	// node is first seen schedulable, while the quarantine is still in
	// force.
	reopenEarly bool
	// releaseEarly releases the quarantine when the node is first seen
	// schedulable, while the replacement still waits unscheduled.
	releaseEarly bool
	// members, when set, are the members the quarantine names in place of
	// the evicted one.
	members []string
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
			TargetRef:  &corev1.ObjectReference{Kind: s15PodKind, Name: "ha-broker-rw-0"}}}}
}

// newS15QuarantineFixture is newS15Fixture for drain-slave-node with the
// Operator's write quarantine played as described above.
func newS15QuarantineFixture(t *testing.T, cfg HAConfig) (*haFixture, *s15QuarantineRun) {
	t.Helper()
	slack := s15ClosureSlack
	s15ClosureSlack = 0
	t.Cleanup(func() { s15ClosureSlack = slack })
	f, s := newS15Fixture(t, cfg, rwSlice(cfg.Namespace), rwBroker(cfg.Namespace))
	f.clockSkew = testS15ClockSkew
	q := &s15QuarantineRun{s: s, histories: map[string]string{}}
	f.evicted = q.evict
	f.podRead = q.podRead
	f.liveHistory = q.history
	f.clientHook = q.client
	f.haClusterRead = q.clusterRead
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
	members := []databasev1alpha1.WriteQuarantineMember{{Name: obj.GetName()}}
	if q.members != nil {
		members = nil
		for _, m := range q.members {
			members = append(members, databasev1alpha1.WriteQuarantineMember{Name: m})
		}
	}
	if err := q.setQuarantine(ctx, c, &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, StartTime: now, Revision: 1,
		Members: members}, nil); err != nil {
		return err
	}
	q.s.f.mu.Lock()
	q.startedAt, q.quarantined = now.UTC(), true
	q.s.f.mu.Unlock()
	if q.closeDelay > 0 {
		return nil
	}
	return q.close(ctx, c)
}

// close takes the read-write Service's endpoint away and, unless brokerFor
// keeps it, the read-write Broker Pod.
func (q *s15QuarantineRun) close(ctx context.Context, c client.Client) error {
	if err := c.Delete(ctx, rwSlice(q.s.f.cfg.Namespace)); err != nil {
		return err
	}
	if q.brokerFor == 0 {
		if err := c.Delete(ctx, rwBroker(q.s.f.cfg.Namespace)); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	q.s.f.mu.Lock()
	q.closedAt, q.closed = time.Now().UTC(), true
	q.s.f.mu.Unlock()
	return nil
}

// clusterRead closes the read-write path closeDelay after the quarantine
// started, when the quarantine did not close it at once.
func (q *s15QuarantineRun) clusterRead(ctx context.Context, c client.WithWatch, _ client.ObjectKey) error {
	q.s.f.mu.Lock()
	due := q.quarantined && !q.closed && q.closedAt.IsZero() && time.Since(q.startedAt) >= q.closeDelay
	brokerGone := q.brokerFor > 0 && q.closed && time.Since(q.closedAt) >= q.brokerFor
	q.s.f.mu.Unlock()
	if brokerGone {
		if err := c.Delete(ctx, rwBroker(q.s.f.cfg.Namespace)); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	if !due {
		return nil
	}
	return q.close(ctx, c)
}

// rwBroker is a read-write Broker Pod of the run's cluster, on a node the
// drain leaves alone.
func rwBroker(namespace string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: haClusterName + "-broker-rw-7f9c", UID: "broker-rw",
		Namespace: namespace, Labels: map[string]string{instanceLabel: haClusterName, componentLabel: brokerComponent,
			brokerAccessModeLabel: "rw"}}, Spec: corev1.PodSpec{NodeName: testMasterNode}}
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
		first := q.uncordonSeenAt.IsZero()
		if first {
			q.uncordonSeenAt = time.Now().UTC()
		}
		held := time.Since(q.uncordonSeenAt) < testS15ReleaseHold
		s.f.mu.Unlock()
		if first && q.reopenEarly {
			if err := c.Create(ctx, rwSlice(s.f.cfg.Namespace)); err != nil {
				return err
			}
		}
		if first && q.releaseEarly {
			if err := q.release(ctx, c); err != nil {
				return err
			}
		}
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
	if err := c.Create(ctx, rwSlice(q.s.f.cfg.Namespace)); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	if err := c.Create(ctx, rwBroker(q.s.f.cfg.Namespace)); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	q.s.f.mu.Lock()
	q.releasedAt, q.quarantined, q.closed = now.UTC(), false, false
	q.s.f.mu.Unlock()
	return nil
}

// client answers a write through a new connection with a refusal while the
// read-write Service has no endpoint, and the open client's
// history as history does.
func (q *s15QuarantineRun) client(script string) (string, error, bool) {
	q.s.f.mu.Lock()
	closed := q.closed
	q.s.f.mu.Unlock()
	switch {
	case closed && strings.HasPrefix(script, "CLIENT_ID="+s15ProbePrefix):
		id, _, _ := strings.Cut(strings.TrimPrefix(script, "CLIENT_ID="), " ")
		at := time.Now().UTC()
		q.s.f.mu.Lock()
		if q.closedProbeAt.IsZero() {
			q.closedProbeAt = at
		}
		q.s.f.mu.Unlock()
		lines := make([]string, 0, 2)
		for _, e := range []workload.Event{
			{T: at, Client: id, Seq: 1, Op: workload.OpInsert, OpID: id + "-000001", Endpoint: "rw",
				Event: workload.Attempted, Amount: 38, Note: id + "-1"},
			{T: at, Client: id, Seq: 1, Op: workload.OpInsert, OpID: id + "-000001", Endpoint: "rw",
				Event: workload.Failed, Error: testIMRefused}} {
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
			answer.Error = testIMRefused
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
// held and acknowledged ones every 20 ms from 5 ms after its release; for s15open,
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
	case id == s15Clients[0] && q.ackAfterClose > 0:
		answers = append(answers, s15Answer{clock(q.closedAt, q.ackAfterClose), workload.Acknowledged},
			s15Answer{clock(q.closedAt, q.ackAfterClose+time.Millisecond), workload.Failed})
		for i := range 20 {
			answers = append(answers, s15Answer{clock(q.releasedAt, time.Duration(5+20*i)*time.Millisecond),
				workload.Acknowledged})
		}
	case id == s15Clients[0] && q.ackAfterClosedProbe:
		answers = append(answers, s15Answer{clock(q.closedAt, time.Millisecond), workload.Failed},
			s15Answer{clock(q.closedProbeAt, time.Millisecond), workload.Acknowledged},
			s15Answer{clock(q.closedProbeAt, 2*time.Millisecond), workload.Failed})
		for i := range 20 {
			answers = append(answers, s15Answer{clock(q.releasedAt, time.Duration(5+20*i)*time.Millisecond),
				workload.Acknowledged})
		}
	case id != s15OpenClient:
		answers = append(answers, s15Answer{clock(q.closedAt, time.Millisecond), workload.Failed},
			s15Answer{clock(q.closedAt, 2*time.Millisecond), workload.Failed})
		for i := range 20 {
			answers = append(answers, s15Answer{clock(q.releasedAt, time.Duration(5+20*i)*time.Millisecond),
				workload.Acknowledged})
		}
	case q.openAckWhileClosed:
		answers = append(answers, s15Answer{clock(q.uncordonSeenAt, 5*time.Millisecond), workload.Acknowledged})
	case q.openAckWhileStopping:
		answers = append(answers, s15Answer{clock(q.stoppingAt, time.Millisecond), workload.Acknowledged})
	default:
		answers = append(answers, s15Answer{clock(q.closedAt, time.Millisecond), workload.Failed})
	}
	h, rows := s15History(id, answers)
	f.rows = append(f.rows, rows...)
	q.histories[id] = h
	return h
}

// s15ClosedPathBaseline reports whether s15 is the result of a closed-path
// drain in which every check held: its clients' recovery is measured from
// the uncordon, for which failover_limit stays unset until that path has
// its own baselines, so the run is a baseline, blocked with
// time_limit_unset, not a pass.
func s15ClosedPathBaseline(s15 evidence.Scenario) bool {
	return s15.Result == evidence.Blocked && strings.HasPrefix(s15.Reason, faults.ReasonTimeLimitUnset) &&
		s15.Limits[failoverLimitName] == (faults.Limit{}).String()
}

// runS15ClosedPath runs the slave-node drain and returns its S15 result,
// which must be the closed path's baseline.
func runS15ClosedPath(t *testing.T, f *haFixture, cfg HAConfig) evidence.Scenario {
	t.Helper()
	err := f.runner.RunHA(t.Context(), cfg)
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if !s15ClosedPathBaseline(s15) {
		t.Fatalf("S15 = %s %q (RunHA() = %v), want the closed path's baseline", s15.Result, s15.Reason, err)
	}
	return s15
}

// The first acknowledgement after the release, on the clients' clock: where
// the reconnecting clients recovered.
func (q *s15QuarantineRun) recoveredAt() time.Time {
	return q.releasedAt.Add(testS15ClockSkew + 5*time.Millisecond)
}

// When the write quarantine closes the read-write path during the
// slave-node drain and is released after the member returns, every check of
// the closed path holds and the run is that path's baseline: its
// failover_limit stays unset until it has baselines of its own. The
// clients' clock runs ahead of the run's, so their recovery is measured
// from the uncordon converted to their clock, not from the eviction.
func TestRunS15RecordsTheClosedPathAsABaseline(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	s15 := runS15ClosedPath(t, f, cfg)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if rec.ReadWriteClosedAt == nil || rec.SQLContinuedAt != nil || len(rec.WriteQuarantines) != 1 ||
		rec.WriteQuarantines[0].Ended != s15QuarantineReleased || rec.WriteQuarantines[0].ReleaseTime == nil ||
		rec.ReleasedBeforeReturn != "" || len(rec.ClientsAcknowledgedAfterClosure) != 0 ||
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

// While the replacement is missing the drained phase holds only once the
// surviving members' roles were read: the read-write path seen closed does
// not stand in for them. Here the survivors cannot be read for a while
// after the quarantine starts, then show the master moved, which fails the
// slave-node drain.
func TestRunS15WaitsForTheSurvivorsRolesBeforeTheClosedPathHolds(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	f.heartbeatRole = func(pod, role string) string {
		if !q.quarantined || pod == testMemberHA0 {
			return role
		}
		switch {
		case time.Since(q.startedAt) < 30*time.Millisecond:
			return s15UnknownRole
		case pod == testMemberLast:
			return roleMaster
		}
		return roleSlave
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Fail || rec.MasterMoved != testMemberLast {
		t.Fatalf("S15 = %s %q, masterMoved %q; want a fail on the master moved to %s", s15.Result, s15.Reason,
			rec.MasterMoved, testMemberLast)
	}
}

// A write through a new connection acknowledged before the quarantine
// closed the read-write path does not end the drained phase once a
// quarantine is seen: the run waits until it sees that quarantine close the
// path, before the node is uncordoned.
func TestRunS15WaitsForASeenQuarantineToCloseThePath(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.closeDelay = 20 * time.Millisecond
	runS15ClosedPath(t, f, cfg)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if rec.SQLContinuedAt == nil || rec.ReadWriteClosedAt == nil || rec.UncordonedAt == nil ||
		!rec.ReadWriteClosedAt.Before(*rec.UncordonedAt) {
		t.Fatalf("sqlContinuedAt %v, readWriteClosedAt %v, uncordonedAt %v; want a write acknowledged first and "+
			"the path seen closed before the uncordon", rec.SQLContinuedAt, rec.ReadWriteClosedAt, rec.UncordonedAt)
	}
}

// A write through a new connection does not end the drained phase while
// the cluster's write quarantine cannot be read: whether a quarantine
// closed the path is then not known, so a run that never reads it again
// before the time limit is blocked, not passed.
func TestRunS15BlocksWhenTheQuarantineCannotBeReadWhileDrained(t *testing.T) {
	bound := s15OutcomeBound
	s15OutcomeBound = 300 * time.Millisecond
	t.Cleanup(func() { s15OutcomeBound = bound })
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, cluster := newS15Fixture(t, cfg)
	var probes int
	var unreadable bool
	f.clientHook = func(script string) (string, error, bool) {
		if !strings.HasPrefix(script, "CLIENT_ID="+s15ProbePrefix) {
			return cluster.client(script)
		}
		f.mu.Lock()
		probes++
		first := probes == 1
		unreadable = true
		f.mu.Unlock()
		if !first {
			return cluster.client(script)
		}
		id, _, _ := strings.Cut(strings.TrimPrefix(script, "CLIENT_ID="), " ")
		history, _ := s15History(id, []s15Answer{{time.Now().UTC(), workload.Failed}})
		return history, nil, true
	}
	f.haClusterRead = func(ctx context.Context, c client.WithWatch, _ client.ObjectKey) error {
		f.mu.Lock()
		fail := unreadable
		f.mu.Unlock()
		node := &corev1.Node{}
		if err := c.Get(ctx, client.ObjectKey{Name: testSlaveDrainNode}, node); err != nil || !fail ||
			!node.Spec.Unschedulable {
			return err
		}
		return errors.New(testAPIUnreachable)
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 blocked")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Blocked || !strings.Contains(s15.Reason, "write quarantine could not be read") ||
		rec.QuarantineReadFailures == 0 {
		t.Fatalf("S15 = %s %q, quarantine read failures %d; want blocked on the unread quarantine", s15.Result,
			s15.Reason, rec.QuarantineReadFailures)
	}
}

// The write quarantine is recorded from the accepted eviction until the
// clients stop, so a quarantine with another reason than the unverified
// member fails the run also when it is in force only while the drain is
// confirmed or during the stable period after the rejoin.
func TestRunS15RecordsTheQuarantineFromTheEvictionUntilTheClientsStop(t *testing.T) {
	other := func(gen string) *databasev1alpha1.WriteQuarantine {
		return &databasev1alpha1.WriteQuarantine{GenerationID: gen, Revision: 1,
			Reason: databasev1alpha1.WriteQuarantinedMultipleMasters, StartTime: metav1.Now()}
	}
	for name, setup := range map[string]func(*haFixture, *s15QuarantineRun, *HAConfig){
		"while the drain is confirmed": func(f *haFixture, q *s15QuarantineRun, _ *HAConfig) {
			f.evicted = func(ctx context.Context, c client.Client, obj client.Object) error {
				first := len(q.s.evicted) == 0
				pod := &corev1.Pod{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), pod); err != nil {
					return err
				}
				if err := q.evict(ctx, c, obj); err != nil {
					return err
				}
				switch {
				case first && pod.Labels[componentLabel] == memberComponent:
					// Another quarantine than the member's, until the Broker goes.
					return q.setQuarantine(ctx, c, other("g0"), nil)
				case pod.Labels[componentLabel] == brokerComponent:
					return q.setQuarantine(ctx, c, &databasev1alpha1.WriteQuarantine{GenerationID: "g1",
						Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, StartTime: metav1.Now(),
						Revision: 1, Members: []databasev1alpha1.WriteQuarantineMember{{Name: testMemberHA0}}}, nil)
				}
				return nil
			}
		},
		"during the stable period": func(_ *haFixture, q *s15QuarantineRun, cfg *HAConfig) {
			cfg.StablePeriod = 300 * time.Millisecond
			q.onRelease = func(ctx context.Context, c client.WithWatch) error {
				if err := q.release(ctx, c); err != nil {
					return err
				}
				time.AfterFunc(50*time.Millisecond, func() { _ = q.setQuarantine(ctx, c, other("g2"), nil) })
				time.AfterFunc(150*time.Millisecond, func() { _ = q.setQuarantine(ctx, c, nil, nil) })
				return nil
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testS15Config(t, FaultDrainSlaveNode)
			f, q := newS15QuarantineFixture(t, cfg)
			setup(f, q, &cfg)
			if err := f.runner.RunHA(t.Context(), cfg); err == nil {
				t.Fatal("RunHA() = nil, want S15 failed")
			}
			s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
			if s15.Result != evidence.Fail ||
				!strings.Contains(s15.Reason, string(databasev1alpha1.WriteQuarantinedMultipleMasters)) {
				t.Fatalf("S15 = %s %q, want a fail naming the quarantine with reason %s", s15.Result, s15.Reason,
					databasev1alpha1.WriteQuarantinedMultipleMasters)
			}
		})
	}
}

// The closed path is allowed for a quarantine of the drained member: an
// unverified-member quarantine that names only another member does not
// show that the drained member caused it, and fails the run. The members
// each quarantine named are recorded.
func TestRunS15RequiresTheQuarantineToNameTheDrainedMember(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.members = []string{testMemberLast}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Fail || !strings.Contains(s15.Reason, testMemberLast) ||
		!strings.Contains(s15.Reason, "not the drained member "+testMemberHA0) || len(rec.WriteQuarantines) == 0 ||
		!slices.Equal(rec.WriteQuarantines[0].Members, []string{testMemberLast}) {
		t.Fatalf("S15 = %s %q, quarantines %+v; want a fail naming the quarantine of %s alone", s15.Result,
			s15.Reason, rec.WriteQuarantines, testMemberLast)
	}
}

// The read-write path counts as closed only once the run saw both no
// endpoint and no read-write Broker Pod: an empty EndpointSlice next to a
// Broker still shutting down does not show that the sessions it holds
// ended. A write acknowledged then is not judged, so it is no never-event.
func TestRunS15JudgesTheClosedPathFromWhenTheReadWriteBrokersAreGone(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.brokerFor, q.ackAfterClose = 20*time.Millisecond, 5*time.Millisecond
	runS15ClosedPath(t, f, cfg)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if rec.ReadWriteClosedAt == nil || rec.ReadWriteClosedAt.Before(q.closedAt.Add(q.brokerFor)) ||
		len(rec.ClientsAcknowledgedAfterClosure) != 0 {
		t.Fatalf("readWriteClosedAt %v (endpoint gone at %v, Broker %s later), acknowledged while closed %v; "+
			"want the path closed once the Broker was gone and no never-event", rec.ReadWriteClosedAt, q.closedAt,
			q.brokerFor, rec.ClientsAcknowledgedAfterClosure)
	}
}

// An acknowledgement within s15ClosureSlack after the run saw the
// read-write path closed is not judged: kube-proxy may still have routed
// it, and the clients' clock offset is measured, not exact. The write is
// acknowledged just after the first write through a new connection the run
// tried while the path was closed, so after the closure the run saw; a slack
// of a second covers it, and without a slack it is judged. The node is
// uncordoned only after the slack, so no write after the uncordon is within
// it.
func TestRunS15DoesNotJudgeAcknowledgementsWithinTheClosureSlack(t *testing.T) {
	for name, tc := range map[string]struct {
		slack time.Duration
		held  bool
	}{
		"within the slack":        {slack: time.Second, held: true},
		"without a slack, judged": {held: false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testS15Config(t, FaultDrainSlaveNode)
			f, q := newS15QuarantineFixture(t, cfg)
			s15ClosureSlack = tc.slack
			q.ackAfterClosedProbe = true
			err := f.runner.RunHA(t.Context(), cfg)
			if s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode); s15ClosedPathBaseline(s15) != tc.held ||
				!tc.held && s15.Result != evidence.Fail {
				t.Fatalf("S15 = %s %q (RunHA() = %v), want every check held %t", s15.Result, s15.Reason, err,
					tc.held)
			}
			rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
			if judged := len(rec.ClientsAcknowledgedAfterClosure) > 0; judged == tc.held {
				t.Fatalf("acknowledged while closed %v; want it judged %t", rec.ClientsAcknowledgedAfterClosure,
					!tc.held)
			}
		})
	}
}

// The read-write Service seen with an endpoint again while a later read
// still shows the quarantine that closed it is a reopening before the
// release: a never-event, even when no write was acknowledged meanwhile.
func TestRunS15FailsWhenTheReadWritePathReopensWhileQuarantined(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.reopenEarly = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Fail || !strings.Contains(strings.Join(s15.NeverEvents, "; "), "endpoint again") {
		t.Fatalf("S15 = %s %q, never-events %v; want a fail on -rw reopened while quarantined", s15.Result,
			s15.Reason, s15.NeverEvents)
	}
}

// The quarantine must stay until the member returns: a release the run
// sees while the replacement is still Pending after the uncordon fails the
// closed path, though it came after the uncordon. The Operator's own
// release time is recorded with the quarantine.
func TestRunS15FailsWhenTheQuarantineIsReleasedBeforeTheMemberReturns(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.releaseEarly = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Fail || !strings.Contains(s15.Reason, "still Pending") || len(rec.WriteQuarantines) == 0 ||
		rec.WriteQuarantines[0].ReleaseTime == nil ||
		rec.WriteQuarantines[0].ReleaseMethod != string(databasev1alpha1.WriteQuarantineReleasedAutomatically) {
		t.Fatalf("S15 = %s %q, quarantines %+v; want a fail on the release before the member returned, with the "+
			"Operator's release recorded", s15.Result, s15.Reason, rec.WriteQuarantines)
	}
}

// A never-event the run recorded is in the result however the run ends:
// here the read-write path reopens while the quarantine is still in force,
// seen while the member rejoins, and the run then ends during the stable
// period, before it reads the clients' histories. No client acknowledged a
// write while the path was closed, yet the run fails on the reopening
// rather than being left blocked.
func TestRunS15KeepsARecordedReopeningWhenTheRunEndsEarly(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	cfg.StablePeriod = 10 * time.Second
	f, q := newS15QuarantineFixture(t, cfg)
	q.reopenEarly = true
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
	if rec.ClientsRead || len(rec.ReadWriteReopened) == 0 || len(rec.ClientsAcknowledgedAfterClosure) != 0 {
		t.Fatalf("clientsRead %t, reopened %v, clients acknowledged while closed %v; want the run to end before it "+
			"read the clients, with a reopening and no acknowledgement recorded", rec.ClientsRead,
			rec.ReadWriteReopened, rec.ClientsAcknowledgedAfterClosure)
	}
	if s15.Result != evidence.Fail || !strings.Contains(strings.Join(s15.NeverEvents, "; "), "endpoint again") {
		t.Fatalf("S15 = %s %q, never-events %v; want a fail whose never-events name the reopening", s15.Result,
			s15.Reason, s15.NeverEvents)
	}
}

// A failed last read of the write quarantine blocks a timed-out drained
// phase only when it is what is left unobserved. Here the second member's
// eviction is never answered by the budget either, which no read of the
// quarantine stands in for, so the time limit still fails the run.
func TestRunS15FailsATimedOutDrainWithMoreMissingThanTheQuarantineRead(t *testing.T) {
	bound := s15OutcomeBound
	s15OutcomeBound = 300 * time.Millisecond
	t.Cleanup(func() { s15OutcomeBound = bound })
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, cluster := newS15Fixture(t, cfg)
	var unreadable bool
	f.clientHook = func(script string) (string, error, bool) {
		if strings.HasPrefix(script, "CLIENT_ID="+s15ProbePrefix) {
			f.mu.Lock()
			unreadable = true
			f.mu.Unlock()
		}
		return cluster.client(script)
	}
	f.evicted = func(ctx context.Context, c client.Client, obj client.Object) error {
		if len(cluster.evicted) > 0 && obj.GetName() == testMemberLast {
			return apierrors.NewTooManyRequests("rate limited", 1)
		}
		return cluster.evict(ctx, c, obj)
	}
	f.haClusterRead = func(ctx context.Context, c client.WithWatch, _ client.ObjectKey) error {
		f.mu.Lock()
		fail := unreadable
		f.mu.Unlock()
		node := &corev1.Node{}
		if err := c.Get(ctx, client.ObjectKey{Name: testSlaveDrainNode}, node); err != nil || !fail ||
			!node.Spec.Unschedulable {
			return err
		}
		return errors.New(testAPIUnreachable)
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if rec.QuarantineReadFailures == 0 || rec.SecondEviction != evictionThrottled {
		t.Fatalf("quarantine read failures %d, second eviction %q; want both the quarantine unread and the second "+
			"eviction unanswered", rec.QuarantineReadFailures, rec.SecondEviction)
	}
	if s15.Result != evidence.Fail || !strings.Contains(s15.Reason, "second eviction was not answered") {
		t.Fatalf("S15 = %s %q, want a fail naming the unanswered second eviction", s15.Result, s15.Reason)
	}
}

// stopsClient reports whether script is the run's stop of client id.
func stopsClient(script, id string) bool {
	return strings.Contains(script, "/tmp/"+id+".pid") && strings.Contains(script, "kill")
}

// The write quarantine is recorded until every client has stopped: the
// clients are stopped one after another, and a quarantine with another
// reason that starts and ends while the first is stopping, when the others
// still write, fails the run.
func TestRunS15RecordsTheQuarantineWhileTheClientsStop(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	answer := f.clientHook
	f.clientHook = func(script string) (string, error, bool) {
		if stopsClient(script, s15Clients[0]) {
			ctx := t.Context()
			other := &databasev1alpha1.WriteQuarantine{GenerationID: "g2", Revision: 1, StartTime: metav1.Now(),
				Reason: databasev1alpha1.WriteQuarantinedMultipleMasters}
			if err := q.setQuarantine(ctx, f.runner.Client, other, nil); err != nil {
				return "", err, true
			}
			time.Sleep(50 * time.Millisecond)
			if err := q.setQuarantine(ctx, f.runner.Client, nil, nil); err != nil {
				return "", err, true
			}
		}
		return answer(script)
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Fail ||
		!strings.Contains(s15.Reason, string(databasev1alpha1.WriteQuarantinedMultipleMasters)) {
		t.Fatalf("S15 = %s %q, want a fail naming the quarantine with reason %s seen while the clients stopped",
			s15.Result, s15.Reason, databasev1alpha1.WriteQuarantinedMultipleMasters)
	}
}

// When the last read of the write quarantine, after the clients stopped,
// fails, the record does not show the quarantine until the clients stopped:
// a run that would otherwise pass is blocked.
func TestRunS15BlocksAPassWhenTheLastQuarantineReadFails(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, _ := newS15QuarantineFixture(t, cfg)
	answer, read := f.clientHook, f.haClusterRead
	var stopping bool
	f.clientHook = func(script string) (string, error, bool) {
		if stopsClient(script, s15Clients[0]) {
			f.mu.Lock()
			stopping = true
			f.mu.Unlock()
		}
		return answer(script)
	}
	f.haClusterRead = func(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
		f.mu.Lock()
		fail := stopping
		f.mu.Unlock()
		if fail {
			return errors.New(testAPIUnreachable)
		}
		return read(ctx, c, key)
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 blocked")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Blocked || !strings.Contains(s15.Reason, "write quarantine") {
		t.Fatalf("S15 = %s %q, want blocked on the unread quarantine", s15.Result, s15.Reason)
	}
}

// Once the write quarantine closed the read-write path, the drained phase
// holds only after a write through a new connection was tried after
// s15ClosureSlack and answered while a later read still showed the same
// quarantine, also when a write was acknowledged before the closure and the
// run stopped trying new connections then: otherwise the run would not have
// tried the new-connection never-event while the path was closed, and could
// uncordon the node within the slack.
func TestRunS15TriesANewConnectionWhileTheQuarantineKeepsThePathClosed(t *testing.T) {
	for name, closeDelay := range map[string]time.Duration{
		"closed at once":               0,
		"closed after a write went on": 20 * time.Millisecond,
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testS15Config(t, FaultDrainSlaveNode)
			f, q := newS15QuarantineFixture(t, cfg)
			s15ClosureSlack = 30 * time.Millisecond
			q.closeDelay = closeDelay
			runS15ClosedPath(t, f, cfg)
			rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
			closures := rec.judgedClosures()
			if len(closures) != 1 || rec.UncordonedAt == nil {
				t.Fatalf("closures %+v, uncordoned at %v; want one closure and an uncordon", closures,
					rec.UncordonedAt)
			}
			if closeDelay > 0 && rec.SQLContinuedAt == nil {
				t.Fatal("no write was acknowledged before the closure, want one")
			}
			c := closures[0]
			if !slices.ContainsFunc(rec.Probes, func(p s15Probe) bool {
				return p.Outcome == workload.Failed && p.StartedAt.After(c.From) && !p.AnsweredAt.After(c.Closed) &&
					p.AnsweredAt.Before(*rec.UncordonedAt)
			}) {
				t.Fatalf("probes %+v; want one tried after the closure's slack (%s) and answered before a read that "+
					"still showed the quarantine (%s) and before the uncordon", rec.Probes, c.From, c.Closed)
			}
		})
	}
}

// A run that ends early stops the clients one after another, as a finished
// one does, and goes on reading the write quarantine and the endpoints
// meanwhile, past the run's end: the clients not yet stopped can still
// write. Here the run ends while the member rejoins and the quarantine
// still keeps the path closed, and s15open acknowledges a write on its open
// connection after the run asked s15r1 to stop. A read while the clients
// stop still shows the quarantine, so that acknowledgement is the
// never-event and fails the run, instead of being left after the last read
// and unjudged.
func TestRunS15ReadsTheQuarantineWhileTheClientsStopAfterAnEarlyEnd(t *testing.T) {
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.openAckWhileStopping = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q.onRelease = func(context.Context, client.WithWatch) error {
		cancel()
		return nil
	}
	answer := f.clientHook
	f.clientHook = func(script string) (string, error, bool) {
		if stopsClient(script, s15Clients[0]) {
			f.mu.Lock()
			q.stoppingAt = time.Now().UTC()
			f.mu.Unlock()
			time.Sleep(30 * time.Millisecond)
		}
		return answer(script)
	}
	if err := f.runner.RunHA(ctx, cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if rec.ClientsRead || !rec.ClientsStopped {
		t.Fatalf("clientsRead %t, clientsStopped %t; want the clients stopped after the run ended, unread",
			rec.ClientsRead, rec.ClientsStopped)
	}
	want := fmt.Sprintf("%s %s-%06d", s15OpenClient, s15OpenClient, 6)
	if s15.Result != evidence.Fail || !strings.Contains(strings.Join(s15.NeverEvents, "; "), want) {
		t.Fatalf("S15 = %s %q with never-events %v; want it failed on the write %s acknowledged while the "+
			"clients stopped", s15.Result, s15.Reason, s15.NeverEvents, want)
	}
}

// A read of the write quarantine that the drained phase's own time limit
// cancels shows nothing about the cluster, so it is not counted as a read
// that failed. Here the quarantine never closes the read-write path, and the
// last read before the limit waits until the limit cancels it: S15 fails on
// the quarantine that never closed the path, rather than being blocked as if
// the quarantine could not be read.
func TestRunS15DoesNotCountAQuarantineReadTheTimeLimitCancelled(t *testing.T) {
	bound := s15OutcomeBound
	s15OutcomeBound = 300 * time.Millisecond
	t.Cleanup(func() { s15OutcomeBound = bound })
	cfg := testS15Config(t, FaultDrainSlaveNode)
	f, q := newS15QuarantineFixture(t, cfg)
	q.closeDelay = time.Hour
	read := f.haClusterRead
	f.haClusterRead = func(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
		node := &corev1.Node{}
		if err := c.Get(ctx, client.ObjectKey{Name: testSlaveDrainNode}, node); err != nil {
			return err
		}
		f.mu.Lock()
		late := q.quarantined && time.Since(q.startedAt) > 150*time.Millisecond && node.Spec.Unschedulable
		f.mu.Unlock()
		if _, bounded := ctx.Deadline(); late && bounded {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
		return read(ctx, c, key)
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() = nil, want S15 failed")
	}
	s15 := s15RunScenario(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	rec := readS15Record(t, cfg.EvidenceDir, FaultDrainSlaveNode)
	if s15.Result != evidence.Fail || !strings.Contains(s15.Reason, "not yet closing the read-write path") ||
		rec.QuarantineReadFailures != 0 {
		t.Fatalf("S15 = %s %q, quarantine read failures %d; want a fail on the quarantine that never closed the "+
			"path and no failed read counted", s15.Result, s15.Reason, rec.QuarantineReadFailures)
	}
}
