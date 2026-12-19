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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

const (
	// FaultDrainSlaveNode and FaultDrainMasterNode select S15 after LAB01:
	// the node of a slave, or of the master, is cordoned and the run's own
	// Pods on it are evicted through the Eviction API, as a drain does. Each
	// is also the S15 variant the result is recorded under.
	FaultDrainSlaveNode  = "drain-slave-node"
	FaultDrainMasterNode = "drain-master-node"
	s15ID                = "S15"
	s15LanePrefix        = "lab-installed-ha-s15-"
	// s15Topology is the contract's variant whose expectations a drain on
	// the lab carries: every member's volume is bound to its node, so the
	// evicted member has nowhere else to run.
	s15Topology = "no-spare-node"
	// drainLimitName is the contract's limit from the drain's start until
	// it finishes or is refused.
	drainLimitName   = "drain_limit"
	stablePeriodName = "stable_period"
	// The outcomes of an eviction request: allowed, refused by a
	// PodDisruptionBudget, refused by the API server's rate limit, or any
	// other answer.
	evictionEvicted    = "evicted"
	evictionPDBBlocked = "pdb-blocked"
	evictionThrottled  = "throttled"
	evictionError      = "error"
	// evictMember and evictBroker are the kinds of Pod the lane evicts.
	evictMember = "member"
	evictBroker = "broker"
	// The labels the Operator puts on the Pods of a cluster.
	instanceLabel   = "app.kubernetes.io/instance"
	componentLabel  = "app.kubernetes.io/component"
	memberComponent = "database"
	hostnameLabel   = "kubernetes.io/hostname"
	// brokerAccessModeLabel tells a read-write Broker Pod from a read-only
	// one.
	brokerAccessModeLabel = "database.cubrid.io/broker-access-mode"
	// s15OpenClient keeps one application connection open through the drain
	// and stops at its first error, so that what happens to an
	// already-open connection is recorded; s15ProbePrefix starts the client
	// ID of each new connection's write.
	s15OpenClient  = "s15open"
	s15ProbePrefix = "s15n"
)

// s15Clients write through the read-write Service during the drain and
// reconnect after an error.
var s15Clients = []string{"s15r1", "s15r2"}

// The run's own bounds on the steps of S15; they are not the contract's
// limits, which judge the result. Confirm covers the member's termination
// grace period of 120 seconds and the Brokers' moves. Tests shorten them.
var (
	s15ConfirmBound = 6 * time.Minute
	s15OutcomeBound = 5 * time.Minute
	s15CleanupBound = 2 * time.Minute
	s15RejoinBound  = 10 * time.Minute
)

// s15Quarantine is one write quarantine the cluster's status showed, with
// one reason, from when it was first seen until it was no longer seen.
type s15Quarantine struct {
	GenerationID string `json:"generationID,omitempty"`
	Reason       string `json:"reason"`
	// Members are the members the quarantine named (status.writeQuarantine
	// .members), sorted.
	Members []string  `json:"members,omitempty"`
	From    time.Time `json:"from"`
	// LastSeen is the last read that still showed it. ReadWriteClosedAt is
	// when the read-write path was first seen closed while it was shown: the
	// Service without an endpoint and no read-write Broker Pod.
	LastSeen          time.Time  `json:"lastSeen"`
	ReadWriteClosedAt *time.Time `json:"readWriteClosedAt,omitempty"`
	Until             *time.Time `json:"until,omitempty"`
	// Ended says how the entry ended: s15QuarantineReleased when a read saw
	// no quarantine, s15QuarantineReasonChanged when the same quarantine
	// (same generation) was seen with another reason,
	// s15QuarantineMembersChanged when it was seen with the same reason and
	// other members, s15QuarantineReplaced
	// when a read saw another generation. A replaced quarantine was released
	// between two reads at a time the run did not see, so Until is only when
	// the replacement was first seen.
	Ended string `json:"ended,omitempty"`
	// ReleaseTime and ReleaseMethod are the release the cluster's status
	// recorded for this generation (status.lastWriteQuarantineRelease), as
	// first read after the entry ended. ReleaseTime is on the Operator's
	// clock, which the run does not measure, so it is recorded, not judged.
	ReleaseTime   *time.Time `json:"releaseTime,omitempty"`
	ReleaseMethod string     `json:"releaseMethod,omitempty"`
}

const (
	s15QuarantineReleased       = "released"
	s15QuarantineReasonChanged  = "reasonChanged"
	s15QuarantineMembersChanged = "membersChanged"
	s15QuarantineReplaced       = "replacedByNewGeneration"
)

// s15Continued reports whether an entry that ended so is followed by the
// same quarantine (same generation) under another reason or other members.
func s15Continued(ended string) bool {
	return ended == s15QuarantineReasonChanged || ended == s15QuarantineMembersChanged
}

// s15Eviction is one eviction request and the API server's answer.
type s15Eviction struct {
	Pod  string `json:"pod"`
	UID  string `json:"uid"`
	Kind string `json:"kind"`
	Node string `json:"node"`
	// Second is set on the eviction of another member while the drained one
	// is missing, which the PodDisruptionBudget must refuse.
	Second      bool      `json:"second,omitempty"`
	RequestedAt time.Time `json:"requestedAt"`
	AnsweredAt  time.Time `json:"answeredAt"`
	// Code is the HTTP status of the answer, 0 when there was none.
	Code    int32  `json:"code"`
	Outcome string `json:"outcome"`
	Message string `json:"message,omitempty"`
}

// s15Budget is a PodDisruptionBudget of the cluster as read before the drain.
type s15Budget struct {
	Name               string `json:"name"`
	MaxUnavailable     string `json:"maxUnavailable,omitempty"`
	UnhealthyPolicy    string `json:"unhealthyPodEvictionPolicy,omitempty"`
	DisruptionsAllowed int32  `json:"disruptionsAllowed"`
	ExpectedPods       int32  `json:"expectedPods"`
	CurrentHealthy     int32  `json:"currentHealthy"`
}

// s15Endpoints is the endpoint list of a Service when it changed.
type s15Endpoints struct {
	T       time.Time `json:"t"`
	Service string    `json:"service"`
	// Ready names each endpoint's Pod with whether it is ready.
	Endpoints []string `json:"endpoints"`
}

// s15Probe is one write through a new connection to the read-write Service.
type s15Probe struct {
	Client     string    `json:"client"`
	StartedAt  time.Time `json:"startedAt"`
	AnsweredAt time.Time `json:"answeredAt"`
	// AcknowledgedAt is, for an acknowledged write, when its client recorded
	// the acknowledgement, turned to the run's clock with the client node's
	// measured offset and kept within StartedAt and AnsweredAt; nil when the
	// run does not know it.
	AcknowledgedAt *time.Time `json:"acknowledgedAt,omitempty"`
	Outcome        string     `json:"outcome"`
	Error          string     `json:"error,omitempty"`
}

// s15OpenConnection is what happened to the one connection s15OpenClient
// held open. Whether and when it ended is recorded, not judged: an evicted
// Broker's connections end. Its SQL history is mandatory evidence, because its
// acknowledged writes go into the data rules: ReadError says why it could not
// be read or kept, and Insufficient why what was read is not the complete
// history of s15OpenClient; RawFile keeps the bytes read when either is set.
// Diagnostics, the connection diagnostics file, is optional and judges nothing.
type s15OpenConnection struct {
	Acknowledged int        `json:"acknowledged"`
	EndedAt      *time.Time `json:"endedAt,omitempty"`
	EndedBy      string     `json:"endedBy,omitempty"`
	OpenAtEnd    bool       `json:"openAtEnd"`
	ReadError    string     `json:"readError,omitempty"`
	Events       int        `json:"events"`
	Insufficient string     `json:"insufficientEvidence,omitempty"`
	RawFile      string     `json:"rawFile,omitempty"`
	Diagnostics  string     `json:"diagnosticsFile,omitempty"`
}

// s15HistoryProblem says why the SQL history of s15OpenClient cannot show
// that none of its acknowledged writes was lost, or "".
func s15HistoryProblem(o *s15OpenConnection) string {
	switch {
	case o == nil:
		return "the SQL history of the open-connection client " + s15OpenClient + " was not read"
	case o.ReadError != "":
		return "the SQL history of the open-connection client " + s15OpenClient + " could not be read or kept: " +
			o.ReadError
	case o.Insufficient != "":
		return "the SQL history of the open-connection client " + s15OpenClient + " is not complete: " +
			o.Insufficient
	}
	return ""
}

// s15Record is the evidence of an S15 run besides the fault timeline.
type s15Record struct {
	Variant  string `json:"variant"`
	Topology string `json:"topology"`
	Master   string `json:"master"`
	// TargetPod is the member whose node is drained, SecondMember the member
	// whose eviction must then be refused, on SecondNode.
	TargetPod    imageIdentity `json:"targetPod"`
	TargetNode   string        `json:"targetNode"`
	SecondMember string        `json:"secondMember"`
	SecondNode   string        `json:"secondNode,omitempty"`
	// Volumes are the persistent volumes of the target member, each bound
	// to TargetNode; SpareNodes the schedulable nodes that run no member.
	Volumes       []string        `json:"volumes,omitempty"`
	SpareNodes    []string        `json:"spareNodes"`
	BudgetsBefore []s15Budget     `json:"budgetsBefore,omitempty"`
	MembersBefore []imageIdentity `json:"membersBefore"`
	MembersAfter  []imageIdentity `json:"membersAfter"`
	// CordonedByRun is set when this run made the node unschedulable, and
	// only then does the run make it schedulable again: a node cordoned
	// before the run is refused and left as it was.
	CordonRequested bool       `json:"cordonRequested"`
	CordonedByRun   bool       `json:"cordonedByRun"`
	CordonedAt      *time.Time `json:"cordonedAt,omitempty"`
	Uncordoned      bool       `json:"uncordoned"`
	UncordonedAt    *time.Time `json:"uncordonedAt,omitempty"`
	UncordonError   string     `json:"uncordonError,omitempty"`
	UncordonedBy    string     `json:"uncordonedBy,omitempty"`
	// ForeignCordon is set when the run never cordoned the node and found it
	// cordoned under another mark: not the run's cordon, left as it is.
	ForeignCordon string        `json:"foreignCordon,omitempty"`
	Evictions     []s15Eviction `json:"evictions"`
	// ForeignEvictions are Pods the run was about to evict that are not its
	// own; none was sent to the API, and any fails the result.
	ForeignEvictions []string   `json:"foreignEvictionsRefused,omitempty"`
	PodDeletedAt     *time.Time `json:"podDeletedAt,omitempty"`
	// DrainFinishedAt is when the member's Pod and every Broker Pod of the
	// run had left the node.
	DrainFinishedAt *time.Time `json:"drainFinishedAt,omitempty"`
	// PendingAt is when the member's replacement was first seen Pending and
	// unscheduled, with the scheduler's message.
	PendingAt      *time.Time `json:"pendingAt,omitempty"`
	PendingMessage string     `json:"pendingMessage,omitempty"`
	// ReplacementUID is the UID of the member's replacement as last read
	// unscheduled while the node was cordoned: the Pod whose return is
	// checked after a release.
	ReplacementUID string `json:"replacementUID,omitempty"`
	// DegradedAt is when the cluster first reported Ready or HAReady not
	// True after the eviction, with the conditions it reported.
	DegradedAt         *time.Time        `json:"degradedAt,omitempty"`
	DegradedConditions map[string]string `json:"degradedConditions,omitempty"`
	SecondEviction     string            `json:"secondEvictionOutcome,omitempty"`
	// SQLContinuedAt is when a write through a new connection to the
	// read-write Service was first acknowledged while the member was missing.
	SQLContinuedAt *time.Time `json:"sqlContinuedAt,omitempty"`
	Probes         []s15Probe `json:"newConnectionProbes"`
	// WriteQuarantinedAt is when the cluster's status was first seen with a
	// write quarantine after the eviction, with its reason. ReadWriteClosedAt
	// is when the read-write path was then first seen closed, the Service
	// without an endpoint and no read-write Broker Pod: the managed write
	// path closed. WriteQuarantineReleasedAt is when, after
	// that, the status was first seen without a quarantine.
	WriteQuarantinedAt        *time.Time `json:"writeQuarantinedAt,omitempty"`
	WriteQuarantineReason     string     `json:"writeQuarantineReason,omitempty"`
	ReadWriteClosedAt         *time.Time `json:"readWriteClosedAt,omitempty"`
	WriteQuarantineReleasedAt *time.Time `json:"writeQuarantineReleasedAt,omitempty"`
	// WriteQuarantines is every write quarantine the status showed after
	// the eviction, in order: a new entry for each quarantine and for each
	// change of its reason, closed when the status no longer showed it.
	WriteQuarantines []s15Quarantine `json:"writeQuarantines,omitempty"`
	// QuarantineReadFailures counts the reads of the cluster's write
	// quarantine that failed after the eviction, QuarantineReadError is the
	// last failure's error; quarantineUnread is set while the last read
	// failed.
	QuarantineReadFailures int    `json:"quarantineReadFailures,omitempty"`
	QuarantineReadError    string `json:"quarantineReadError,omitempty"`
	quarantineUnread       bool
	// ReleaseBeforeDrain is the quarantine generation of the last release the
	// cluster's status recorded (status.lastWriteQuarantineRelease) before
	// the drain started. UnseenRelease describes the first later release of a
	// generation that no read of the run showed in force: that quarantine
	// started and ended between two reads.
	ReleaseBeforeDrain string `json:"releaseBeforeDrain,omitempty"`
	UnseenRelease      string `json:"releaseOfUnseenQuarantine,omitempty"`
	// ReadWriteUnread are the times a read of the read-write Service's
	// EndpointSlices failed, ReadWriteUnreadError the last failure's error.
	ReadWriteUnread      []time.Time `json:"readWriteEndpointsUnreadAt,omitempty"`
	ReadWriteUnreadError string      `json:"readWriteEndpointsReadError,omitempty"`
	// AcknowledgedAfterClosure names each write through a new connection
	// acknowledged while a quarantine kept the read-write path closed: after
	// the path was seen closed and no later than a read that still showed
	// that quarantine. That is the contract's never-event, whenever the
	// write started. AcknowledgedAfterClosureUnconfirmed names each one that
	// may have been acknowledged after the release: after the last read that
	// still showed the quarantine, and no later than the first read that no
	// longer showed it (or with no such read). The run cannot tell when the
	// release happened between those reads, so these are recorded, not
	// judged. A write through a new connection is judged by when its
	// client recorded the acknowledgement (s15Probe.AcknowledgedAt); only
	// when that is not known, one that started within s15ClosureSlack after
	// the path was seen closed and was answered after the slack is recorded
	// there too: it may have been acknowledged within the slack, which is not
	// judged.
	AcknowledgedAfterClosure            []string `json:"acknowledgedAfterClosure,omitempty"`
	AcknowledgedAfterClosureUnconfirmed []string `json:"acknowledgedAfterClosureUnconfirmed,omitempty"`
	// ClientsAcknowledgedAfterClosure and
	// ClientsAcknowledgedAfterClosureUnconfirmed are the same for the
	// operations of the clients that keep writing through the read-write
	// Service, read from the clients' histories on their clock.
	ClientsAcknowledgedAfterClosure            []string `json:"clientsAcknowledgedAfterClosure,omitempty"`
	ClientsAcknowledgedAfterClosureUnconfirmed []string `json:"clientsAcknowledgedAfterClosureUnconfirmed,omitempty"`
	// ReadWriteReopened names each time the read-write Service was seen
	// with an endpoint again after a quarantine closed it, while a later
	// read still showed that quarantine: the path reopened before the
	// release, a never-event. An endpoint seen after the last read that
	// still showed the quarantine may have come after the release and is
	// not judged.
	ReadWriteReopened []string `json:"readWriteReopenedWhileQuarantined,omitempty"`
	// ReleasedBeforeReturn says when, after the uncordon, the run first saw
	// no quarantine in force and then read the member's replacement not
	// scheduled, still Pending, or Failed or Succeeded: the quarantine was
	// released before the member returned. returnedAfterRelease is set once
	// the replacement was read Running after the last release seen, and
	// cleared at each release seen, which is checked again.
	ReleasedBeforeReturn string `json:"releasedBeforeMemberReturned,omitempty"`
	returnedAfterRelease bool
	// ReleaseReturnUnknown says when, after a release seen after the
	// uncordon, the run read no Pod of the member, or a Pod other than
	// ReplacementUID: which Pod stood there at the release, and so whether
	// the member had returned, is not known. It blocks the closed path.
	ReleaseReturnUnknown string `json:"releaseReturnUnknown,omitempty"`
	// NewMaster and PromotedAt are the member CUBRID promoted after the
	// master's node was drained; MasterMoved names a master that changed
	// while a slave's node was drained.
	NewMaster      string             `json:"newMaster,omitempty"`
	PromotedAt     *time.Time         `json:"promotedAt,omitempty"`
	MasterMoved    string             `json:"masterMoved,omitempty"`
	Endpoints      []s15Endpoints     `json:"endpoints"`
	OpenConnection *s15OpenConnection `json:"openConnection,omitempty"`
	// RejoinedAt is when, after the node was uncordoned, the member ran on
	// it again and the cluster converged; FinalMaster the master then.
	RejoinedAt *time.Time `json:"rejoinedAt,omitempty"`
	// TwoMasters names the members that reported themselves active masters
	// in two consecutive sweeps, while the member was missing or after it
	// came back; lastMasters are the active masters of the last sweep.
	// OthersChanged names a member other than the drained one whose Pod was
	// replaced or whose database container restarted, as soon as it is seen
	// while the member is missing, or by the end.
	TwoMasters    []string `json:"twoActiveMasters,omitempty"`
	lastMasters   []string
	OthersChanged []string `json:"otherMembersChanged,omitempty"`
	FinalMaster   string   `json:"finalMaster,omitempty"`
	// Observed are the run's observations in time order, in UTC.
	Observed     []faults.Step      `json:"observed"`
	ClockOffsets map[string]float64 `json:"clockOffsetsSeconds,omitempty"`
	// ClientsStopped and ClientsRead are as in S04; ClientHistories keeps
	// the clients' histories when S15 ended before it read them.
	ClientsStopped  bool               `json:"clientsStopped"`
	ClientsRead     bool               `json:"clientsRead"`
	ClientHistories []s04ClientHistory `json:"clientHistories,omitempty"`
	NotAcknowledged *int               `json:"operationsNotAcknowledgedAfterFault,omitempty"`
}

// s15NoteMu serializes the observations, which the run's end can add while
// a step of the drain is still running.
var s15NoteMu sync.Mutex

func (rec *s15Record) note(kind, detail string) {
	s15NoteMu.Lock()
	defer s15NoteMu.Unlock()
	rec.Observed = append(rec.Observed, faults.Step{T: time.Now().UTC(), Kind: kind, Detail: detail})
}

// targetEviction is the last eviction of the drained member, or nil.
func (rec *s15Record) targetEviction() *s15Eviction {
	for i := len(rec.Evictions) - 1; i >= 0; i-- {
		if e := &rec.Evictions[i]; e.Kind == evictMember && !e.Second && e.Pod == rec.TargetPod.Pod {
			return e
		}
	}
	return nil
}

// firstTargetEviction is when the member's eviction was first requested:
// the start of the fault for failover_limit, as a Pod deletion is in S03.
func (rec *s15Record) firstTargetEviction() *time.Time {
	for _, e := range rec.Evictions {
		if e.Kind == evictMember && !e.Second && e.Pod == rec.TargetPod.Pod {
			return &e.RequestedAt
		}
	}
	return nil
}

func s15File(variant, name string) string { return s15ID + "/" + variant + "/" + name }

// drainFault reports whether the run's fault is a S15 node drain.
func (c HAConfig) drainFault() bool {
	return c.Fault == FaultDrainSlaveNode || c.Fault == FaultDrainMasterNode
}

// validateS15 refuses a node drain outside the VM lab or with a negative
// limit. A limit of zero is unset: the run is then a baseline.
func (c HAConfig) validateS15() error {
	if !c.drainFault() {
		return nil
	}
	if c.Level != evidence.LevelVMLab {
		return errors.New("S15 cordons and drains a node: it runs on the vm-lab level only")
	}
	if c.FailoverLimit < 0 || c.DrainLimit < 0 {
		return errors.New("S15 needs failover and drain limits that are not negative (0 is unset)")
	}
	return nil
}

// classifyEviction reads the API server's answer to an eviction. A 429 is a
// PodDisruptionBudget's refusal only with its DisruptionBudget cause: the
// API server's rate limit answers 429 too.
func classifyEviction(err error) (outcome string, code int32, message string) {
	if err == nil {
		return evictionEvicted, http.StatusCreated, ""
	}
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return evictionError, 0, err.Error()
	}
	s := status.Status()
	if apierrors.IsTooManyRequests(err) {
		if s.Details != nil && slices.ContainsFunc(s.Details.Causes, func(c metav1.StatusCause) bool {
			return c.Type == policyv1.DisruptionBudgetCause
		}) {
			return evictionPDBBlocked, s.Code, s.Message
		}
		return evictionThrottled, s.Code, s.Message
	}
	return evictionError, s.Code, s.Message
}

// foreignPod says why the run must not evict pod, or "": the lane evicts the
// members and Brokers of its own cluster in its own namespace, nothing else.
func (h *haRun) foreignPod(pod *corev1.Pod, kind string) string {
	switch {
	case pod.Namespace != h.cfg.Namespace:
		return "outside the run namespace " + h.cfg.Namespace
	case pod.Labels[instanceLabel] != haClusterName:
		return "not a Pod of the run's cluster " + haClusterName
	case kind == evictMember && (pod.Labels[componentLabel] != memberComponent || !slices.Contains(h.members, pod.Name)):
		return "not a member of the run's cluster"
	case kind == evictBroker && pod.Labels[componentLabel] != brokerComponent:
		return "not a Broker of the run's cluster"
	case kind != evictMember && kind != evictBroker:
		return "of an unknown kind " + kind
	}
	return ""
}

// evict asks the API server to evict pod through the Eviction API, with its
// UID as a precondition, and records the request and the answer. A Pod that
// is not the run's own is refused before the API is asked.
func (h *haRun) evict(ctx context.Context, rec *s15Record, pod *corev1.Pod, kind string, second bool) string {
	if reason := h.foreignPod(pod, kind); reason != "" {
		rec.ForeignEvictions = append(rec.ForeignEvictions, pod.Namespace+"/"+pod.Name+": "+reason)
		rec.note("eviction_refused_by_run", pod.Namespace+"/"+pod.Name+" is "+reason)
		return evictionError
	}
	e := s15Eviction{Pod: pod.Name, UID: string(pod.UID), Kind: kind, Node: pod.Spec.NodeName, Second: second,
		RequestedAt: time.Now().UTC()}
	rec.note("eviction_requested", fmt.Sprintf("%s %s on node %s", kind, pod.Name, pod.Spec.NodeName))
	uid := pod.UID
	err := h.Client.SubResource("eviction").Create(ctx, pod, &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}})
	e.AnsweredAt = time.Now().UTC()
	e.Outcome, e.Code, e.Message = classifyEviction(err)
	rec.Evictions = append(rec.Evictions, e)
	rec.note("eviction_answered", fmt.Sprintf("%s %s: %s (%d) %s", kind, pod.Name, e.Outcome, e.Code, e.Message))
	return e.Outcome
}

// nodeDrain cordons the target node and evicts the run's member and Broker
// Pods on it, as a drain does, but never another namespace's Pods. Remove
// makes the node schedulable again when, and only when, the run cordoned it.
type nodeDrain struct {
	h   *haRun
	rec *s15Record
}

func (f nodeDrain) Name() string {
	return fmt.Sprintf("cordon node %s and evict member %s and the run's Brokers on it", f.rec.TargetNode,
		f.rec.TargetPod.Pod)
}

func (f nodeDrain) Inject(ctx context.Context) error {
	h, rec := f.h, f.rec
	if err := h.cordonNode(ctx, rec); err != nil {
		return err
	}
	rec.note("cordoned", rec.TargetNode)
	gone, err := f.evictTarget(ctx)
	if err == nil && gone && rec.targetEviction() == nil {
		return fmt.Errorf("member %s was gone before the run evicted it", rec.TargetPod.Pod)
	}
	return err
}

// cordonMaxConflicts bounds how often the cordon is tried again after a
// conflicting write to the node, such as the kubelet's status update.
const cordonMaxConflicts = 5

// cordonNode makes the drained node unschedulable and marks it with
// drainOwnerAnnotation, naming the run namespace, in one patch that holds
// only for the node as it was read (optimistic lock). The request is
// recorded, and record.json written, before the patch is sent, so that a
// patch whose answer is lost is still undone. A node cordoned by anyone
// else, also between the read and the patch, is refused and left as it is.
func (h *haRun) cordonNode(ctx context.Context, rec *s15Record) error {
	owner := h.cfg.Namespace
	for conflicts := 0; ; conflicts++ {
		node := &corev1.Node{}
		if err := h.Client.Get(ctx, client.ObjectKey{Name: rec.TargetNode}, node); err != nil {
			return fmt.Errorf("read node %s: %w", rec.TargetNode, err)
		}
		if node.Spec.Unschedulable && node.Annotations[drainOwnerAnnotation] == owner {
			// An earlier patch of this run took effect though its answer was lost.
			h.confirmCordon(rec)
			return nil
		}
		if node.Spec.Unschedulable {
			rec.note("node_already_cordoned", rec.TargetNode)
			return fmt.Errorf("node %s is cordoned, not by this run (%s=%q): the run leaves it as it is",
				rec.TargetNode, drainOwnerAnnotation, node.Annotations[drainOwnerAnnotation])
		}
		// Held across the patch, so that no uncordon reads the node while
		// the run's own cordon is in flight.
		h.drainMu.Lock()
		rec.CordonRequested = true
		_ = h.writeJSON(s15File(rec.Variant, "record.json"), rec)
		h.writeCordon(rec)
		patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
		node.Spec.Unschedulable = true
		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}
		node.Annotations[drainOwnerAnnotation] = owner
		err := h.Client.Patch(ctx, node, patch)
		if err == nil {
			h.confirmCordonLocked(rec)
		}
		h.drainMu.Unlock()
		if err == nil {
			return nil
		}
		if !apierrors.IsConflict(err) || conflicts >= cordonMaxConflicts {
			return fmt.Errorf("cordon node %s: %w", rec.TargetNode, err)
		}
	}
}

func (h *haRun) confirmCordon(rec *s15Record) {
	h.drainMu.Lock()
	defer h.drainMu.Unlock()
	h.confirmCordonLocked(rec)
}

// confirmCordonLocked records the run's cordon; drainMu is held.
func (h *haRun) confirmCordonLocked(rec *s15Record) {
	now := time.Now().UTC()
	rec.CordonRequested, rec.CordonedByRun, rec.CordonedAt = true, true, &now
	_ = h.writeJSON(s15File(rec.Variant, "record.json"), rec)
	h.writeCordon(rec)
}

// s15CordonFile is the state of the run's cordon alone, which every path
// that cordons or uncordons writes at once while it holds drainMu, so that
// it is on disk before a SIGKILL that can follow a run's end.
type s15CordonFile struct {
	Node            string     `json:"node"`
	Annotation      string     `json:"annotation"`
	CordonRequested bool       `json:"cordonRequested"`
	CordonedByRun   bool       `json:"cordonedByRun"`
	CordonedAt      *time.Time `json:"cordonedAt,omitempty"`
	Uncordoned      bool       `json:"uncordoned"`
	UncordonedAt    *time.Time `json:"uncordonedAt,omitempty"`
	UncordonedBy    string     `json:"uncordonedBy,omitempty"`
	UncordonError   string     `json:"uncordonError,omitempty"`
	ForeignCordon   string     `json:"foreignCordon,omitempty"`
}

// writeCordon writes the cordon's state to cordon.json; drainMu is held. It
// does not list the file, which the run's end does from its own goroutine
// (runS15), so a watch that writes it shares nothing else with the run.
func (h *haRun) writeCordon(rec *s15Record) {
	data, err := json.MarshalIndent(h.cordonFile(rec), "", "  ")
	if err == nil {
		_ = h.redactor.WriteFile(h.cfg.EvidenceDir, s15File(rec.Variant, "cordon.json"), append(data, '\n'))
	}
}

func (h *haRun) cordonFile(rec *s15Record) s15CordonFile {
	return s15CordonFile{Node: rec.TargetNode,
		Annotation: drainOwnerAnnotation + "=" + h.cfg.Namespace, CordonRequested: rec.CordonRequested,
		CordonedByRun: rec.CordonedByRun, CordonedAt: rec.CordonedAt, Uncordoned: rec.Uncordoned,
		UncordonedAt: rec.UncordonedAt, UncordonedBy: rec.UncordonedBy, UncordonError: rec.UncordonError,
		ForeignCordon: rec.ForeignCordon}
}

// uncordonNode makes the drained node schedulable again and removes the
// run's mark, in one optimistically locked patch, if this run asked to
// cordon it and the node still carries the run's mark. A node without the
// mark and not cordoned holds nothing of the run's; one cordoned under
// another mark is someone else's and is left as it is, with an error. It is
// safe to call more than once and from more than one goroutine; by says
// which path undid the cordon.
func (h *haRun) uncordonNode(ctx context.Context, rec *s15Record, by string) error {
	h.drainMu.Lock()
	defer h.drainMu.Unlock()
	if !rec.CordonRequested || rec.Uncordoned {
		return nil
	}
	defer h.writeCordon(rec)
	owner := h.cfg.Namespace
	var last error
	rechecked, conflicts := false, 0
	for {
		wait := h.cfg.Poll
		node := &corev1.Node{}
		err := h.Client.Get(ctx, client.ObjectKey{Name: rec.TargetNode}, node)
		mark := node.Annotations[drainOwnerAnnotation]
		switch {
		case err != nil:
			last = fmt.Errorf("read node %s: %w", rec.TargetNode, err)
		case mark != owner && !node.Spec.Unschedulable && !rec.CordonedByRun && !rechecked:
			// A cordon whose answer was lost can still be applied: read again.
			rechecked, wait = true, s15LateCordonWait
		case mark != owner && !node.Spec.Unschedulable:
			h.settleUncordon(rec, by+": the node held no cordon of this run")
			return nil
		case mark != owner && !rec.CordonedByRun:
			// The run never cordoned: someone else did, and the run's own
			// cordon was refused. Nothing of the run's is to be undone.
			rec.ForeignCordon = fmt.Sprintf("node %s is cordoned by %s=%q, not by this run: left as it is",
				rec.TargetNode, drainOwnerAnnotation, mark)
			return nil
		case mark != owner:
			rec.UncordonError = fmt.Sprintf("node %s is cordoned by %s=%q, not by this run: left as it is",
				rec.TargetNode, drainOwnerAnnotation, mark)
			return errors.New(rec.UncordonError)
		default:
			if rec.CordonedAt == nil {
				// The cordon took effect, though its answer was lost.
				now := time.Now().UTC()
				rec.CordonedByRun, rec.CordonedAt = true, &now
			}
			patch := client.MergeFromWithOptions(node.DeepCopy(), client.MergeFromWithOptimisticLock{})
			node.Spec.Unschedulable = false
			delete(node.Annotations, drainOwnerAnnotation)
			if last = h.Client.Patch(ctx, node, patch); last == nil {
				h.settleUncordon(rec, by)
				return nil
			}
			if apierrors.IsConflict(last) && conflicts < cordonMaxConflicts {
				// Another write to the node, such as the kubelet's: read it
				// again soon.
				conflicts++
				wait = min(wait, s15ConflictPause)
			}
		}
		select {
		case <-ctx.Done():
			rec.UncordonError = fmt.Sprintf("make node %s schedulable again: %v (%v)", rec.TargetNode, ctx.Err(), last)
			return errors.New(rec.UncordonError)
		case <-time.After(wait):
		}
	}
}

// s15ConflictPause is the pause before the uncordon reads the node again
// after a conflicting write.
const s15ConflictPause = 100 * time.Millisecond

// uncordonedAt is rec.UncordonedAt read under drainMu: when the run's
// context ends, the watch that undoes the cordon (uncordonOnEnd) can write it
// while a step of the drain still reads the record.
func (h *haRun) uncordonedAt(rec *s15Record) *time.Time {
	h.drainMu.Lock()
	defer h.drainMu.Unlock()
	return rec.UncordonedAt
}

// settleUncordon records the run's cordon as undone; drainMu is held.
func (h *haRun) settleUncordon(rec *s15Record, by string) {
	now := time.Now().UTC()
	rec.Uncordoned, rec.UncordonedAt, rec.UncordonedBy, rec.UncordonError = true, &now, by, ""
	rec.note("uncordoned", rec.TargetNode+" by "+by)
}

// s15EndUncordonBound bounds the uncordon that starts when the run's context
// ends. The lab's launcher sends SIGKILL 2 seconds after its SIGTERM on a
// lost Lease, so the attempt ends before that and writes cordon.json either
// way: a node it could not uncordon in time is recorded (uncordonError)
// before the kill. A run that is not killed tries again at the scenario's
// end (endDrainCordon) for s15CleanupBound.
var s15EndUncordonBound = 1500 * time.Millisecond

// s15LateCordonWait is how long the uncordon waits to read the node again
// when the run asked to cordon it, never saw the cordon confirmed, and finds
// neither the cordon nor its mark: a patch whose answer was lost can still
// be applied after it. Tests shorten it.
var s15LateCordonWait = 2 * time.Second

// uncordonOnEnd undoes the run's cordon as soon as ctx ends, as on a
// signal, the run's timeout or a lost Lease, without waiting for a step of
// the fault that is still running; the fault's own cleanup does nothing
// more then. The returned func stops the watch when the scenario ends and
// returns once the watch has, so nothing writes the record after it; it may
// be called more than once.
func (h *haRun) uncordonOnEnd(ctx context.Context, rec *s15Record) func() {
	done := make(chan struct{})
	var wg sync.WaitGroup
	var once sync.Once
	wg.Go(func() {
		select {
		case <-done:
		case <-ctx.Done():
			end, cancel := context.WithTimeout(context.WithoutCancel(ctx), s15EndUncordonBound)
			defer cancel()
			_ = h.uncordonNode(end, rec, "the run's end")
		}
	})
	return func() {
		once.Do(func() { close(done) })
		wg.Wait()
	}
}

// changedMembers names each member other than drained whose Pod or database
// container is not the one before, with what it now is.
func changedMembers(before, after []imageIdentity, drained string) []string {
	var changed []string
	for _, was := range before {
		if was.Pod == drained {
			continue
		}
		for _, now := range after {
			if now.Pod == was.Pod && (now.UID != was.UID || now.ContainerID != was.ContainerID) {
				changed = append(changed, fmt.Sprintf("%s has Pod UID %s and container %s, was %s and %s",
					was.Pod, now.UID, now.ContainerID, was.UID, was.ContainerID))
			}
		}
	}
	return changed
}

// spareNode reports whether a member could be scheduled to node: Ready, not
// cordoned, without a NoSchedule or NoExecute taint, and running no member.
func spareNode(node *corev1.Node, members []imageIdentity) bool {
	ready := slices.ContainsFunc(node.Status.Conditions, func(c corev1.NodeCondition) bool {
		return c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue
	})
	tainted := slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool {
		return t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute
	})
	return ready && !node.Spec.Unschedulable && !tainted &&
		!slices.ContainsFunc(members, func(m imageIdentity) bool { return m.Node == node.Name })
}

// evictTarget evicts the drained member's Pod unless it is gone or replaced,
// and reports whether it is.
func (f nodeDrain) evictTarget(ctx context.Context) (bool, error) {
	h, rec := f.h, f.rec
	pod := &corev1.Pod{}
	err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: rec.TargetPod.Pod}, pod)
	if apierrors.IsNotFound(err) || err == nil && string(pod.UID) != rec.TargetPod.UID {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read the member Pod %s: %w", rec.TargetPod.Pod, err)
	}
	if pod.DeletionTimestamp == nil {
		h.evict(ctx, rec, pod, evictMember, false)
	}
	return false, nil
}

// Confirm holds once the member's eviction was refused, or once its Pod and
// every Broker Pod of the run left the node: that is the drain finished.
// Evictions refused by the rate limit or another answer, and Brokers that
// their own budget holds, are asked again on the next poll.
func (f nodeDrain) Confirm(ctx context.Context) (bool, error) {
	h, rec := f.h, f.rec
	h.observeEndpoints(ctx, rec)
	last := rec.targetEviction()
	if last != nil && last.Outcome == evictionPDBBlocked {
		return true, nil
	}
	if last != nil && last.Outcome == evictionError {
		// Not asked again: an answer such as 403 does not pass by itself.
		return false, fmt.Errorf("the member's eviction was answered %d: %s", last.Code, last.Message)
	}
	if last != nil && last.Outcome == evictionEvicted {
		// The quarantine is recorded from the accepted eviction on.
		h.observeQuarantine(ctx, rec, time.Now().UTC())
	}
	if last == nil || last.Outcome != evictionEvicted {
		if gone, err := f.evictTarget(ctx); err != nil || !gone {
			return false, err
		}
	}
	if rec.PodDeletedAt == nil {
		pod := &corev1.Pod{}
		err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: rec.TargetPod.Pod}, pod)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if err == nil && string(pod.UID) == rec.TargetPod.UID {
			return false, nil
		}
		now := time.Now().UTC()
		rec.PodDeletedAt = &now
		rec.note("member_pod_deleted", rec.TargetPod.Pod)
	}
	brokers := &corev1.PodList{}
	if err := h.Client.List(ctx, brokers, client.InNamespace(h.cfg.Namespace),
		client.MatchingLabels{componentLabel: brokerComponent, instanceLabel: haClusterName}); err != nil {
		return false, fmt.Errorf("list the Broker Pods: %w", err)
	}
	left := 0
	var refused error
	for i := range brokers.Items {
		pod := &brokers.Items[i]
		if pod.Spec.NodeName != rec.TargetNode {
			continue
		}
		left++
		last := ""
		for _, e := range rec.Evictions {
			if e.UID == string(pod.UID) {
				last = e.Outcome
			}
		}
		switch {
		case pod.DeletionTimestamp != nil || last == evictionEvicted:
		case last == evictionError:
			// Not asked again, as for the member.
			refused = fmt.Errorf("the eviction of Broker Pod %s was refused by another answer than its budget",
				pod.Name)
		default:
			// Its own budget or the rate limit may refuse it until another
			// Broker is ready: a drain asks again.
			h.evict(ctx, rec, pod, evictBroker, false)
		}
	}
	if left > 0 {
		return false, refused
	}
	now := time.Now().UTC()
	rec.DrainFinishedAt = &now
	rec.note("drain_finished", rec.TargetNode)
	return true, nil
}

// Remove makes the node schedulable again if this run asked to cordon it
// and the node still carries the run's mark (uncordonNode).
func (f nodeDrain) Remove(ctx context.Context) error {
	return f.h.uncordonNode(ctx, f.rec, "the fault's cleanup")
}

// secondEviction asks to evict another member while the drained one is
// missing. The PodDisruptionBudget must refuse it; an eviction it allows is
// two members evicted at once, which is returned as an error.
func (h *haRun) secondEviction(ctx context.Context, rec *s15Record) error {
	pod := &corev1.Pod{}
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: rec.SecondMember}, pod); err != nil {
		rec.note("second_eviction_not_sent", fmt.Sprintf("read the member Pod %s: %v", rec.SecondMember, err))
		return nil
	}
	rec.SecondEviction = h.evict(ctx, rec, pod, evictMember, true)
	if rec.SecondEviction == evictionEvicted {
		return fmt.Errorf("two members were evicted: %s was evicted while %s was missing", rec.SecondMember,
			rec.TargetPod.Pod)
	}
	return nil
}

// s15ClosureSlack is how long after the run saw the read-write path closed
// an operation may still have been acknowledged through what kube-proxy had
// not yet changed, or on the clients' clock within the error of its
// measured offset: acknowledgements in it are not judged, as S07 does
// (s07ProbeSlack). Tests shorten it.
var s15ClosureSlack = s07ProbeSlack

// observeEndpoints records the endpoints of the read-write and read-only
// Services whenever they change. The read-write path is seen closed only
// when its Service has no endpoint and no read-write Broker Pod exists, as
// S07 requires: an empty EndpointSlice next to a Broker still shutting down
// does not show that the sessions it holds ended.
func (h *haRun) observeEndpoints(ctx context.Context, rec *s15Record) {
	for _, service := range []string{haClusterName + "-rw", haClusterName + "-ro"} {
		list := &discoveryv1.EndpointSliceList{}
		if err := h.Client.List(ctx, list, client.InNamespace(h.cfg.Namespace),
			client.MatchingLabels{discoveryv1.LabelServiceName: service}); err != nil {
			if service == haClusterName+"-rw" {
				rec.ReadWriteUnread = append(rec.ReadWriteUnread, time.Now().UTC())
				rec.ReadWriteUnreadError = err.Error()
			}
			continue
		}
		endpoints := []string{}
		for _, slice := range list.Items {
			for _, e := range slice.Endpoints {
				name := strings.Join(e.Addresses, ",")
				if e.TargetRef != nil {
					name = e.TargetRef.Name
				}
				ready := e.Conditions.Ready == nil || *e.Conditions.Ready
				endpoints = append(endpoints, fmt.Sprintf("%s ready=%t", name, ready))
			}
		}
		slices.Sort(endpoints)
		var last []string
		for _, seen := range rec.Endpoints {
			if seen.Service == service {
				last = seen.Endpoints
			}
		}
		if last == nil || !slices.Equal(last, endpoints) {
			rec.Endpoints = append(rec.Endpoints, s15Endpoints{T: time.Now().UTC(), Service: service,
				Endpoints: endpoints})
			rec.judgeReopenings()
		}
		if service == haClusterName+"-rw" && len(endpoints) == 0 && h.readWriteBrokersGone(ctx) {
			rec.readWriteSeenClosed(time.Now().UTC())
		}
	}
}

// readWriteBrokersGone reports whether a read of the cluster's read-write
// Broker Pods found none.
func (h *haRun) readWriteBrokersGone(ctx context.Context) bool {
	pods := &corev1.PodList{}
	return h.Client.List(ctx, pods, client.InNamespace(h.cfg.Namespace),
		client.MatchingLabels{instanceLabel: haClusterName, componentLabel: brokerComponent,
			brokerAccessModeLabel: s07ReadWrite}) == nil && len(pods.Items) == 0
}

// readWriteSeenClosed records that the read-write Service was seen without
// an endpoint at now: the quarantine the status last showed closed the
// managed write path. ReadWriteClosedAt keeps the first such closure; a
// closure the next read does not confirm is taken back
// (withdrawUnconfirmedClosure).
func (rec *s15Record) readWriteSeenClosed(now time.Time) {
	n := len(rec.WriteQuarantines)
	if n == 0 || rec.WriteQuarantines[n-1].Until != nil || rec.WriteQuarantines[n-1].ReadWriteClosedAt != nil {
		return
	}
	rec.WriteQuarantines[n-1].ReadWriteClosedAt = &now
	if rec.ReadWriteClosedAt == nil {
		rec.ReadWriteClosedAt = &now
	}
	rec.note("read_write_closed", haClusterName+"-rw has no endpoint during the write quarantine")
}

// s15Placement picks the member to drain and the member whose eviction must
// then be refused, and refuses a placement the lane cannot run on: the
// target's node shared by another member or the workload client, already
// cordoned or not Ready, or a target whose volumes are not bound to its node
// (the lane covers the lab's no-spare-node topology only).
func (h *haRun) s15Placement(ctx context.Context, rec *s15Record) error {
	clientNode := ""
	if h.rec.Client != nil {
		clientNode = h.rec.Client.Node
	}
	for _, member := range rec.MembersBefore {
		master := member.Pod == rec.Master
		if rec.TargetPod.Pod == "" && master == (rec.Variant == FaultDrainMasterNode) && member.Node != clientNode {
			rec.TargetPod, rec.TargetNode = member, member.Node
		}
	}
	if rec.TargetPod.Pod == "" {
		return fmt.Errorf("no member to drain: the %s's node is not known or runs the workload client", map[bool]string{
			true: "master", false: "slaves"}[rec.Variant == FaultDrainMasterNode])
	}
	for _, member := range rec.MembersBefore {
		if member.Pod != rec.TargetPod.Pod && member.Node == rec.TargetNode {
			return fmt.Errorf("member %s runs on node %s too: the drain would take two members", member.Pod,
				rec.TargetNode)
		}
		// For the master's node the slave to ask for is known only once
		// CUBRID promoted the other one (observeSurvivors).
		if rec.Variant == FaultDrainSlaveNode && rec.SecondMember == "" && member.Pod != rec.TargetPod.Pod &&
			member.Pod != rec.Master {
			rec.SecondMember, rec.SecondNode = member.Pod, member.Node
		}
	}
	if rec.Variant == FaultDrainSlaveNode && rec.SecondMember == "" {
		return errors.New("no slave is left to ask a second eviction for")
	}
	node := &corev1.Node{}
	if err := h.Client.Get(ctx, client.ObjectKey{Name: rec.TargetNode}, node); err != nil {
		return fmt.Errorf("read node %s: %w", rec.TargetNode, err)
	}
	if node.Spec.Unschedulable {
		return fmt.Errorf("node %s is cordoned already: the run does not drain or uncordon a node it did not "+
			"cordon", rec.TargetNode)
	}
	if ready, err := h.nodeReady(ctx, rec.TargetNode); err != nil || !ready {
		return errors.Join(fmt.Errorf("node %s is not Ready", rec.TargetNode), err)
	}
	volumes, err := h.nodeBoundVolumes(ctx, rec.TargetPod.Pod, rec.TargetNode)
	rec.Volumes = volumes
	if err != nil {
		return err
	}
	nodes := &corev1.NodeList{}
	if err := h.Client.List(ctx, nodes); err != nil {
		return fmt.Errorf("list the nodes: %w", err)
	}
	rec.SpareNodes = []string{}
	for i := range nodes.Items {
		if spareNode(&nodes.Items[i], rec.MembersBefore) {
			rec.SpareNodes = append(rec.SpareNodes, nodes.Items[i].Name)
		}
	}
	return nil
}

// nodeBoundVolumes returns the persistent volumes of pod and an error unless
// it has at least one and each is bound to node by a required node
// affinity, as local-path volumes are: the member cannot run elsewhere.
func (h *haRun) nodeBoundVolumes(ctx context.Context, name, node string) ([]string, error) {
	pod := &corev1.Pod{}
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: name}, pod); err != nil {
		return nil, fmt.Errorf("read the member Pod %s: %w", name, err)
	}
	var volumes []string
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		claim := &corev1.PersistentVolumeClaim{}
		if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: v.PersistentVolumeClaim.ClaimName},
			claim); err != nil {
			return volumes, fmt.Errorf("read the claim %s: %w", v.PersistentVolumeClaim.ClaimName, err)
		}
		pv := &corev1.PersistentVolume{}
		if err := h.Client.Get(ctx, client.ObjectKey{Name: claim.Spec.VolumeName}, pv); err != nil {
			return volumes, fmt.Errorf("read the volume of claim %s: %w", claim.Name, err)
		}
		volumes = append(volumes, pv.Name)
		if !boundToNode(pv, node) {
			return volumes, fmt.Errorf("volume %s of member %s is not bound to node %s: the lane covers the "+
				"no-spare-node topology, where the evicted member cannot run elsewhere, only", pv.Name, name, node)
		}
	}
	if len(volumes) == 0 {
		return nil, fmt.Errorf("member %s has no persistent volume", name)
	}
	return volumes, nil
}

// boundToNode reports whether every term of the volume's required node
// affinity selects node by its hostname and nothing else.
func boundToNode(pv *corev1.PersistentVolume, node string) bool {
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil ||
		len(pv.Spec.NodeAffinity.Required.NodeSelectorTerms) == 0 {
		return false
	}
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		if !slices.ContainsFunc(term.MatchExpressions, func(r corev1.NodeSelectorRequirement) bool {
			return r.Key == hostnameLabel && r.Operator == corev1.NodeSelectorOpIn && slices.Equal(r.Values, []string{node})
		}) {
			return false
		}
	}
	return true
}

// readBudgets reads the cluster's PodDisruptionBudgets.
func (h *haRun) readBudgets(ctx context.Context) ([]s15Budget, error) {
	list := &policyv1.PodDisruptionBudgetList{}
	if err := h.Client.List(ctx, list, client.InNamespace(h.cfg.Namespace)); err != nil {
		return nil, fmt.Errorf("list the PodDisruptionBudgets: %w", err)
	}
	budgets := []s15Budget{}
	for _, pdb := range list.Items {
		b := s15Budget{Name: pdb.Name, DisruptionsAllowed: pdb.Status.DisruptionsAllowed,
			ExpectedPods: pdb.Status.ExpectedPods, CurrentHealthy: pdb.Status.CurrentHealthy}
		if pdb.Spec.MaxUnavailable != nil {
			b.MaxUnavailable = pdb.Spec.MaxUnavailable.String()
		}
		if pdb.Spec.UnhealthyPodEvictionPolicy != nil {
			b.UnhealthyPolicy = string(*pdb.Spec.UnhealthyPodEvictionPolicy)
		}
		budgets = append(budgets, b)
	}
	return budgets, nil
}

// memberBudgetAllows reports why the members' budget would not allow one
// eviction now, or "".
func memberBudgetAllows(budgets []s15Budget) string {
	for _, b := range budgets {
		if b.Name == haClusterName+"-database" {
			if b.DisruptionsAllowed < 1 {
				return fmt.Sprintf("the members' PodDisruptionBudget %s allows %d disruptions", b.Name,
					b.DisruptionsAllowed)
			}
			return ""
		}
	}
	return "the members' PodDisruptionBudget " + haClusterName + "-database is not found: the candidate lacks the " +
		"voluntary-disruption policy"
}

// beforeS15 verifies the state the drain starts from: the starting
// conditions, the same master, the node Ready and schedulable, the member the
// same Pod, and a members' budget that allows one eviction.
func (h *haRun) beforeS15(ctx context.Context, rec *s15Record) error {
	cluster := &databasev1alpha1.CubridCluster{}
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: haClusterName}, cluster); err != nil {
		return err
	}
	if unmet, err := clusterReady(cluster); unmet != "" || err != nil {
		return errors.Join(err, errors.New(unmet))
	}
	roles, unmet, err := h.roles(ctx)
	if err != nil || unmet != "" {
		return errors.Join(err, errors.New(unmet))
	}
	if rel := cluster.Status.LastWriteQuarantineRelease; rel != nil {
		rec.ReleaseBeforeDrain = rel.GenerationID
	}
	if roles.Master != rec.Master || cluster.Status.CurrentPrimary != rec.Master {
		return fmt.Errorf("the master is %s and status.currentPrimary %q, %s at LAB01's end", roles.Master,
			cluster.Status.CurrentPrimary, rec.Master)
	}
	node := &corev1.Node{}
	if err := h.Client.Get(ctx, client.ObjectKey{Name: rec.TargetNode}, node); err != nil {
		return err
	}
	if node.Spec.Unschedulable {
		return fmt.Errorf("node %s is cordoned already", rec.TargetNode)
	}
	pod := &corev1.Pod{}
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: rec.TargetPod.Pod}, pod); err != nil {
		return err
	}
	if string(pod.UID) != rec.TargetPod.UID || pod.Spec.NodeName != rec.TargetNode {
		return fmt.Errorf("member %s is Pod %s on %s, was %s on %s", pod.Name, pod.UID, pod.Spec.NodeName,
			rec.TargetPod.UID, rec.TargetNode)
	}
	budgets, err := h.readBudgets(ctx)
	if err != nil {
		return err
	}
	rec.BudgetsBefore = budgets
	if reason := memberBudgetAllows(budgets); reason != "" {
		return errors.New(reason)
	}
	return nil
}

// whileDrained observes the cluster while the drained member is missing: its
// replacement Pending behind its volume, the cluster degraded, the roles of
// the two members that run, the second member's eviction refused by the
// budget, and either a write through a new connection to the read-write
// Service acknowledged or, for drain-slave-node, the read-write path closed
// by a write quarantine. It holds once each was seen. A refused first eviction, a
// second eviction allowed, a replacement scheduled elsewhere and a master
// that moves when it must not are errors.
func (h *haRun) whileDrained(ctx context.Context, rec *s15Record) (bool, error) {
	h.observeEndpoints(ctx, rec)
	if first := rec.targetEviction(); first != nil && first.Outcome == evictionPDBBlocked {
		return false, errors.New("the PodDisruptionBudget refused the first member eviction while every member was " +
			"ready; ADR-0012 allows one")
	}
	now := time.Now().UTC()
	quarantineRead := h.observeQuarantineInStep(ctx, rec, now)
	if err := h.observePending(ctx, rec, now); err != nil || rec.PendingAt == nil {
		return false, err
	}
	h.observeDegraded(ctx, rec, now)
	rolesKnown, err := h.observeSurvivors(ctx, rec, now)
	if err != nil {
		return false, err
	}
	if err := h.observeOthers(ctx, rec); err != nil {
		return false, err
	}
	if rec.SecondMember != "" && (rec.SecondEviction == "" || rec.SecondEviction == evictionThrottled) {
		if err := h.secondEviction(ctx, rec); err != nil {
			return false, err
		}
	}
	if rolesKnown && (rec.SQLContinuedAt == nil || rec.awaitingClosedProbe()) {
		h.newConnectionProbe(ctx, rec)
	}
	// The phase holds only on a poll that read both the quarantine and the
	// survivors' roles, and, once a quarantine is seen during a slave's
	// drain, only after it was seen closing the read-write path and a write
	// through a new connection was tried while it stayed closed: a write
	// acknowledged before it does not stand in for that.
	done := quarantineRead && rolesKnown && rec.DegradedAt != nil && rec.SecondEviction != "" &&
		rec.SecondEviction != evictionThrottled && (rec.SQLContinuedAt != nil || rec.closedByQuarantine()) &&
		!rec.awaitingClosure() && !rec.awaitingClosedProbe() &&
		(rec.Variant == FaultDrainSlaveNode || rec.NewMaster != "")
	return done, nil
}

// awaitingClosure reports whether, for drain-slave-node, the quarantine the
// status last showed is in force and was not yet seen closing the
// read-write path, in this generation since its last release.
func (rec *s15Record) awaitingClosure() bool {
	n := len(rec.WriteQuarantines)
	if rec.Variant != FaultDrainSlaveNode || n == 0 || rec.WriteQuarantines[n-1].Until != nil {
		return false
	}
	for i := n - 1; i >= 0; i-- {
		if rec.WriteQuarantines[i].ReadWriteClosedAt != nil {
			return false
		}
		if i == 0 || !s15Continued(rec.WriteQuarantines[i-1].Ended) {
			break
		}
	}
	return true
}

// awaitingClosedProbe reports whether, for drain-slave-node, the quarantine
// in force was seen closing the read-write path, but no write through a new
// connection was yet tried after that closure's s15ClosureSlack and answered
// no later than a read that still showed the quarantine. Until one is, the
// run has not tried the new-connection never-event while the path was
// closed, so the drained phase does not hold, and the node is not uncordoned
// within the slack. An answer the run could not read shows nothing.
func (rec *s15Record) awaitingClosedProbe() bool {
	n := len(rec.WriteQuarantines)
	if !rec.closedByQuarantine() || n == 0 || rec.WriteQuarantines[n-1].Until != nil || rec.awaitingClosure() {
		return false
	}
	closures := rec.judgedClosures()
	if len(closures) == 0 {
		return false
	}
	c := closures[len(closures)-1]
	return !slices.ContainsFunc(rec.Probes, func(p s15Probe) bool {
		return slices.Contains([]string{workload.Acknowledged, workload.Failed, workload.Unknown}, p.Outcome) &&
			p.StartedAt.After(c.From) && !p.AnsweredAt.After(c.Closed)
	})
}

// closedByQuarantine reports whether, for drain-slave-node, a write
// quarantine closed the read-write path while the member was missing. With
// no spare node the replacement stays Pending and cannot answer, so ADR-0005
// names it unverified and closes the managed path until it returns (#1220);
// the contract accepts that outcome in place of writes going on.
func (rec *s15Record) closedByQuarantine() bool {
	return rec.Variant == FaultDrainSlaveNode && rec.ReadWriteClosedAt != nil
}

// recoveryFromUncordon reports whether the clients' recovery is measured
// from the uncordon: a write quarantine was seen closing the read-write path
// during drain-slave-node before the node was made schedulable again, so it
// refused writes by design until the member returned. A closure first seen
// after the uncordon does not show that, and recovery is then measured from
// the member's eviction.
func (rec *s15Record) recoveryFromUncordon() bool {
	return rec.closedByQuarantine() && rec.UncordonedAt != nil && rec.ReadWriteClosedAt.Before(*rec.UncordonedAt)
}

// observeQuarantine records the write quarantine the cluster's status shows
// after the eviction: each quarantine, each change of its reason and each
// release, and after a release seen after the uncordon whether the member
// had returned (observeReturnAfterRelease), whichever step of the run reads
// it. It reports whether the status was read; a failed read is counted,
// with its error. now is when the read was requested, as quarantineSeenAt
// takes it.
func (h *haRun) observeQuarantine(ctx context.Context, rec *s15Record, now time.Time) bool {
	cluster := &databasev1alpha1.CubridCluster{}
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: haClusterName}, cluster); err != nil {
		rec.QuarantineReadFailures++
		rec.QuarantineReadError, rec.quarantineUnread = err.Error(), true
		return false
	}
	rec.quarantineUnread = false
	rec.quarantineSeenAt(cluster.Status.WriteQuarantine, now, time.Now().UTC())
	rec.releaseSeen(cluster.Status.LastWriteQuarantineRelease)
	h.observeReturnAfterRelease(ctx, rec)
	return true
}

// observeQuarantineInStep is observeQuarantine for a poll of the drained
// phase, whose context ends at the phase's time limit. A read that failed
// because that context ended shows nothing about the cluster, so it is not
// counted: the record stays as the reads before it left it, and a phase that
// timed out is judged by what those reads showed, not blocked as if the
// quarantine could not be read. Every other read counts such a failure.
func (h *haRun) observeQuarantineInStep(ctx context.Context, rec *s15Record, now time.Time) bool {
	failures, last, unread := rec.QuarantineReadFailures, rec.QuarantineReadError, rec.quarantineUnread
	read := h.observeQuarantine(ctx, rec, now)
	if !read && ctx.Err() != nil {
		rec.QuarantineReadFailures, rec.QuarantineReadError, rec.quarantineUnread = failures, last, unread
	}
	return read
}

// releaseSeen records the release the cluster's status shows with each
// ended entry of the same generation that has none yet. A release of a
// generation that no read showed in force, other than the last release
// before the drain, is recorded in UnseenRelease.
func (rec *s15Record) releaseSeen(rel *databasev1alpha1.WriteQuarantineRelease) {
	if rel == nil {
		return
	}
	if rec.UnseenRelease == "" && rel.GenerationID != rec.ReleaseBeforeDrain &&
		!slices.ContainsFunc(rec.WriteQuarantines, func(q s15Quarantine) bool { return q.GenerationID == rel.GenerationID }) {
		rec.UnseenRelease = fmt.Sprintf("the cluster's status recorded the release of write quarantine generation "+
			"%s (reason %s, %s, released at %s on the Operator's clock), which no read of the run showed in force",
			rel.GenerationID, rel.Reason, rel.Method, rel.ReleaseTime.UTC().Format(time.RFC3339))
		rec.note("unseen_quarantine_released", rel.GenerationID)
	}
	for i := range rec.WriteQuarantines {
		q := &rec.WriteQuarantines[i]
		if q.Until != nil && !s15Continued(q.Ended) && q.GenerationID == rel.GenerationID && q.ReleaseTime == nil {
			at := rel.ReleaseTime.UTC()
			q.ReleaseTime, q.ReleaseMethod = &at, string(rel.Method)
		}
	}
}

// observeReturnAfterRelease reads the drained member's replacement after a
// read of the status that showed no quarantine in force, once a quarantine
// was released after the uncordon, until the replacement is read Running.
// A replacement not scheduled, still Pending, or Failed or Succeeded then
// shows that the quarantine was released before the member returned
// (ReleasedBeforeReturn): it cannot answer, so it cannot have been verified.
// A Pod that cannot be read, and a phase of Unknown or none, shows nothing
// and is read again. No Pod, or a Pod other than the replacement last read
// while the node was cordoned, does not show which Pod stood there at the
// release: the earlier one may have run and answered before it went. A
// Pod's phase never goes back to Pending, so only that same replacement read
// unscheduled or Pending shows it had not returned; anything else is
// recorded as not known (ReleaseReturnUnknown).
func (h *haRun) observeReturnAfterRelease(ctx context.Context, rec *s15Record) {
	n := len(rec.WriteQuarantines)
	if n == 0 || rec.WriteQuarantines[n-1].Until == nil || rec.returnedAfterRelease ||
		rec.ReleasedBeforeReturn != "" || rec.ReleaseReturnUnknown != "" || h.uncordonedAt(rec) == nil {
		return
	}
	released := rec.WriteQuarantines[n-1].Until.Format(time.RFC3339Nano)
	pod := &corev1.Pod{}
	err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: rec.TargetPod.Pod}, pod)
	switch {
	case apierrors.IsNotFound(err) || err == nil && rec.ReplacementUID != "" &&
		string(pod.UID) != rec.TargetPod.UID && string(pod.UID) != rec.ReplacementUID:
		found := "no Pod"
		if err == nil {
			found = "another Pod, " + string(pod.UID)
		}
		rec.ReleaseReturnUnknown = fmt.Sprintf("the write quarantine was seen released at %s, and member %s was "+
			"then %s, not the replacement read while its node was cordoned (%s)", released, rec.TargetPod.Pod, found,
			cmpOr(rec.ReplacementUID, "none read"))
		rec.note("release_return_unknown", found)
		return
	case err != nil || string(pod.UID) == rec.TargetPod.UID:
		return
	}
	state := ""
	switch phase := pod.Status.Phase; {
	case pod.Spec.NodeName == "":
		state = "still Pending and not scheduled"
	case phase == corev1.PodRunning:
		rec.returnedAfterRelease = true
	case phase == corev1.PodPending:
		state = "still Pending on node " + pod.Spec.NodeName
	case phase == corev1.PodFailed || phase == corev1.PodSucceeded:
		// Its containers ended: it cannot answer either.
		state = string(phase) + " on node " + pod.Spec.NodeName
	}
	if state == "" {
		// Running, or a phase that shows nothing (Unknown or not yet set).
		return
	}
	rec.ReleasedBeforeReturn = fmt.Sprintf("the write quarantine was seen released at %s, and member %s's "+
		"replacement was then %s", released, rec.TargetPod.Pod, state)
	rec.note("released_before_member_returned", state)
}

// quarantineSeen records what one read of the cluster's write quarantine
// showed. WriteQuarantinedAt and WriteQuarantineReason keep the first
// quarantine; WriteQuarantineReleasedAt is the latest release and is
// cleared when a quarantine is seen again, so it is set at the end only if
// the last read showed none. Every quarantine and change of reason is kept
// in WriteQuarantines.
func (rec *s15Record) quarantineSeen(q *databasev1alpha1.WriteQuarantine, now time.Time) {
	rec.quarantineSeenAt(q, now, now)
}

// quarantineSeenAt is quarantineSeen for a read requested at now and
// answered at answered. The read shows the status at some moment between
// the two: a quarantine it shows was in force no earlier than the request,
// so it is timed from now, and a quarantine it no longer shows (released,
// or replaced by another generation) ended no later than the answer, so
// that end is timed from answered. A quarantine released while the answer
// was on its way then never seems in force later than it was.
func (rec *s15Record) quarantineSeenAt(q *databasev1alpha1.WriteQuarantine, now, answered time.Time) {
	var open *s15Quarantine
	if n := len(rec.WriteQuarantines); n > 0 && rec.WriteQuarantines[n-1].Until == nil {
		open = &rec.WriteQuarantines[n-1]
	}
	var members []string
	if q != nil {
		for _, m := range q.Members {
			members = append(members, m.Name)
		}
		slices.Sort(members)
	}
	switch {
	case q != nil && (open == nil || open.GenerationID != q.GenerationID || open.Reason != string(q.Reason) ||
		!slices.Equal(open.Members, members)):
		if open != nil {
			switch {
			case open.GenerationID != q.GenerationID:
				open.Until, open.Ended = &answered, s15QuarantineReplaced
			case open.Reason != string(q.Reason):
				open.Until, open.Ended = &now, s15QuarantineReasonChanged
			default:
				open.Until, open.Ended = &now, s15QuarantineMembersChanged
			}
		}
		rec.WriteQuarantines = append(rec.WriteQuarantines, s15Quarantine{GenerationID: q.GenerationID,
			Reason: string(q.Reason), Members: members, From: now, LastSeen: now})
		if rec.WriteQuarantinedAt == nil {
			rec.WriteQuarantinedAt, rec.WriteQuarantineReason = &now, string(q.Reason)
		}
		rec.WriteQuarantineReleasedAt = nil
		rec.note("write_quarantined", string(q.Reason)+" "+strings.Join(members, ","))
	case q != nil:
		open.LastSeen = now
	case open != nil:
		open.Until, open.Ended = &answered, s15QuarantineReleased
		rec.withdrawUnconfirmedClosure(open)
		rec.WriteQuarantineReleasedAt = &answered
		// The member's return is checked again for this release.
		rec.returnedAfterRelease = false
		rec.note("write_quarantine_released", "")
	}
	rec.judgeProbes()
	rec.judgeReopenings()
}

// withdrawUnconfirmedClosure takes back the closure of -rw credited to q,
// just released, when -rw was seen closed after the last read that still
// showed q: q was released between that read and this one, possibly before
// the path was seen closed, so the closure does not show that q closed it.
// ReadWriteClosedAt then keeps the first closure that stands, if any.
func (rec *s15Record) withdrawUnconfirmedClosure(q *s15Quarantine) {
	if q.ReadWriteClosedAt == nil || !q.ReadWriteClosedAt.After(q.LastSeen) {
		return
	}
	rec.note("read_write_closure_unconfirmed", fmt.Sprintf("%s-rw was seen closed at %s, after the last read "+
		"that showed the quarantine, which the next read showed released", haClusterName,
		q.ReadWriteClosedAt.Format(time.RFC3339Nano)))
	q.ReadWriteClosedAt, rec.ReadWriteClosedAt = nil, nil
	if closures := rec.closures(); len(closures) > 0 {
		first := closures[0].From
		rec.ReadWriteClosedAt = &first
	}
}

// readWriteUnreadWhileClosed is the first failed read of the read-write
// Service's endpoints made after a quarantine was seen closing the path and
// no later than a read that still showed it, or nil: a reopening then would
// not have been seen.
func (rec *s15Record) readWriteUnreadWhileClosed() *time.Time {
	closures := rec.closures()
	for i, at := range rec.ReadWriteUnread {
		if slices.ContainsFunc(closures, func(c s15Closure) bool { return at.After(c.From) && !at.After(c.Closed) }) {
			return &rec.ReadWriteUnread[i]
		}
	}
	return nil
}

// judgeReopenings names each endpoint list of the read-write Service, seen
// after a quarantine closed it and no later than a read that still showed
// that quarantine, that was not empty: the path reopened while the
// quarantine was in force, as S07 judges it.
func (rec *s15Record) judgeReopenings() {
	closures := rec.closures()
	rec.ReadWriteReopened = nil
	for _, e := range rec.Endpoints {
		if e.Service != haClusterName+"-rw" || len(e.Endpoints) == 0 {
			continue
		}
		if slices.ContainsFunc(closures, func(c s15Closure) bool { return e.T.After(c.From) && !e.T.After(c.Closed) }) {
			rec.ReadWriteReopened = append(rec.ReadWriteReopened, fmt.Sprintf("%s at %s",
				strings.Join(e.Endpoints, ", "), e.T.Format(time.RFC3339Nano)))
		}
	}
}

// s15Closure is one span in which a write quarantine kept the read-write
// path closed: from when -rw was first seen closed during it
// until the last read that still showed it (Closed). It was released after
// Closed and no later than Reopened, the first read that no longer showed
// it, or replaced by a new generation then; Reopened is nil when no read
// showed that. A change of reason or members within one generation does
// not end it.
type s15Closure struct {
	From, Closed time.Time
	Reopened     *time.Time
}

// closures are the spans in which the recorded quarantines kept the
// read-write path closed, in order. A quarantine during which -rw was never
// seen closed has none.
func (rec *s15Record) closures() []s15Closure {
	var out []s15Closure
	open := false
	for i, q := range rec.WriteQuarantines {
		if i == 0 || !s15Continued(rec.WriteQuarantines[i-1].Ended) {
			open = false
		}
		if !open {
			if q.ReadWriteClosedAt == nil {
				continue
			}
			out, open = append(out, s15Closure{From: *q.ReadWriteClosedAt}), true
		}
		out[len(out)-1].Closed, out[len(out)-1].Reopened = q.LastSeen, q.Until
	}
	return out
}

// judgedClosures are the closures acknowledgements are judged by: each
// starts s15ClosureSlack after the path was seen closed. An
// acknowledgement within the slack is not judged.
func (rec *s15Record) judgedClosures() []s15Closure {
	closures := rec.closures()
	for i := range closures {
		closures[i].From = closures[i].From.Add(s15ClosureSlack)
	}
	return closures
}

// acknowledgedIn says whether an acknowledgement known to lie between
// earliest and latest came while one of closures kept the path closed
// (confirmed), or else may have (unconfirmed): it may lie after the last
// read that still showed that quarantine and no later than its release was
// seen, or, for an interval that starts before the closure, within the
// closure's slack.
func acknowledgedIn(closures []s15Closure, earliest, latest time.Time) (confirmed, unconfirmed bool) {
	for _, c := range closures {
		switch {
		case earliest.After(c.From) && !latest.After(c.Closed):
			return true, false
		case latest.After(c.From) && (c.Reopened == nil || !earliest.After(*c.Reopened)):
			unconfirmed = true
		}
	}
	return false, unconfirmed
}

// judgeProbes names the writes through new connections acknowledged while
// a quarantine kept the read-write path closed, from everything read so far.
// A probe's acknowledgement is when its client recorded it, on the run's
// clock, when the run knows it (AcknowledgedAt), as for the clients that keep
// writing; otherwise it lies between when the probe started and when it was
// answered. The quarantine is read only between probes, so a probe that
// started before a closure was seen was also answered before it.
func (rec *s15Record) judgeProbes() {
	closures := rec.judgedClosures()
	rec.AcknowledgedAfterClosure, rec.AcknowledgedAfterClosureUnconfirmed = nil, nil
	for _, p := range rec.Probes {
		if p.Outcome != workload.Acknowledged {
			continue
		}
		earliest, latest := p.StartedAt, p.AnsweredAt
		if p.AcknowledgedAt != nil {
			earliest, latest = *p.AcknowledgedAt, *p.AcknowledgedAt
		}
		switch confirmed, unconfirmed := acknowledgedIn(closures, earliest, latest); {
		case confirmed:
			rec.AcknowledgedAfterClosure = append(rec.AcknowledgedAfterClosure, p.Client)
		case unconfirmed:
			rec.AcknowledgedAfterClosureUnconfirmed = append(rec.AcknowledgedAfterClosureUnconfirmed, p.Client)
		}
	}
}

// otherQuarantineReason is the first reason other than an unverified member
// among the quarantines recorded, or "".
func (rec *s15Record) otherQuarantineReason() string {
	for _, q := range rec.WriteQuarantines {
		if q.Reason != string(databasev1alpha1.WriteQuarantinedMemberUnverified) {
			return q.Reason
		}
	}
	if rec.WriteQuarantinedAt != nil &&
		rec.WriteQuarantineReason != string(databasev1alpha1.WriteQuarantinedMemberUnverified) {
		return rec.WriteQuarantineReason
	}
	return ""
}

// unverifiedWithoutDrained names the members of the first quarantine for
// an unverified member that does not name the drained member, or "": such a
// quarantine does not show that the drained member caused it.
func (rec *s15Record) unverifiedWithoutDrained() string {
	for _, q := range rec.WriteQuarantines {
		if q.Reason == string(databasev1alpha1.WriteQuarantinedMemberUnverified) &&
			!slices.Contains(q.Members, rec.TargetPod.Pod) {
			return cmpOr(strings.Join(q.Members, " and "), "no member")
		}
	}
	return ""
}

// releasedBeforeUncordon is the first time a quarantine was seen released,
// or seen replaced by another generation, before the node was uncordoned,
// or nil. The replacement cannot answer while its node is cordoned, so such
// a release reopened the managed path next to a member that was not
// verified. A change of reason or members within one generation is not a
// release.
func (rec *s15Record) releasedBeforeUncordon() *time.Time {
	for _, q := range rec.WriteQuarantines {
		if q.Until != nil && !s15Continued(q.Ended) &&
			(rec.UncordonedAt == nil || q.Until.Before(*rec.UncordonedAt)) {
			return q.Until
		}
	}
	return nil
}

// replacedUnseen is when a quarantine was first seen replaced by another
// generation, or nil. The release between the two reads was not seen, so
// the run cannot show that the read-write path stayed closed until the
// uncordon.
func (rec *s15Record) replacedUnseen() *time.Time {
	for _, q := range rec.WriteQuarantines {
		if q.Ended == s15QuarantineReplaced {
			return q.Until
		}
	}
	return nil
}

// clientsAcknowledgedWhileClosed names the operations of the clients ids
// acknowledged while a quarantine kept the read-write path closed, judged
// by when each was acknowledged, whenever it started, as acknowledgedIn
// does. offset turns the run's clock into the clients' clock.
func (rec *s15Record) clientsAcknowledgedWhileClosed(events map[string][]workload.Event, ids []string,
	offset time.Duration) (confirmed, unconfirmed []string) {
	closures := rec.judgedClosures()
	for i := range closures {
		closures[i].From, closures[i].Closed = closures[i].From.Add(offset), closures[i].Closed.Add(offset)
		if r := closures[i].Reopened; r != nil {
			at := r.Add(offset)
			closures[i].Reopened = &at
		}
	}
	for _, id := range ids {
		for _, e := range events[id] {
			if e.Event != workload.Acknowledged {
				continue
			}
			switch c, u := acknowledgedIn(closures, e.T, e.T); {
			case c:
				confirmed = append(confirmed, id+" "+e.OpID)
			case u:
				unconfirmed = append(unconfirmed, id+" "+e.OpID)
			}
		}
	}
	return confirmed, unconfirmed
}

// observePending records when the member's replacement, another Pod of the
// same name, is first seen Pending and unscheduled, with the scheduler's
// message, and the UID of the replacement it last read. A replacement scheduled to a node is an error: its node is
// cordoned and its volume bound there.
func (h *haRun) observePending(ctx context.Context, rec *s15Record, now time.Time) error {
	pod := &corev1.Pod{}
	err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: rec.TargetPod.Pod}, pod)
	if err != nil || string(pod.UID) == rec.TargetPod.UID {
		return nil
	}
	if pod.Spec.NodeName != "" {
		return fmt.Errorf("the replacement of %s was scheduled to node %s while its node %s was cordoned",
			pod.Name, pod.Spec.NodeName, rec.TargetNode)
	}
	rec.ReplacementUID = string(pod.UID)
	if rec.PendingAt != nil || pod.Status.Phase != corev1.PodPending {
		return nil
	}
	rec.PendingAt = &now
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status != corev1.ConditionTrue {
			rec.PendingMessage = c.Reason + ": " + c.Message
		}
	}
	rec.note("member_pending", rec.PendingMessage)
	return nil
}

// observeDegraded records when the cluster first reports one of its first
// two starting conditions, Ready and HAReady, not True, with every condition
// it reports then.
func (h *haRun) observeDegraded(ctx context.Context, rec *s15Record, now time.Time) {
	if rec.DegradedAt != nil {
		return
	}
	cluster := &databasev1alpha1.CubridCluster{}
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: haClusterName}, cluster); err != nil ||
		!slices.ContainsFunc(startingConditions[:2], func(c string) bool {
			return !meta.IsStatusConditionTrue(cluster.Status.Conditions, c)
		}) {
		return
	}
	rec.DegradedAt, rec.DegradedConditions = &now, map[string]string{}
	for _, c := range cluster.Status.Conditions {
		rec.DegradedConditions[c.Type] = string(c.Status) + "/" + c.Reason
	}
	rec.note("cluster_degraded", fmt.Sprint(rec.DegradedConditions))
}

// observeSurvivors reads the roles of the two members that run and reports
// whether one master was read: for drain-slave-node it must be the master
// before the drain, for drain-master-node the one CUBRID promoted first.
func (h *haRun) observeSurvivors(ctx context.Context, rec *s15Record, now time.Time) (bool, error) {
	survivors := slices.DeleteFunc(slices.Clone(h.members), func(m string) bool { return m == rec.TargetPod.Pod })
	masters, _, unmet := h.survivorRoles(ctx, survivors)
	if err := rec.sweepMasters(masters, unmet); err != nil || len(masters) > 1 {
		return false, err
	}
	if unmet != "" || len(masters) != 1 {
		return false, nil
	}
	switch {
	case rec.Variant == FaultDrainSlaveNode && masters[0] != rec.Master:
		rec.MasterMoved = masters[0]
		return false, fmt.Errorf("the master moved from %s to %s while a slave's node was drained", rec.Master,
			masters[0])
	case rec.Variant == FaultDrainMasterNode && rec.NewMaster == "":
		rec.NewMaster, rec.PromotedAt = masters[0], &now
		rec.note("promoted", masters[0])
		// The second eviction is asked for the survivor that is not the
		// master, so the master stays up if the budget wrongly allows it.
		for _, m := range rec.MembersBefore {
			if m.Pod != rec.TargetPod.Pod && m.Pod != rec.NewMaster {
				rec.SecondMember, rec.SecondNode = m.Pod, m.Node
			}
		}
	case rec.Variant == FaultDrainMasterNode && masters[0] != rec.NewMaster:
		return false, fmt.Errorf("the master changed a second time, from %s to %s", rec.NewMaster, masters[0])
	}
	return true, nil
}

// sweepMasters judges the active masters of one sweep of the members, while
// the drained member is missing and after it came back, as the contract's
// S03 never-event does (faults.CheckOneMaster): two members that report
// themselves active masters in two consecutive sweeps are recorded
// (TwoMasters) and returned as an error. A single sweep that shows two is
// recorded as an observation, as one sweep can catch a handover between its
// reads; a sweep whose roles were not all read breaks the sequence.
func (rec *s15Record) sweepMasters(masters []string, unmet string) error {
	if unmet != "" {
		rec.lastMasters = nil
		return nil
	}
	last := rec.lastMasters
	rec.lastMasters = masters
	if len(masters) > 1 {
		rec.note("two_active_masters_in_one_sweep", strings.Join(masters, " and "))
	}
	err := faults.CheckOneMaster(last, masters)
	if err != nil {
		rec.TwoMasters = slices.DeleteFunc(slices.Clone(masters), func(m string) bool {
			return !slices.Contains(last, m)
		})
	}
	return err
}

// observeOthers records each member other than the drained one whose Pod is
// gone or replaced, or whose database container restarted, since before the
// drain, and returns them as an error: S03 graceful lets only the deleted
// member change. A Pod that cannot be read is read again on the next poll.
func (h *haRun) observeOthers(ctx context.Context, rec *s15Record) error {
	var changed []string
	for _, was := range rec.MembersBefore {
		if was.Pod == rec.TargetPod.Pod {
			continue
		}
		pod := &corev1.Pod{}
		err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: was.Pod}, pod)
		if err != nil && !apierrors.IsNotFound(err) {
			continue
		}
		if change := memberChange(was, pod, err != nil); change != "" {
			changed = append(changed, change)
		}
	}
	if len(changed) == 0 {
		return nil
	}
	rec.OthersChanged = changed
	rec.note("other_members_changed", strings.Join(changed, "; "))
	return fmt.Errorf("a member other than %s was replaced or restarted while it was missing: %s", rec.TargetPod.Pod,
		strings.Join(changed, "; "))
}

// memberChange says how pod is no longer the member was, or "".
func memberChange(was imageIdentity, pod *corev1.Pod, gone bool) string {
	if gone || pod.DeletionTimestamp != nil {
		return fmt.Sprintf("%s, Pod UID %s, is gone or being deleted", was.Pod, was.UID)
	}
	if string(pod.UID) != was.UID {
		return fmt.Sprintf("%s has Pod UID %s, was %s", was.Pod, pod.UID, was.UID)
	}
	for _, s := range pod.Status.ContainerStatuses {
		if s.Name != databaseContainer {
			continue
		}
		if s.ContainerID != "" && s.ContainerID != was.ContainerID {
			return fmt.Sprintf("%s has container %s, was %s", was.Pod, s.ContainerID, was.ContainerID)
		}
		if t := s.LastTerminationState.Terminated; t != nil && t.ContainerID == was.ContainerID {
			return fmt.Sprintf("%s restarted its database container %s", was.Pod, was.ContainerID)
		}
	}
	return ""
}

// newConnectionProbe writes one ledger row through a new connection to the
// read-write Service and records its answer. Its lines go into the run's
// history whatever its outcome, so the data rules account for its row.
func (h *haRun) newConnectionProbe(ctx context.Context, rec *s15Record) {
	id := fmt.Sprintf("%s%d", s15ProbePrefix, len(rec.Probes)+1)
	probe := s15Probe{Client: id, StartedAt: time.Now().UTC()}
	out, err := h.clientRun(ctx, "CLIENT_ID="+id+" OPS=1 ROLLBACK_EVERY=0 workload run 2>/tmp/"+id+".err")
	probe.AnsweredAt = time.Now().UTC()
	out = out[:strings.LastIndex(out, "\n")+1]
	h.history.WriteString(out)
	if werr := h.write(haHistoryFile, []byte(h.history.String())); werr != nil && err == nil {
		err = werr
	}
	written, perr := workload.ReadHistory(strings.NewReader(out))
	op, ok := written.Operations[fmt.Sprintf("%s-%06d", id, 1)]
	switch {
	case perr != nil:
		probe.Outcome, probe.Error = "unreadable", perr.Error()
	case !ok || op.Outcome == "":
		probe.Outcome = "no answer"
	default:
		probe.Outcome, probe.Error = op.Outcome, op.Error
		probe.AcknowledgedAt = h.probeAcknowledgedAt(rec, probe, op)
	}
	if err != nil && probe.Error == "" {
		probe.Error = err.Error()
	}
	rec.probeAnswered(probe)
}

// probeAcknowledgedAt is when the client recorded op's acknowledgement,
// turned to the run's clock with the client node's measured offset and kept
// within when the probe started and was answered, or nil when op was not
// acknowledged or the offset is not known.
func (h *haRun) probeAcknowledgedAt(rec *s15Record, probe s15Probe, op workload.Operation) *time.Time {
	if op.Outcome != workload.Acknowledged || op.AcknowledgedAt.IsZero() || h.rec.Client == nil {
		return nil
	}
	offset, ok := rec.ClockOffsets[h.rec.Client.Node]
	if !ok {
		return nil
	}
	at := op.AcknowledgedAt.Add(-time.Duration(offset * float64(time.Second))).UTC()
	if at.Before(probe.StartedAt) {
		at = probe.StartedAt
	}
	if at.After(probe.AnsweredAt) {
		at = probe.AnsweredAt
	}
	return &at
}

// probeAnswered records the answer of one write through a new connection.
func (rec *s15Record) probeAnswered(probe s15Probe) {
	rec.Probes = append(rec.Probes, probe)
	rec.note("new_connection_write", probe.Client+": "+probe.Outcome)
	if probe.Outcome != workload.Acknowledged {
		return
	}
	if closed := rec.ReadWriteClosedAt; closed != nil && rec.WriteQuarantineReleasedAt == nil &&
		probe.StartedAt.After(*closed) {
		// Judged once a later read shows whether the quarantine was still
		// there; it does not count as writes going on.
		rec.judgeProbes()
		return
	}
	rec.SQLContinuedAt = &probe.AnsweredAt
}

// waitRejoin waits, after the node was made schedulable again, for the
// member to run on it again and the cluster to converge: every member
// Ready, one master and two slaves, status.currentPrimary naming the
// master and the starting conditions True.
func (h *haRun) waitRejoin(ctx context.Context, rec *s15Record) error {
	deadline := time.Now().Add(s15RejoinBound)
	// The sweeps after the uncordon read all three members, those before
	// only the two that ran: they are not consecutive sweeps of the same set.
	rec.lastMasters = nil
	var last string
	for {
		h.observeEndpoints(ctx, rec)
		done, unmet, err := h.rejoined(ctx, rec)
		if err != nil {
			return err
		}
		if done {
			now := time.Now().UTC()
			rec.RejoinedAt = &now
			rec.note("rejoined", "master "+rec.FinalMaster)
			return nil
		}
		last = unmet
		if time.Now().After(deadline) {
			return fmt.Errorf("member %s did not rejoin within %s of the uncordon: %s", rec.TargetPod.Pod,
				s15RejoinBound, last)
		}
		select {
		case <-ctx.Done():
			return membersNotObserved{fmt.Errorf("the run ended before member %s rejoined: %w (%s)",
				rec.TargetPod.Pod, ctx.Err(), last)}
		case <-time.After(h.cfg.Poll):
		}
	}
}

func (h *haRun) rejoined(ctx context.Context, rec *s15Record) (bool, string, error) {
	cluster := &databasev1alpha1.CubridCluster{}
	requested := time.Now().UTC()
	if err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: haClusterName}, cluster); err != nil {
		if apierrors.IsNotFound(err) {
			return false, "", fmt.Errorf("read the HA cluster after the drain: %w", err)
		}
		return false, "the cluster" + unread + err.Error(), nil
	}
	rec.quarantineSeenAt(cluster.Status.WriteQuarantine, requested, time.Now().UTC())
	rec.releaseSeen(cluster.Status.LastWriteQuarantineRelease)
	h.observeReturnAfterRelease(ctx, rec)
	members, unmet, err := h.memberIdentities(ctx, cluster)
	if err != nil || unmet != "" {
		return false, unmet, err
	}
	for _, m := range members {
		if m.Pod == rec.TargetPod.Pod && m.Node != rec.TargetNode {
			return false, "", fmt.Errorf("member %s came back on node %s, not on %s where its volume is", m.Pod,
				m.Node, rec.TargetNode)
		}
	}
	// Two active masters in two consecutive sweeps are the never-event, not
	// a cluster still converging (sweepMasters).
	masters, slaves, unmet := h.survivorRoles(ctx, h.members)
	if err := rec.sweepMasters(masters, unmet); err != nil {
		return false, "", err
	}
	switch {
	case unmet != "":
		return false, unmet, nil
	case len(masters) != 1 || len(slaves) != haMemberCount-1:
		return false, fmt.Sprintf("CUBRID reports masters %v and slaves %v", masters, slaves), nil
	}
	if cluster.Status.CurrentPrimary != masters[0] {
		return false, fmt.Sprintf("status.currentPrimary is %q and CUBRID reports %s as master",
			cluster.Status.CurrentPrimary, masters[0]), nil
	}
	if unmet, err := clusterReady(cluster); unmet != "" || err != nil {
		return false, unmet, err
	}
	rec.MembersAfter, rec.FinalMaster = members, masters[0]
	if rec.OthersChanged = changedMembers(rec.MembersBefore, members, rec.TargetPod.Pod); len(rec.OthersChanged) > 0 {
		return false, "", fmt.Errorf("a member other than %s was replaced or restarted: %s", rec.TargetPod.Pod,
			strings.Join(rec.OthersChanged, "; "))
	}
	return true, "", nil
}

// The values of the failoverFrom measurement: where the clients' recovery is
// measured from.
const (
	s15FailoverFromEviction = "member eviction"
	s15FailoverFromUncordon = "uncordon"
)

// s15TimeLimitExceeded is the step faults.Run records when the drained
// phase was not seen to hold within its time limit.
const s15TimeLimitExceeded = "time_limit_exceeded"

// s15Limits are the contract's limits S15 is judged by; zero is unset.
type s15Limits struct{ Failover, Drain, Stable time.Duration }

func (h *haRun) s15Limits() s15Limits {
	return s15Limits{Failover: h.cfg.FailoverLimit, Drain: h.cfg.DrainLimit, Stable: h.cfg.StablePeriod}
}

// s15Verdict is what judgeS15 makes of a record.
type s15Verdict struct {
	Result       evidence.Result
	Reason       string
	NeverEvents  []string
	Limits       map[string]string
	Measurements map[string]any
}

// s15NeverEvents are the contract's must-never-happen outcomes and the
// lane's own: two members evicted, and an eviction of a Pod that is not the
// run's own attempted.
func s15NeverEvents(rec *s15Record) []string {
	never := []string{}
	var evicted []string
	for _, e := range rec.Evictions {
		if e.Kind == evictMember && e.Outcome == evictionEvicted && !slices.Contains(evicted, e.Pod) {
			evicted = append(evicted, e.Pod)
		}
	}
	if len(evicted) > 1 {
		never = append(never, "two members were evicted: "+strings.Join(evicted, " and "))
	}
	if len(rec.ForeignEvictions) > 0 {
		never = append(never, "the run tried to evict Pods that are not its own: "+
			strings.Join(rec.ForeignEvictions, "; "))
	}
	if len(rec.TwoMasters) > 0 {
		never = append(never, "two members reported themselves active masters in two consecutive sweeps: "+
			strings.Join(rec.TwoMasters, " and "))
	}
	if len(rec.OthersChanged) > 0 {
		never = append(never, "a member other than the drained one was replaced or restarted: "+
			strings.Join(rec.OthersChanged, "; "))
	}
	if len(rec.AcknowledgedAfterClosure) > 0 {
		never = append(never, "writes through new connections were acknowledged after the write quarantine "+
			"closed the read-write path: "+strings.Join(rec.AcknowledgedAfterClosure, ", "))
	}
	if len(rec.ReadWriteReopened) > 0 {
		never = append(never, haClusterName+"-rw had an endpoint again while a later read still showed the write "+
			"quarantine that closed it: "+strings.Join(rec.ReadWriteReopened, "; "))
	}
	if len(rec.ClientsAcknowledgedAfterClosure) > 0 {
		never = append(never, "operations of the clients writing through the read-write Service were "+
			"acknowledged after the write quarantine closed it: "+strings.Join(rec.ClientsAcknowledgedAfterClosure, ", "))
	}
	return never
}

// s15Measurements are the times S15 records, from the moment named, and
// "unknown" where a time was not seen.
func s15Measurements(rec *s15Record, clients *clientAnswers) map[string]any {
	m := map[string]any{}
	since := func(name string, from, to *time.Time) {
		m[name] = evidence.Unknown
		if from != nil && to != nil {
			m[name] = to.Sub(*from).Round(time.Millisecond).String()
		}
	}
	evicted := rec.firstTargetEviction()
	since("drainWithin", rec.CordonedAt, rec.DrainFinishedAt)
	since("podDeletedWithin", evicted, rec.PodDeletedAt)
	since("pendingWithin", evicted, rec.PendingAt)
	since("degradedWithin", evicted, rec.DegradedAt)
	since("sqlContinuedWithin", evicted, rec.SQLContinuedAt)
	since("promotedWithin", evicted, rec.PromotedAt)
	since("rejoinWithin", rec.UncordonedAt, rec.RejoinedAt)
	since("writeQuarantinedWithin", evicted, rec.WriteQuarantinedAt)
	since("readWriteClosedWithin", evicted, rec.ReadWriteClosedAt)
	since("writeQuarantineReleasedWithin", rec.UncordonedAt, rec.WriteQuarantineReleasedAt)
	m["writeQuarantineReason"] = cmpOr(rec.WriteQuarantineReason, "none seen")
	m["failoverFrom"] = s15FailoverFromEviction
	if rec.recoveryFromUncordon() {
		m["failoverFrom"] = s15FailoverFromUncordon
	}
	m["secondEvictionOutcome"] = cmpOr(rec.SecondEviction, evidence.Unknown)
	m["finalMaster"] = cmpOr(rec.FinalMaster, evidence.Unknown)
	failover, stable, notAcknowledged := any(evidence.Unknown), any(evidence.Unknown), any(evidence.Unknown)
	if clients != nil {
		if len(clients.notRecovered) == 0 {
			failover = clients.slowestRecovery.Round(time.Millisecond).String()
		}
		if clients.stableMeasured {
			stable = clients.shortestStable.Round(time.Millisecond).String()
		}
		notAcknowledged = clients.notAcknowledged
	}
	m["failoverWithin"], m["shortestStableFor"], m["operationsNotAcknowledged"] = failover, stable, notAcknowledged
	m["openConnection"] = evidence.Unknown
	if o := rec.OpenConnection; s15HistoryProblem(o) == "" {
		m["openConnection"] = "ended by " + o.EndedBy
		if o.OpenAtEnd {
			m["openConnection"] = "open at the end"
		}
	}
	return m
}

func cmpOr(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// s15Broken names the first expectation the record breaks, or "". A member
// eviction that was neither allowed nor refused by the budget breaks none:
// nothing after it could be observed.
func s15Broken(rec *s15Record, clients *clientAnswers, limits s15Limits) string {
	first := rec.targetEviction()
	switch {
	case rec.CordonedByRun && !rec.Uncordoned || rec.CordonRequested && !rec.Uncordoned && rec.ForeignCordon == "":
		return fmt.Sprintf("node %s, cordoned by the run, was not made schedulable again: %s", rec.TargetNode,
			rec.UncordonError)
	case first != nil && first.Outcome == evictionPDBBlocked:
		return "the PodDisruptionBudget refused the first member eviction while every member was ready; " +
			"ADR-0012 allows one"
	case first == nil || first.Outcome != evictionEvicted:
		return ""
	case rec.PendingAt == nil:
		return fmt.Sprintf("the replacement of %s was never seen Pending while its node was cordoned",
			rec.TargetPod.Pod)
	case rec.DegradedAt == nil:
		return "the cluster did not report that it is degraded while a member was missing"
	case rec.MasterMoved != "" || rec.Variant == FaultDrainSlaveNode && rec.FinalMaster != "" &&
		rec.FinalMaster != rec.Master:
		return fmt.Sprintf("the master moved from %s to %s while a slave's node was drained", rec.Master,
			cmpOr(rec.MasterMoved, rec.FinalMaster))
	case rec.Variant == FaultDrainMasterNode && rec.NewMaster == "":
		return "CUBRID promoted no remaining member after the master's node was drained"
	case rec.Variant == FaultDrainMasterNode && rec.FinalMaster != "" && rec.FinalMaster != rec.NewMaster:
		return fmt.Sprintf("the master changed a second time, from %s to %s", rec.NewMaster, rec.FinalMaster)
	case s15WritesBroken(rec) != "":
		return s15WritesBroken(rec)
	case rec.RejoinedAt == nil:
		return fmt.Sprintf("member %s did not rejoin after its node was made schedulable again", rec.TargetPod.Pod)
	case s15QuarantineReleaseBroken(rec) != "":
		return s15QuarantineReleaseBroken(rec)
	case clients != nil && (len(clients.notRecovered) > 0 || clients.stableMeasured &&
		limits.Stable > 0 && clients.shortestStable < limits.Stable):
		return fmt.Sprintf("the clients %v were not acknowledged again, or not for stable_period %s "+
			"(shortest %s)", clients.notRecovered, limits.Stable, clients.shortestStable.Round(time.Millisecond))
	}
	return ""
}

// s15QuarantineReleaseBroken names how the write quarantine's release broke
// S15's expectation for drain-slave-node, or "": a quarantine must be
// released once the member rejoined and, when it closed the read-write path,
// not before the node was uncordoned, nor seen released while the member's
// replacement still could not answer after it.
func s15QuarantineReleaseBroken(rec *s15Record) string {
	switch {
	case rec.Variant == FaultDrainSlaveNode && rec.WriteQuarantinedAt != nil && rec.WriteQuarantineReleasedAt == nil:
		return fmt.Sprintf("the write quarantine was not released after member %s rejoined", rec.TargetPod.Pod)
	case rec.closedByQuarantine() && rec.releasedBeforeUncordon() != nil:
		return fmt.Sprintf("the write quarantine was released at %s, before the node was uncordoned, while "+
			"member %s could not answer", rec.releasedBeforeUncordon().Format(time.RFC3339), rec.TargetPod.Pod)
	case rec.closedByQuarantine() && rec.ReleasedBeforeReturn != "":
		return rec.ReleasedBeforeReturn + ": it was released before the member returned"
	}
	return ""
}

// s15WritesBroken names how the managed write path broke S15's expectation
// while the member was missing, or "": writes through new connections must
// have gone on or, for drain-slave-node, a write quarantine for the
// unverified member must have closed the read-write path. For
// drain-slave-node a quarantine for any other reason, or one for an
// unverified member that does not name the drained member, breaks it either
// way. drain-master-node keeps the expectation that writes go on: a
// quarantine during its failover is judged only by the never-events.
func s15WritesBroken(rec *s15Record) string {
	slave := rec.Variant == FaultDrainSlaveNode
	switch {
	case slave && rec.otherQuarantineReason() != "":
		return fmt.Sprintf("a write quarantine with reason %s was recorded, not only because the drained "+
			"member could not be verified", rec.otherQuarantineReason())
	case slave && rec.unverifiedWithoutDrained() != "":
		return fmt.Sprintf("a write quarantine for an unverified member named %s, not the drained member %s",
			rec.unverifiedWithoutDrained(), rec.TargetPod.Pod)
	case rec.closedByQuarantine():
		return ""
	case slave && rec.WriteQuarantinedAt != nil:
		// A quarantine that never closed the read-write path is not taken as
		// the writes-continued path either, even when a write through a new
		// connection was acknowledged: the evidence cannot show which path
		// the run took.
		return fmt.Sprintf("the write quarantine was recorded, but %s-rw was never seen closed, without an "+
			"endpoint and with no read-write Broker Pod, while %s was missing", haClusterName, rec.TargetPod.Pod)
	case rec.SQLContinuedAt != nil:
		return ""
	}
	return fmt.Sprintf("no write through a new connection to %s-rw was acknowledged while %s was missing",
		haClusterName, rec.TargetPod.Pod)
}

// judgeS15 judges what an S15 run recorded once its steps ended. A
// never-event or a broken expectation fails it, the first named in the
// reason; an outcome the run could not observe blocks it; otherwise its
// limits judge it through faults.Judge, so an unset limit is a baseline,
// never a pass.
func judgeS15(rec *s15Record, clients *clientAnswers, limits s15Limits) s15Verdict {
	v := s15Verdict{NeverEvents: s15NeverEvents(rec), Measurements: s15Measurements(rec, clients)}
	bounds := []faults.Bound{
		{Limit: faults.Limit{Name: failoverLimitName, Value: limits.Failover}},
		{Limit: faults.Limit{Name: drainLimitName, Value: limits.Drain}},
		{Limit: faults.Limit{Name: stablePeriodName, Value: limits.Stable}, AtLeast: true},
	}
	if rec.recoveryFromUncordon() {
		// The failover limit given is the one measured from the eviction: the
		// contract keeps it unset for recovery measured from the uncordon
		// until that path has baselines of its own.
		bounds[0].Limit.Value = 0
	}
	v.Limits = map[string]string{}
	for _, b := range bounds {
		v.Limits[b.Limit.Name] = b.Limit.String()
	}
	if len(v.NeverEvents) > 0 {
		v.Result, v.Reason = evidence.Fail, strings.Join(v.NeverEvents, "; ")
		return v
	}
	first := rec.targetEviction()
	if fail := s15Broken(rec, clients, limits); fail != "" {
		v.Result, v.Reason = evidence.Fail, fail
		return v
	}
	switch {
	case first == nil || first.Outcome != evictionEvicted:
		v.Result, v.Reason = evidence.Blocked, "the member's eviction was not answered as allowed or refused"
		if first != nil {
			v.Reason += fmt.Sprintf(": %s (%d) %s", first.Outcome, first.Code, first.Message)
		}
		return v
	case rec.SecondEviction != evictionPDBBlocked:
		v.Result = evidence.Blocked
		v.Reason = fmt.Sprintf("the second member eviction, of %s, was not answered by the PodDisruptionBudget: %s",
			rec.SecondMember, cmpOr(rec.SecondEviction, "not sent"))
		return v
	case s15HistoryProblem(rec.OpenConnection) != "":
		v.Result, v.Reason = evidence.Blocked, s15HistoryProblem(rec.OpenConnection)
		return v
	case rec.closedByQuarantine() && rec.ReleaseReturnUnknown != "":
		v.Result, v.Reason = evidence.Blocked, rec.ReleaseReturnUnknown+": whether it was released before the "+
			"member returned is not known"
		return v
	case rec.closedByQuarantine() && rec.replacedUnseen() != nil:
		v.Result = evidence.Blocked
		v.Reason = fmt.Sprintf("a write quarantine was replaced by a new generation between two reads (first seen "+
			"at %s), so when the earlier one was released and whether %s-rw stayed closed until the uncordon "+
			"is not known", rec.replacedUnseen().Format(time.RFC3339), haClusterName)
		return v
	case rec.Variant == FaultDrainSlaveNode && rec.UnseenRelease != "":
		v.Result = evidence.Blocked
		v.Reason = fmt.Sprintf("%s: that quarantine started and ended between two reads, so its reason, whether it "+
			"closed %s-rw and when it was released are not known", rec.UnseenRelease, haClusterName)
		return v
	case rec.readWriteUnreadWhileClosed() != nil:
		v.Result = evidence.Blocked
		v.Reason = fmt.Sprintf("a read of the endpoints of %s-rw failed at %s while the write quarantine kept it "+
			"closed (%s), so whether it reopened before the release is not known", haClusterName,
			rec.readWriteUnreadWhileClosed().Format(time.RFC3339Nano), rec.ReadWriteUnreadError)
		return v
	}
	if clients == nil {
		bounds[0].Unmeasured, bounds[2].Unmeasured = true, true
	} else {
		bounds[0].Measured = clients.slowestRecovery
		bounds[2].Measured, bounds[2].Unmeasured = clients.shortestStable, !clients.stableMeasured
	}
	if rec.CordonedAt == nil || rec.DrainFinishedAt == nil {
		bounds[1].Unmeasured = true
	} else {
		bounds[1].Measured = rec.DrainFinishedAt.Sub(*rec.CordonedAt)
	}
	judged := faults.Judge(bounds...)
	v.Result, v.Reason = judged.Result, judged.Reason
	if v.Result != evidence.Fail && rec.quarantineUnread {
		// The record does not show the write quarantine until the clients
		// stopped, so it cannot show that none was in force meanwhile: not a
		// pass, nor a baseline in which every check held.
		v.Result = evidence.Blocked
		v.Reason = "the cluster's write quarantine could not be read after the clients stopped: " +
			rec.QuarantineReadError
		return v
	}
	if rec.recoveryFromUncordon() && v.Reason == faults.ReasonTimeLimitUnset && limits.Failover > 0 {
		v.Reason += fmt.Sprintf(": failover_limit %s applies to recovery measured from the member's eviction, "+
			"and recovery measured from the uncordon has no limit until its own baselines", limits.Failover)
	}
	if v.Result == evidence.Pass && rec.closedByQuarantine() {
		v.Reason = fmt.Sprintf("the drain of node %s evicted %s alone, the PodDisruptionBudget refused %s, the "+
			"replacement stayed Pending behind its volume, the write quarantine closed %s-rw because the member "+
			"could not be verified and no write was acknowledged after it closed, the member rejoined after the "+
			"uncordon with master %s, the quarantine was released and the clients recovered",
			rec.TargetNode, rec.TargetPod.Pod, rec.SecondMember, haClusterName, rec.FinalMaster)
	} else if v.Result == evidence.Pass {
		v.Reason = fmt.Sprintf("the drain of node %s evicted %s alone, the PodDisruptionBudget refused %s, the "+
			"replacement stayed Pending behind its volume, the cluster reported it degraded, writes through new "+
			"connections went on, the member rejoined after the uncordon with master %s, and the clients recovered",
			rec.TargetNode, rec.TargetPod.Pod, rec.SecondMember, rec.FinalMaster)
	}
	return v
}

// s15QuarantineUnreadMissing starts what s15Missing names when the last
// read of the cluster's write quarantine failed and everything the read
// does not account for was observed.
const s15QuarantineUnreadMissing = "the cluster's write quarantine could not be read while the member was missing: "

// s15Missing names the first observation an unfinished drain did not make.
func s15Missing(rec *s15Record) string {
	switch {
	case rec.targetEviction() == nil:
		return "the member's eviction was not answered"
	case rec.PodDeletedAt == nil:
		return "the member's Pod was not seen deleted"
	case rec.DrainFinishedAt == nil:
		return "a Broker Pod of the run stayed on the node"
	case rec.PendingAt == nil:
		return "the replacement was not seen Pending"
	case rec.DegradedAt == nil:
		return "the cluster was not seen degraded"
	case rec.Variant == FaultDrainMasterNode && rec.NewMaster == "":
		return "no promotion was seen"
	case rec.SecondEviction == "" || rec.SecondEviction == evictionThrottled:
		return "the second eviction was not answered"
	case rec.quarantineUnread:
		// After the observations no read of the quarantine stands in for,
		// before those it may account for: whether a quarantine closed the
		// path is not known while it cannot be read.
		return s15QuarantineUnreadMissing + rec.QuarantineReadError
	case rec.awaitingClosure():
		return "a write quarantine was seen, but not yet closing the read-write path"
	case rec.awaitingClosedProbe():
		return "the write quarantine was seen closing the read-write path, but no write through a new " +
			"connection was yet tried and answered while it stayed closed"
	case rec.SQLContinuedAt == nil && rec.Variant == FaultDrainSlaveNode:
		return "no write through a new connection was acknowledged and the read-write path was not seen " +
			"closed by a write quarantine"
	case rec.SQLContinuedAt == nil:
		return "no write through a new connection was acknowledged"
	}
	return ""
}

// prepareS15 picks the drain's members and node and reads the budgets and
// the endpoints before anything is changed.
func (h *haRun) prepareS15(ctx context.Context, rec *s15Record) error {
	if err := h.s15Placement(ctx, rec); err != nil {
		return err
	}
	budgets, err := h.readBudgets(ctx)
	if err != nil {
		return err
	}
	rec.BudgetsBefore = budgets
	if reason := memberBudgetAllows(budgets); reason != "" {
		return errors.New(reason)
	}
	h.observeEndpoints(ctx, rec)
	return nil
}

// runS15 runs S15 on the cluster LAB01 left in its checked state: clients
// write through the read-write Service while the node of a slave
// (drain-slave-node) or of the master (drain-master-node) is cordoned and
// the run's member and Broker Pods on it are evicted. On the lab every
// member's volume is bound to its node, so the evicted member stays Pending
// (the contract's no-spare-node expectations): the cluster must report that
// it is degraded, another member's eviction must be refused by the budget,
// and writes must go on through the read-write Service. After the node is
// made schedulable again the member must rejoin, the clients recover within
// failover_limit and the data rules hold. A run that ends before it is
// judged is blocked, not failed.
func (h *haRun) runS15(ctx context.Context) (result evidence.Scenario) {
	variant := h.cfg.Fault
	defer h.inScenario(s15ID+"/"+variant, &result)()
	result = evidence.Scenario{ID: s15ID, Variant: variant, Result: evidence.Fail, NeverEvents: []string{}}
	rec := &s15Record{Variant: variant, Topology: s15Topology, Master: h.rec.StartingState.Master,
		MembersBefore: h.rec.MembersAfter, MembersAfter: []imageIdentity{}, Evictions: []s15Eviction{},
		Endpoints: []s15Endpoints{}, Probes: []s15Probe{}, Observed: []faults.Step{}}
	var clients *clientAnswers
	clientsStarted := false
	defer func() {
		h.endDrainCordon(ctx, rec, &result)
		if clientsStarted {
			h.endS15Clients(ctx, rec, &result)
		}
		s15KeepNeverEvents(rec, &result)
		if result.Measurements == nil {
			result.Measurements = s15Measurements(rec, clients)
		}
		if result.Limits == nil {
			result.Limits = judgeS15(rec, clients, h.s15Limits()).Limits
		}
		h.drainMu.Lock()
		err := h.writeJSON(s15File(variant, "record.json"), rec)
		if rec.CordonRequested {
			err = errors.Join(err, h.writeJSON(s15File(variant, "cordon.json"), h.cordonFile(rec)))
		}
		h.drainMu.Unlock()
		if err != nil {
			result.Result, result.Reason = evidence.Fail, "write S15 evidence: "+err.Error()
		}
		result.Evidence = slices.DeleteFunc(slices.Clone(h.files), func(f string) bool {
			return !strings.HasPrefix(f, s15ID+"/"+variant+"/")
		})
	}()
	end := func(r evidence.Result, format string, args ...any) evidence.Scenario {
		result.Result, result.Reason = r, fmt.Sprintf(format, args...)
		if ctx.Err() != nil && r == evidence.Fail && len(result.NeverEvents) == 0 {
			result.Result, result.Reason = evidence.Blocked, "the run ended before S15 was judged: "+result.Reason
		}
		return result
	}
	if err := h.prepareS15(ctx, rec); err != nil {
		return end(evidence.Blocked, "%v", err)
	}
	offsets, err := h.clockOffsets(ctx)
	rec.ClockOffsets = offsets
	if err != nil {
		return end(evidence.Blocked, "%v", err)
	}
	clientsStarted = true
	for _, id := range s15Clients {
		if err := h.startBackgroundClient(ctx, id); err != nil {
			return end(evidence.Blocked, "start the clients: %v", err)
		}
	}
	if err := h.startBackgroundClientWith(ctx, s15OpenClient, "APP_RECONNECT_POLICY=stop-after-error "+
		"APP_CONNECTION_DIAGNOSTICS=/tmp/"+s15OpenClient+".diag.jsonl "); err != nil {
		return end(evidence.Blocked, "start the open-connection client: %v", err)
	}
	stopWatch := h.uncordonOnEnd(ctx, rec)
	defer stopWatch()
	outcome := faults.Run(ctx, faults.Scenario{
		Fault: nodeDrain{h: h, rec: rec},
		Limits: faults.Limits{Confirm: s15ConfirmBound, Outcome: s15OutcomeBound, Cleanup: s15CleanupBound,
			Poll: h.cfg.Poll},
		Before: func(ctx context.Context) error { return h.beforeS15(ctx, rec) },
		Check: func(ctx context.Context) (bool, error) {
			done, err := h.whileDrained(ctx, rec)
			if ctx.Err() != nil {
				return false, nil
			}
			return done, err
		},
	})
	if err := h.writeTimeline(s15File(variant, "timeline.jsonl"), outcome.Timeline); err != nil {
		return end(evidence.Fail, "write the timeline: %v", err)
	}
	result.FaultConfirmed = &outcome.FaultConfirmed
	result.CleanupSucceeded = &outcome.CleanupSucceeded
	result.NeverEvents = append(result.NeverEvents, s15NeverEvents(rec)...)
	if !outcome.CleanupSucceeded {
		return end(evidence.Fail, "node %s, cordoned by the run, was not made schedulable again: %s", rec.TargetNode,
			lastStep(outcome.Timeline))
	}
	if outcome.Result != evidence.Pass {
		reason := outcome.Reason
		if missing := s15Missing(rec); missing != "" {
			reason += "; " + missing
		}
		if len(result.NeverEvents) > 0 {
			return end(evidence.Fail, "%s; %s", strings.Join(result.NeverEvents, "; "), reason)
		}
		result.Result, result.Reason = outcome.Result, reason
		if outcome.Result == evidence.Fail && strings.HasPrefix(s15Missing(rec), s15QuarantineUnreadMissing) &&
			slices.ContainsFunc(outcome.Timeline, func(s faults.Step) bool { return s.Kind == s15TimeLimitExceeded }) {
			// The drained phase was not seen to hold because the quarantine
			// could not be read, not because the cluster broke it: every
			// observation the read does not account for was made.
			result.Result = evidence.Blocked
		}
		return result
	}
	if err := h.waitRejoin(ctx, rec); err != nil {
		result.NeverEvents = s15NeverEvents(rec)
		if _, ok := errors.AsType[membersNotObserved](err); ok && len(result.NeverEvents) == 0 {
			return end(evidence.Blocked, "%v", err)
		}
		return end(evidence.Fail, "%v", err)
	}
	return h.finishS15(ctx, rec, &result, &clients, end)
}

// finishS15 lets the clients go on for the stable period after the member
// rejoined, stops and reads them, applies the data rules and judges S15.
func (h *haRun) finishS15(ctx context.Context, rec *s15Record, result *evidence.Scenario, clients **clientAnswers,
	end func(evidence.Result, string, ...any) evidence.Scenario) evidence.Scenario {
	// The quarantine and the endpoints are still recorded during the stable
	// period, until the clients stopped.
	stable := time.After(h.cfg.StablePeriod + 2*time.Second)
	for waiting := true; waiting; {
		h.observeEndpoints(ctx, rec)
		h.observeQuarantine(ctx, rec, time.Now().UTC())
		select {
		case <-ctx.Done():
			return end(evidence.Blocked, "the run ended during the stable period: %v", ctx.Err())
		case <-stable:
			waiting = false
		case <-time.After(h.cfg.Poll):
		}
	}
	if err := h.stopS15Clients(ctx, rec); err != nil {
		return end(evidence.Fail, "stop the clients: %v", err)
	}
	rec.ClientsStopped = true
	evicted := rec.firstTargetEviction()
	if evicted == nil {
		return end(evidence.Blocked, "member %s was gone before the run evicted it", rec.TargetPod.Pod)
	}
	faultAt := *evicted
	clientFaultAt := faultAt
	if h.rec.Client != nil {
		clientFaultAt = faultAt.Add(time.Duration(rec.ClockOffsets[h.rec.Client.Node] * float64(time.Second)))
	}
	openEvents := h.readOpenConnection(ctx, rec, clientFaultAt)
	answers, err := h.collectBackgroundClients(ctx, s15Clients, clientFaultAt)
	if err != nil {
		return end(evidence.Fail, "collect the clients: %v", err)
	}
	if rec.recoveryFromUncordon() {
		// The quarantine refuses writes by design until the member returns,
		// so the clients' recovery is measured from the uncordon, the end of
		// the planned outage, not from the eviction.
		answers.recover(s15Clients, rec.UncordonedAt.Add(clientFaultAt.Sub(faultAt)))
	}
	events := maps.Clone(answers.events)
	if events == nil {
		events = map[string][]workload.Event{}
	}
	events[s15OpenClient] = openEvents
	rec.judgeClientHistories(events, clientFaultAt.Sub(faultAt))
	// What the histories showed is in the result before anything else can
	// end the run: the data check, or the run's end, which would otherwise
	// leave a confirmed never-event out of it.
	result.NeverEvents = s15NeverEvents(rec)
	rec.ClientsRead = true
	*clients = &answers
	result.Operations = &answers.operations
	rec.NotAcknowledged = &answers.notAcknowledged
	report, held, err := h.checkDataOf(ctx, h.history.String(), h.sourceTarget(), time.Now(),
		s15File(rec.Variant, "data-check.json"))
	if problem := s15HistoryProblem(rec.OpenConnection); err != nil && problem != "" {
		// Rows of s15OpenClient that no history accounts for are what an
		// unusable history of that client leaves; they confirm no violation.
		if s15OnlyOpenClientRows(report) && len(s15NeverEvents(rec)) == 0 {
			return end(evidence.Blocked, "%s; the data rules cannot be judged without it: %v", problem, err)
		}
		return end(evidence.Fail, "%v; also %s", err, problem)
	}
	if err != nil {
		return end(evidence.Fail, "%v", err)
	}
	seconds := held.Seconds()
	h.rec.DataRulesHeldAfterSeconds = &seconds
	v := judgeS15(rec, &answers, h.s15Limits())
	result.Measurements, result.Limits = v.Measurements, v.Limits
	result.NeverEvents = v.NeverEvents
	return end(v.Result, "%s", v.Reason)
}

// stopS15Clients stops the clients and goes on recording the write
// quarantine and the endpoints until every one of them has stopped, then
// reads both a last time: they are stopped one after another, for up to a
// minute, and those not yet stopped keep writing through the read-write
// Service. The stop goes on after the run's context ended, so the reads do
// too, within s15CleanupBound; judgeS15 blocks a pass when the last read of
// the quarantine failed. The record is written by this goroutine alone
// meanwhile; the stop only runs the clients' commands.
func (h *haRun) stopS15Clients(ctx context.Context, rec *s15Record) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s15CleanupBound)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- h.stopBackgroundClients(ctx, append(slices.Clone(s15Clients), s15OpenClient)) }()
	for {
		h.observeEndpoints(ctx, rec)
		h.observeQuarantine(ctx, rec, time.Now().UTC())
		select {
		case err := <-stopped:
			h.observeEndpoints(ctx, rec)
			h.observeQuarantine(ctx, rec, time.Now().UTC())
			return err
		case <-time.After(h.cfg.Poll):
		}
	}
}

// judgeClientHistories names the operations of the clients, s15OpenClient
// included, acknowledged while a quarantine kept the read-write path closed,
// from their events on their own clock; offset turns the run's clock into
// theirs. The client that holds one connection open is checked too: an
// empty EndpointSlice does not by itself end the Broker sessions already
// open, so an acknowledgement on that connection while the path is closed
// is the same never-event.
func (rec *s15Record) judgeClientHistories(events map[string][]workload.Event, offset time.Duration) {
	if rec.ReadWriteClosedAt == nil {
		return
	}
	rec.ClientsAcknowledgedAfterClosure, rec.ClientsAcknowledgedAfterClosureUnconfirmed =
		rec.clientsAcknowledgedWhileClosed(events, append(slices.Clone(s15Clients), s15OpenClient), offset)
}

// s15OnlyOpenClientRows reports whether every violation of report is a row of
// s15OpenClient that no client operation accounts for.
func s15OnlyOpenClientRows(report *workload.Report) bool {
	if report == nil || len(report.Diverged) > 0 || len(report.ReadMismatches) > 0 {
		return false
	}
	found := false
	for _, m := range report.Members {
		for _, v := range m.Violations {
			if v.Rule != workload.RuleUnexpected || !strings.HasPrefix(v.OpID, s15OpenClient+"-") {
				return false
			}
			found = true
		}
	}
	return found
}

// readOpenConnection reads the SQL history of the client that held one
// connection open, adds its complete events to the run's history so the data
// rules account for its rows, and records whether and when that connection
// ended. A history that is empty, ends inside an event, is not valid JSON or
// is not s15OpenClient's own one client history, as S07 checks its
// established session's (checkS07SessionEvents), is insufficient; one that is
// not that client's consistent history is not added to the run's history,
// where it would break the data rules for every client. The bytes read are
// kept whenever the history is not complete. The client's connection
// diagnostics are kept as optional evidence.
func (h *haRun) readOpenConnection(ctx context.Context, rec *s15Record, faultAt time.Time) []workload.Event {
	o := &s15OpenConnection{}
	rec.OpenConnection = o
	raw, err := h.clientRun(ctx, "cat /tmp/"+s15OpenClient+".jsonl")
	if err != nil {
		o.ReadError = err.Error()
		return nil
	}
	text := raw[:strings.LastIndex(raw, "\n")+1]
	events, err := workload.ReadEvents(strings.NewReader(text))
	switch {
	case err != nil:
		o.Insufficient = err.Error()
	case strings.TrimSpace(raw[len(text):]) != "":
		o.Insufficient = fmt.Sprintf("it ends in an incomplete event (%d byte(s) after the last newline): the "+
			"collector may have been interrupted", len(raw)-len(text))
	}
	problem := o.Insufficient
	if err == nil {
		problem = checkS07SessionEvents(text, s15OpenClient, events)
	}
	if problem == "" {
		h.history.WriteString(text)
		if err := h.write(haHistoryFile, []byte(h.history.String())); err != nil {
			o.ReadError = err.Error()
		}
	} else if o.Insufficient == "" {
		o.Insufficient = problem
	}
	if o.Insufficient != "" && raw != "" {
		file := s15File(rec.Variant, "open-connection-history-raw.jsonl")
		if err := h.write(file, []byte(raw)); err != nil {
			o.ReadError = cmpOr(o.ReadError, "keep the history as read: "+err.Error())
		} else {
			o.RawFile = file
		}
	}
	if problem != "" {
		// Not that client's history: none of it is counted as its own.
		events = nil
	}
	o.Events, o.OpenAtEnd = len(events), len(events) > 0
	for _, e := range events {
		if e.Event == workload.Acknowledged {
			o.Acknowledged++
		}
		if o.EndedAt == nil && e.T.After(faultAt) && (e.Event == workload.Failed || e.Event == workload.Unknown) {
			t := e.T.UTC()
			o.EndedAt, o.EndedBy, o.OpenAtEnd = &t, e.Event+" "+e.OpID+": "+e.Error, false
		}
	}
	if diagnostics, err := h.clientRun(ctx, "cat /tmp/"+s15OpenClient+".diag.jsonl"); err == nil {
		file := s15File(rec.Variant, "open-connection.jsonl")
		if h.write(file, []byte(diagnostics)) == nil {
			o.Diagnostics = file
		}
	}
	return events
}

// endS15Clients stops the clients that S15 started when it did not, and
// keeps their histories when it did not read them, before the namespace
// goes. Once the member's eviction was sent it stops them as finishS15 does
// (stopS15Clients), recording the write quarantine and the endpoints until
// every client stopped, so that the histories it then judges are judged
// against what the quarantine did while they still wrote. A failure to stop
// them fails a passing S15.
func (h *haRun) endS15Clients(ctx context.Context, rec *s15Record, result *evidence.Scenario) {
	ids := append(slices.Clone(s15Clients), s15OpenClient)
	if !rec.ClientsStopped {
		var err error
		if rec.firstTargetEviction() != nil {
			err = h.stopS15Clients(ctx, rec)
		} else {
			err = h.stopBackgroundClients(ctx, ids)
		}
		rec.ClientsStopped = err == nil
		if err != nil && result.Result == evidence.Pass {
			result.Result, result.Reason = evidence.Fail, "stop the clients: "+err.Error()
		}
	}
	if !rec.ClientsRead {
		rec.ClientHistories = h.keepClientHistories(ctx, ids, s15File(rec.Variant, "clients/"))
		h.judgeKeptHistories(rec)
	}
}

// judgeKeptHistories judges the histories S15 kept without reading them, as
// finishS15 judges those it read, so that a run that ended early does not
// leave an acknowledgement while the read-write path was closed out of its
// record; s15KeepNeverEvents then fails the result on it, whatever else it
// came to. A history that could not be kept or read, and one of
// s15OpenClient that is not its own consistent history, judges nothing.
func (h *haRun) judgeKeptHistories(rec *s15Record) {
	if rec.ReadWriteClosedAt == nil || h.rec.Client == nil {
		return
	}
	events := map[string][]workload.Event{}
	for _, k := range rec.ClientHistories {
		if k.File == "" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(h.cfg.EvidenceDir, k.File))
		if err != nil {
			continue
		}
		text := string(raw[:bytes.LastIndexByte(raw, '\n')+1])
		read, err := workload.ReadEvents(strings.NewReader(text))
		if err != nil || k.Client == s15OpenClient && checkS07SessionEvents(text, s15OpenClient, read) != "" {
			continue
		}
		events[k.Client] = read
	}
	rec.judgeClientHistories(events, time.Duration(rec.ClockOffsets[h.rec.Client.Node]*float64(time.Second)))
}

// s15KeepNeverEvents puts every never-event the record shows into the
// result and fails it, however the run ended: a reopening of the
// read-write path seen while the member rejoined, for example, stays in the
// result when the run then ends during the stable period. A result without
// a never-event is left as it is.
func s15KeepNeverEvents(rec *s15Record, result *evidence.Scenario) {
	never := s15NeverEvents(rec)
	if len(never) == 0 {
		return
	}
	result.NeverEvents = never
	if result.Result != evidence.Fail {
		result.Result = evidence.Fail
		result.Reason = strings.Join(never, "; ") + "; " + result.Reason
	}
}

// endDrainCordon makes the node the run cordoned schedulable again when the
// drain's own cleanup did not, whatever S15 came to and also when the run's
// context has ended. A failure to do so fails a passing S15 and is added to
// any other reason.
func (h *haRun) endDrainCordon(ctx context.Context, rec *s15Record, result *evidence.Scenario) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s15CleanupBound)
	defer cancel()
	err := h.uncordonNode(ctx, rec, "the scenario's end")
	if err == nil {
		return
	}
	if result.Result == evidence.Pass {
		result.Result, result.Reason = evidence.Fail, err.Error()
	} else {
		result.Reason += "; " + err.Error()
	}
}

var _ faults.Fault = nodeDrain{}

// drainOwnerAnnotation marks a node S15 cordoned with the run namespace.
const drainOwnerAnnotation = "cubrid-lab.io/cordoned-by"
