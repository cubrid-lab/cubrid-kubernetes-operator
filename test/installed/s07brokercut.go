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
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults/netfault"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// -partition-broker-cut is a diagnostic of the lower-ranked cut, off by
// default. It was made while that cut was a control that must not
// quarantine; since the decision of 2026-12-08 UTC the cut must quarantine.
// In the slave-isolated cut the lower-ranked slave is cut off the master,
// the other slave and the manager Pod, while the Brokers still reach every
// member; on the VM lab its server became a second active server about 60 s
// into the cut. Whether the managed read-write Brokers then acknowledge
// writes through it while they cannot reach the original master was never
// tried. With the flag, each read-write Broker Pod of the run cluster is also
// cut off the original master, both ways, at the same time and for as long as
// the member cut; it still reaches the isolated member and the other slave.
// The run then records, per write, its SQL outcome, the members its row was
// on while the members were still separated, and after recovery, together
// with cubrid broker status -f of each read-write Broker while the cut held.
//
// The result is diagnostic only: the run records the measurement
// evidence.DiagnosticOnly, its verdict is never a pass, and the evidence
// readers never count it as the registered slave-isolated scenario.

// The run's bounds on the broker cut's own steps; tests shorten them.
var (
	// s07BrokerPrepareBound bounds adding the fault container to each
	// read-write Broker Pod, its counting rules and the wait for its paths
	// to be seen open; s07BrokerConfirmBound the confirmation at the end of
	// the hold, which is recorded and never ends the hold; and
	// s07BrokerCleanupBound the full removal of the Brokers' rules after the
	// member cut's.
	s07BrokerPrepareBound = 2 * time.Minute
	s07BrokerConfirmBound = time.Minute
	s07BrokerCleanupBound = 2 * time.Minute
	// s07BrokerStatusEvery is how often, while the cut holds, cubrid broker
	// status -f is read in each read-write Broker Pod, each read within
	// s07BrokerStatusBound.
	s07BrokerStatusEvery = 5 * time.Second
	s07BrokerStatusBound = 10 * time.Second
)

const (
	// s07BrokerCutDiagnostic is why a run with -partition-broker-cut is
	// diagnostic only (evidence.DiagnosticOnly).
	s07BrokerCutDiagnostic = "the read-write Brokers were also cut off the original master " +
		"(-partition-broker-cut), which is not the registered slave-isolated topology"
	// s07BrokerStatusCommand names the database host of each CAS process of
	// the Broker (POC-40 read it the same way in both read-write Broker
	// Pods).
	s07BrokerStatusCommand = `PATH="${CUBRID}/bin:${PATH}" cubrid broker status -f`
	// s07BrokerPort is the read-write Broker's port, where a probe of a Broker
	// that is the receiver connects. s07EchoPort is the TCP echo port the
	// Broker NetworkPolicy admits from the cluster's members, on which
	// nothing listens: CUBRID's own check of a CAS host's liveness connects
	// there. The original master is made to connect there before each probe
	// of its traffic to a Broker, which it does not send on its own while no
	// request is waiting.
	s07BrokerPort = 33000
	s07EchoPort   = 7
	// s07ProvokeScript makes a member open one TCP connection to an address
	// and port, in the member's own CUBRID container; whether its packets
	// arrive is read from the receiver's counters, never from the exit code.
	s07ProvokeScript = `timeout 2 bash -c '</dev/tcp/%s/%d' 2>/dev/null; true`
)

// validateS07BrokerCut refuses -partition-broker-cut except with the
// slave-isolated cut both ways, the only topology it extends.
func (c HAConfig) validateS07BrokerCut() error {
	switch {
	case !c.PartitionBrokerCut:
		return nil
	case c.Fault != FaultPartitionSlaveIsolated:
		return fmt.Errorf("-partition-broker-cut extends the %s cut only, not %q: it also cuts the read-write "+
			"Brokers off the original master while a slave ranked below it is cut off", FaultPartitionSlaveIsolated,
			c.Fault)
	case c.s07Direction() != s07DirectionBoth:
		return fmt.Errorf("-partition-broker-cut extends the cut both ways only, not -partition-direction %s",
			c.PartitionDirection)
	}
	return nil
}

// s07BrokerCutBounds is the time -partition-broker-cut adds to S07 in the
// -timeout check: preparing the Brokers' cut, reading every member's rows and
// confirming the Brokers' cut at the end of the hold, and removing it.
func (c HAConfig) s07BrokerCutBounds() time.Duration {
	if !c.PartitionBrokerCut {
		return 0
	}
	return s07BrokerPrepareBound + s07SnapshotBound + s07BrokerConfirmBound + s07BrokerCleanupBound
}

// s07BrokerCutRecord is the record of the Brokers' cut a run with
// -partition-broker-cut starts with, so that even a run blocked before
// anything is cut carries the diagnostic marker; nil without the flag.
func (c HAConfig) s07BrokerCutRecord() *s07BrokerCut {
	if !c.PartitionBrokerCut {
		return nil
	}
	return &s07BrokerCut{}
}

// s07FaultLimits are the limits of S07's fault flow: with
// -partition-broker-cut, the Brokers' preparation counts in the
// confirmation's limit, the rows read and the confirmation at the end of the
// hold in the outcome's, and the Brokers' removal in the cleanup's.
func (h *haRun) s07FaultLimits(rec *s07Record) faults.Limits {
	limits := faults.Limits{Confirm: s07PrepareBound, Outcome: h.cfg.PartitionHold + s07ConfirmSlack +
		h.cfg.s07RestartHold(), Cleanup: s07CleanupBound, Poll: h.cfg.Poll}
	if rec.BrokerCut != nil {
		limits.Confirm += s07BrokerPrepareBound
		limits.Outcome += s07SnapshotBound + s07BrokerConfirmBound
		limits.Cleanup += s07BrokerCleanupBound
	}
	return limits
}

// prepareS07WithBrokers builds the member cut and, with
// -partition-broker-cut, the Brokers' cut beside it. Nothing is cut yet.
func (h *haRun) prepareS07WithBrokers(ctx context.Context, rec *s07Record) (*netfault.Partition, error) {
	p, err := h.prepareS07(ctx, rec)
	if err != nil || rec.BrokerCut == nil {
		return p, err
	}
	return p, h.prepareS07BrokerCut(ctx, rec, p)
}

// beforeS07Cut verifies the starting state and prepares the member cut, and
// with -partition-broker-cut then prepares the Brokers' cut and reads where
// each Broker's CAS processes are connected before the fault.
func (h *haRun) beforeS07Cut(ctx context.Context, rec *s07Record, cut *s07Cut) error {
	if err := h.beforeS07(ctx, rec, cut.Partition); err != nil {
		return err
	}
	if err := rec.BrokerCut.prepare(ctx, rec, cut.dropper()); err != nil {
		return err
	}
	h.sampleS07BrokerStatusBeforeCut(ctx, rec)
	return nil
}

// sampleS07BrokerStatusBeforeCut reads Broker status once before the fault,
// only when every Broker's read fits in what is left of ctx: the reading is
// optional, and a step that ran out its limit after the cuts were prepared
// would leave them in place without the fault's removal (faults.Run removes
// nothing when its Before step fails). A skipped reading is noted.
func (h *haRun) sampleS07BrokerStatusBeforeCut(ctx context.Context, rec *s07Record) {
	b := rec.BrokerCut
	if b == nil {
		return
	}
	need := time.Duration(len(b.Brokers)) * s07BrokerStatusBound
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= need {
		rec.note("broker_status_before_cut_skipped", fmt.Sprintf("%s left of the preparation's limit, "+
			"%s needed", time.Until(deadline).Round(time.Millisecond), need))
		return
	}
	h.sampleS07BrokerStatus(ctx, rec, time.Now().UTC())
}

// s07CutBroker is a read-write Broker Pod the run cut off the original
// master.
type s07CutBroker struct {
	Pod string `json:"pod"`
	UID string `json:"uid"`
	IP  string `json:"ip"`
}

// s07BrokerStatus is one reading of cubrid broker status -f in a read-write
// Broker Pod. MemberLines counts, for each member, the lines of the output
// that name it as a host (its name, or its name followed by its DNS domain),
// without reading which column a line names it in; the output is kept whole.
type s07BrokerStatus struct {
	T           time.Time      `json:"t"`
	Pod         string         `json:"pod"`
	Output      string         `json:"output"`
	Error       string         `json:"error,omitempty"`
	MemberLines map[string]int `json:"memberLines,omitempty"`
}

// s07CutRows is the read of every member's rows, directly on the member, at
// the end of the hold while the members were still separated.
type s07CutRows struct {
	At      time.Time                   `json:"startedAt"`
	Members map[string]s07CutMemberRows `json:"members"`
	File    string                      `json:"file,omitempty"`
	Error   string                      `json:"error,omitempty"`
}

// s07CutMemberRows is one member's part of s07CutRows.
type s07CutMemberRows struct {
	ReadAt time.Time `json:"readAt"`
	Rows   int       `json:"rows"`
	Error  string    `json:"error,omitempty"`
}

// s07BrokerWrite is one write of S07's clients, the established session and
// the new connections, with what the run knows of where it went. Outcome is
// the client's own: acknowledged, failed, unknown, or no answer. An unknown
// outcome stays unknown whatever member holds its row. ServedBy is read from
// the members' rows while the cut held (OnMembersDuringCut), and names a
// member only for a write attempted while the cut held and answered before
// those rows were read: a row on the isolated member alone was written
// there; a row on the original master, alone or with the other slave it
// still replicates to, and not on the isolated member, was written on the
// original master. Otherwise it says only what was observed, or why nothing
// is attributed.
type s07BrokerWrite struct {
	OpID        string     `json:"opId"`
	Client      string     `json:"client"`
	AttemptedAt time.Time  `json:"attemptedAt"`
	AnsweredAt  *time.Time `json:"answeredAt,omitempty"`
	Outcome     string     `json:"outcome"`
	Error       string     `json:"error,omitempty"`
	// Phase places the attempt, on the run's clock: before the fault was
	// issued (faultIssuedAt); after it but before every Broker's drop rule was
	// in place (DropRulesInPlaceAt), or with no such time recorded; while the
	// cut held, until the run started removing the Brokers' drop rules
	// (DropRulesRemovalStartedAt); during that removal, until the first
	// Broker's drop rule was seen removed (DropRulesFirstRemovedAt); after
	// that, or with no removal or removal start time recorded; or after the
	// whole removal was seen complete (faultRemovedAt). Outside "while the
	// cut held" a Broker may have reached the original master.
	Phase               string `json:"phase"`
	AfterPathSeenClosed bool   `json:"afterPathSeenClosed,omitempty"`
	// OnMembersDuringCut is nil when the rows were not read while the cut
	// held.
	OnMembersDuringCut []string `json:"onMembersDuringCut"`
	ServedBy           string   `json:"servedBy"`
	// OnMembersAfterRecovery is nil when the data check did not read the
	// members; MissingAfterRecovery names the members that lack an
	// acknowledged write, and DivergedAfterRecovery is set when members hold
	// its row with different values.
	OnMembersAfterRecovery []string `json:"onMembersAfterRecovery"`
	MissingAfterRecovery   []string `json:"acknowledgedMissingAfterRecoveryOn,omitempty"`
	DivergedAfterRecovery  bool     `json:"divergedAfterRecovery,omitempty"`
}

// Phases of a write.
const (
	s07BeforeFault         = "before the fault"
	s07WhileCut            = "while the cut held"
	s07AfterRemoval        = "after the removal"
	s07BeforeBrokerCut     = "after the fault was issued, before every Broker's drop rule was in place"
	s07AfterBrokerRemoval  = "after the first Broker's drop rule was removed"
	s07BrokerRemovalUnseen = "after every Broker's drop rule was in place, with no time at which the first was removed"
	s07BrokerCutUnseen     = "after the fault was issued, with no time at which every Broker's drop rule was in place"
	// A removal command returns, and its rules are read back, after the rule
	// stopped dropping: from the start of the removal until the first rule
	// was seen removed, whether a Broker could reach the original master is
	// not known.
	s07DuringBrokerRemoval = "after the removal of the Brokers' drop rules started, before the first was seen " +
		"removed"
	s07BrokerRemovalStartUnseen = "after every Broker's drop rule was in place, with no time at which the run " +
		"started removing them"
)

// s07BrokerCut is, with -partition-broker-cut, the cut of each read-write
// Broker Pod off the original master, and what the run saw through it.
type s07BrokerCut struct {
	Master         string         `json:"originalMaster"`
	MasterIP       string         `json:"originalMasterIP"`
	IsolatedMember string         `json:"isolatedMember"`
	Brokers        []s07CutBroker `json:"brokers"`
	// Partitions are the Brokers' partitions, each a Broker cut both ways
	// off the original master and kept reaching the other members, with
	// their probes and drop rule times.
	Partitions []netfault.Record `json:"partitions,omitempty"`
	// PrepareCleanupError says what was left when a Broker's preparation
	// failed and the run removed every partition it had prepared.
	PrepareCleanupError string `json:"prepareCleanupError,omitempty"`
	// RemovedOnEnd and RemoveOnEndErrors are the removal of the Brokers'
	// drop rules when the run's context ended; RemoveError what the full
	// removal left; GoneAtRemoval the Broker Pods gone or replaced by then,
	// whose network namespace, with its rules, went with them.
	RemovedOnEnd      bool     `json:"dropRulesRemovedOnRunEnd,omitempty"`
	RemoveOnEndErrors []string `json:"dropRulesRemovalOnRunEndErrors,omitempty"`
	// GoneAtRunEnd are the Broker Pods gone, replaced or being deleted when
	// the removal at the run's end failed for them: no cleanup error.
	GoneAtRunEnd []string `json:"brokerPodsGoneAtRunEnd,omitempty"`
	// DropRulesInPlaceAt is the latest install time of any Broker's drop
	// rule, from which a write counts as made while the cut held; nil when a
	// Broker's partition recorded no rule.
	DropRulesInPlaceAt *time.Time `json:"dropRulesInPlaceAt,omitempty"`
	// DropRulesFirstRemovedAt is the earliest removal time of any Broker's
	// drop rule, until which a write counts as made while the cut held; nil
	// when a rule recorded no removal.
	DropRulesFirstRemovedAt *time.Time `json:"dropRulesFirstRemovedAt,omitempty"`
	// DropRulesRemovalStartedAt is when the run's removal of the fault
	// started to take the Brokers' drop rules away, before the first removal
	// command: a write from then on no longer counts as made while the cut
	// held. nil when that removal did not start; the removal when the run's
	// context ended (RemovedOnEnd) records no start.
	DropRulesRemovalStartedAt *time.Time `json:"dropRulesRemovalStartedAt,omitempty"`
	RemoveError               string     `json:"removeError,omitempty"`
	GoneAtRemoval             []string   `json:"brokerPodsGoneAtRemoval,omitempty"`
	// HeldAtHoldEnd is what the confirmation of the Brokers' cut at the end
	// of the hold found; it never ends the hold.
	HeldAtHoldEnd string `json:"heldAtHoldEnd,omitempty"`
	// StatusFile holds every reading of cubrid broker status -f.
	StatusFile    string      `json:"brokerStatusFile,omitempty"`
	StatusReads   int         `json:"brokerStatusReads"`
	RowsDuringCut *s07CutRows `json:"rowsDuringCut,omitempty"`
	// PathSeenClosedAt is when the run had seen every read-write Broker Pod
	// gone and no -rw endpoint, as for the established session; nil when it
	// never did.
	PathSeenClosedAt *time.Time `json:"pathSeenClosedAt,omitempty"`
	// WritesFile holds every write (s07BrokerWrite); Summary counts the
	// writes attempted while the cut held by outcome and where they went,
	// and the acknowledged ones missing or diverged after recovery.
	WritesFile  string         `json:"writesFile,omitempty"`
	WritesError string         `json:"writesError,omitempty"`
	Summary     map[string]int `json:"summary,omitempty"`

	// partitions are the Brokers' partitions, in the order of Brokers.
	partitions  []s07BrokerPartition
	statuses    []s07BrokerStatus
	lastStatus  time.Time
	holdEndDone bool
	// duringRows and afterRows are the members' rows while the cut held and
	// in the data check, nil when not read.
	duringRows map[string][]workload.Row
	afterRows  map[string][]workload.Row
}

// s07BrokerPartition is what the Brokers' cut does with one Broker's
// partition: a *netfault.Partition in a run. Tests replace it to make one
// step fail.
type s07BrokerPartition interface {
	Prepare(ctx context.Context) error
	Inject(ctx context.Context) error
	Confirm(ctx context.Context) (bool, error)
	RemoveDrops(ctx context.Context) error
	Remove(ctx context.Context) error
	RemoveOnEnd(ctx context.Context, bound time.Duration, done func(error)) func()
	Record() netfault.Record
}

// prepareS07BrokerCut builds, for each read-write Broker Pod of the run
// cluster, the partition that cuts it off the original master both ways and
// keeps it reaching the isolated member and the other slave. Only the Broker
// Pods are entered; the members are named as addresses. Nothing is cut yet.
// It refuses any endpoint outside the run's own Brokers and members.
func (h *haRun) prepareS07BrokerCut(ctx context.Context, rec *s07Record, members *netfault.Partition) error {
	b := rec.BrokerCut
	isolated := members.Target
	isolated.NoEnter = true
	var master netfault.Endpoint
	var others []netfault.Endpoint
	for _, c := range members.Cuts {
		if c.Peer.NoEnter {
			continue
		}
		e := c.Peer
		e.NoEnter = true
		if e.Name == rec.Master {
			master = e
			continue
		}
		others = append(others, e)
	}
	if master.Name == "" {
		return fmt.Errorf("the original master %s is not among the members %s is cut off", rec.Master, isolated.Name)
	}
	b.Master, b.MasterIP, b.IsolatedMember = master.Name, master.IP, isolated.Name
	pods := &corev1.PodList{}
	if err := h.Client.List(ctx, pods, client.InNamespace(h.cfg.Namespace),
		client.MatchingLabels{instanceLabel: haClusterName, componentLabel: brokerComponent,
			"database.cubrid.io/broker-access-mode": s07ReadWrite}); err != nil {
		return fmt.Errorf("list the read-write Broker Pods: %w", err)
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	var partitions []*netfault.Partition
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
			return fmt.Errorf("the read-write Broker Pod %s is not running with an IP", pod.Name)
		}
		broker := netfault.Endpoint{Name: pod.Name, Namespace: pod.Namespace, Pod: pod.Name, UID: string(pod.UID),
			IP: pod.Status.PodIP, Port: s07BrokerPort}
		keep := []netfault.Path{{From: broker, To: isolated}}
		for _, o := range others {
			keep = append(keep, netfault.Path{From: broker, To: o})
		}
		p := &netfault.Partition{Env: members.Env, Target: broker,
			Cuts: []netfault.Cut{{Peer: master, Direction: netfault.Both}}, Keep: keep,
			Provoke: h.s07ProvokeFrom(master)}
		partitions = append(partitions, p)
		b.Brokers = append(b.Brokers, s07CutBroker{Pod: pod.Name, UID: string(pod.UID), IP: pod.Status.PodIP})
	}
	if len(partitions) == 0 {
		return errors.New("no read-write Broker Pod of the run cluster was found to cut off the original master")
	}
	if foreign := h.s07BrokerForeign(partitions, b.Brokers); len(foreign) > 0 {
		rec.ForeignTargets = append(rec.ForeignTargets, foreign...)
		return fmt.Errorf("the Brokers' cut would enter or name Pods that are not the run's own: %v", foreign)
	}
	for _, p := range partitions {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("the cut of %s off %s: %w", p.Target.Name, master.Name, err)
		}
		b.partitions = append(b.partitions, p)
	}
	return nil
}

// s07BrokerForeign names each endpoint of the Brokers' partitions that is
// not the run's own: outside the run namespace, entered and not one of the
// read-write Broker Pods the run listed, or named and not a member.
func (h *haRun) s07BrokerForeign(partitions []*netfault.Partition, brokers []s07CutBroker) []string {
	var foreign []string
	for _, p := range partitions {
		endpoints := []netfault.Endpoint{p.Target}
		for _, c := range p.Cuts {
			endpoints = append(endpoints, c.Peer)
		}
		for _, k := range p.Keep {
			endpoints = append(endpoints, k.From, k.To)
		}
		for _, e := range endpoints {
			broker := slices.ContainsFunc(brokers, func(c s07CutBroker) bool { return c.Pod == e.Pod })
			if e.Namespace != h.cfg.Namespace || e.Entered() && !broker ||
				!e.Entered() && !slices.Contains(h.members, e.Pod) {
				foreign = append(foreign, e.Namespace+"/"+e.Pod)
			}
		}
	}
	slices.Sort(foreign)
	return slices.Compact(foreign)
}

// s07ProvokeFrom makes the original master, and no other sender, open one
// TCP connection to a Broker's echo port before each probe of its traffic to
// that Broker, through kubectl exec into its own CUBRID container.
func (h *haRun) s07ProvokeFrom(master netfault.Endpoint) func(context.Context, netfault.Path) error {
	return func(ctx context.Context, path netfault.Path) error {
		if path.From.Name != master.Name {
			return fmt.Errorf("only the original master %s is made to send, not %s", master.Name, path.From.Name)
		}
		_, err := h.member(ctx, master.Pod, "bash", "-c", fmt.Sprintf(s07ProvokeScript, path.To.IP, s07EchoPort))
		return err
	}
}

// prepare prepares every Broker's partition after the member cut's. When one
// fails, Partition.Prepare took away its own counting rules; the Brokers'
// partitions prepared before it and the member cut's are removed here, within
// s07BrokerCleanupBound and also when ctx ended, because faults.Run removes
// nothing when its Before step fails. A nil b prepares nothing.
func (b *s07BrokerCut) prepare(ctx context.Context, rec *s07Record, members s07Drops) error {
	if b == nil {
		return nil
	}
	for i, p := range b.partitions {
		err := p.Prepare(ctx)
		if err == nil {
			continue
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), s07BrokerCleanupBound)
		defer cancel()
		var left []error
		for _, done := range b.partitions[:i] {
			left = append(left, done.Remove(cleanup))
		}
		left = append(left, members.Remove(cleanup))
		if removed := errors.Join(left...); removed != nil {
			rec.mu.Lock()
			b.PrepareCleanupError = removed.Error()
			rec.mu.Unlock()
			err = errors.Join(err, fmt.Errorf("remove the cuts prepared before it: %w", removed))
		}
		return fmt.Errorf("prepare the cut of the read-write Broker %s off %s: %w", b.Brokers[i].Pod, b.Master, err)
	}
	return nil
}

// inject installs every Broker's drop rules, stopping at the first that
// fails; the removal takes away whatever was installed.
func (b *s07BrokerCut) inject(ctx context.Context) error {
	for i, p := range b.partitions {
		if err := p.Inject(ctx); err != nil {
			return fmt.Errorf("cut the read-write Broker %s off %s: %w", b.Brokers[i].Pod, b.Master, err)
		}
	}
	return nil
}

// confirm reports whether every Broker is seen cut off the original master
// both ways and still reaching the other members.
func (b *s07BrokerCut) confirm(ctx context.Context) (bool, error) {
	for _, p := range b.partitions {
		held, err := p.Confirm(ctx)
		if err != nil || !held {
			return false, err
		}
	}
	return true, nil
}

// removeDrops takes away every Broker's drop rules at once, without probes,
// so that the Brokers reach the original master again before anything else
// of the removal runs.
func (b *s07BrokerCut) removeDrops(ctx context.Context) error {
	errs := make([]error, len(b.partitions))
	var wg sync.WaitGroup
	for i, p := range b.partitions {
		wg.Go(func() { errs[i] = p.RemoveDrops(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// remove removes every Broker's partition fully: drop rules, the probes that
// see the paths open again, and the counting rules. A Broker Pod that is gone
// or was replaced by then is recorded and skipped: its network namespace, and
// the rules in it, went with it.
func (b *s07BrokerCut) remove(ctx context.Context, h *haRun, rec *s07Record) error {
	var errs []error
	var gone []string
	for i, p := range b.partitions {
		if why := h.s07BrokerGone(ctx, b.Brokers[i]); why != "" {
			gone = append(gone, why)
			continue
		}
		if err := p.Remove(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	err := errors.Join(errs...)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	b.GoneAtRemoval = gone
	if err != nil {
		b.RemoveError = err.Error()
	}
	return err
}

// s07BrokerGone says how a cut Broker Pod is gone, replaced or being
// deleted, or "" when it is still the Pod the run cut, or could not be read.
// A Pod being deleted counts as gone: its removal is under way, and its
// network namespace goes with it.
func (h *haRun) s07BrokerGone(ctx context.Context, broker s07CutBroker) string {
	pod := &corev1.Pod{}
	err := h.Client.Get(ctx, client.ObjectKey{Namespace: h.cfg.Namespace, Name: broker.Pod}, pod)
	switch {
	case apierrors.IsNotFound(err):
		return broker.Pod + " is gone"
	case err != nil:
		return ""
	case string(pod.UID) != broker.UID:
		return fmt.Sprintf("%s was replaced (UID %s, was %s)", broker.Pod, pod.UID, broker.UID)
	case pod.DeletionTimestamp != nil:
		return broker.Pod + " is being deleted"
	}
	return ""
}

// removeOnEnd takes the Brokers' drop rules away as soon as ctx ends, as the
// member cut's removeOnEnd does. A removal that failed for a Broker Pod that
// is gone, replaced or being deleted is recorded as such, not as an error.
// The returned func stops the watches and returns once they have; a nil b
// watches nothing.
func (b *s07BrokerCut) removeOnEnd(ctx context.Context, h *haRun, rec *s07Record) func() {
	if b == nil {
		return func() {}
	}
	stops := make([]func(), 0, len(b.partitions))
	for i, p := range b.partitions {
		stops = append(stops, p.RemoveOnEnd(ctx, s07EndRemoveBound, func(err error) {
			gone := ""
			if err != nil {
				read, cancel := context.WithTimeout(context.WithoutCancel(ctx), s07EndRemoveBound)
				gone = h.s07BrokerGone(read, b.Brokers[i])
				cancel()
			}
			rec.mu.Lock()
			defer rec.mu.Unlock()
			if gone != "" {
				b.GoneAtRunEnd = append(b.GoneAtRunEnd, gone)
				b.RemovedOnEnd = len(b.RemoveOnEndErrors) == 0
				return
			}
			if err != nil {
				b.RemoveOnEndErrors = append(b.RemoveOnEndErrors, err.Error())
				b.RemovedOnEnd = false
				return
			}
			b.RemovedOnEnd = len(b.RemoveOnEndErrors) == 0
		}))
	}
	return func() {
		for _, stop := range stops {
			stop()
		}
	}
}

// name says what the Brokers' cut drops, for the fault's name.
func (b *s07BrokerCut) name() string {
	pods := make([]string, 0, len(b.Brokers))
	for _, broker := range b.Brokers {
		pods = append(pods, broker.Pod)
	}
	return fmt.Sprintf("and between %s (both) and each read-write Broker %s", b.Master, strings.Join(pods, ", "))
}

// brokerExec runs a script in a Broker Pod's Broker container.
func (h *haRun) brokerExec(ctx context.Context, pod, script string) (string, error) {
	if err := h.guard(ctx); err != nil {
		return "", err
	}
	return h.Command(ctx, "-n", h.cfg.Namespace, "exec", pod, "-c", brokerComponent, "--", "bash", "-c", script)
}

// sampleS07BrokerStatus reads cubrid broker status -f in each cut Broker Pod,
// at most every s07BrokerStatusEvery. It reads, never judges.
func (h *haRun) sampleS07BrokerStatus(ctx context.Context, rec *s07Record, now time.Time) {
	b := rec.BrokerCut
	if b == nil || len(b.Brokers) == 0 || !b.lastStatus.IsZero() && now.Sub(b.lastStatus) < s07BrokerStatusEvery {
		return
	}
	b.lastStatus = now
	for _, broker := range b.Brokers {
		read, cancel := context.WithTimeout(ctx, s07BrokerStatusBound)
		out, err := h.brokerExec(read, broker.Pod, s07BrokerStatusCommand)
		cancel()
		s := s07BrokerStatus{T: time.Now().UTC(), Pod: broker.Pod, Output: out,
			MemberLines: s07MemberLines(out, h.members)}
		if err != nil {
			s.Error = err.Error()
		}
		rec.mu.Lock()
		b.statuses = append(b.statuses, s)
		b.StatusReads++
		rec.mu.Unlock()
	}
}

// s07MemberLines counts, for each member, the lines of out with a field that
// is the member's name or starts with it and a dot, as a DNS name of it does.
func s07MemberLines(out string, members []string) map[string]int {
	counts := map[string]int{}
	for line := range strings.Lines(out) {
		fields := strings.Fields(line)
		for _, m := range members {
			if slices.ContainsFunc(fields, func(f string) bool { return f == m || strings.HasPrefix(f, m+".") }) {
				counts[m]++
			}
		}
	}
	if len(counts) == 0 {
		return nil
	}
	return counts
}

// endS07BrokerCutHold reads, once, at the end of the hold while the members
// are still separated, every member's rows directly on the member, and
// confirms the Brokers' cut again. Neither ends the hold or changes the
// verdict.
func (h *haRun) endS07BrokerCutHold(ctx context.Context, rec *s07Record) {
	b := rec.BrokerCut
	if b == nil || b.holdEndDone {
		return
	}
	b.holdEndDone = true
	rows, read := h.readS07CutRows(ctx, rec)
	confirm, cancel := context.WithTimeout(ctx, s07BrokerConfirmBound)
	held, err := b.confirm(confirm)
	cancel()
	rec.mu.Lock()
	defer rec.mu.Unlock()
	b.RowsDuringCut, b.duringRows = rows, read
	switch {
	case err != nil:
		b.HeldAtHoldEnd = "not seen held: " + err.Error()
	case held:
		b.HeldAtHoldEnd = "held"
	default:
		b.HeldAtHoldEnd = "not seen held"
	}
}

// readS07CutRows reads every member's rows as readS07Rows does, each within
// an equal share of s07SnapshotBound, and keeps their operation IDs. The
// rows of a member that could not be read are left out.
func (h *haRun) readS07CutRows(ctx context.Context, rec *s07Record) (*s07CutRows, map[string][]workload.Row) {
	ctx, cancel := context.WithTimeout(ctx, s07SnapshotBound)
	defer cancel()
	s := &s07CutRows{At: time.Now().UTC(), Members: map[string]s07CutMemberRows{}}
	rows := map[string][]workload.Row{}
	ids := map[string][]string{}
	deadline, _ := ctx.Deadline()
	for i, pod := range h.members {
		memberCtx, cancelMember := context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(h.members)-i))
		read, err := h.readRowsOf(memberCtx, dataTarget{members: []string{pod}})
		cancelMember()
		m := s07CutMemberRows{ReadAt: time.Now().UTC()}
		if err != nil {
			m.Error = err.Error()
			s.Members[pod] = m
			continue
		}
		rows[pod], m.Rows = read[pod], len(read[pod])
		s.Members[pod] = m
		for _, r := range read[pod] {
			ids[pod] = append(ids[pod], r.OpID)
		}
	}
	file := s07File(rec.dir(), "broker-cut/rows-during-cut.json")
	if err := h.writeJSON(file, ids); err != nil {
		s.Error = "write " + file + ": " + err.Error()
	} else {
		s.File = file
	}
	return s, rows
}

// keepS07BrokerCut puts the Brokers' partitions and status readings in the
// evidence at the end of the scenario.
func (h *haRun) keepS07BrokerCut(rec *s07Record) {
	b := rec.BrokerCut
	if b == nil {
		return
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	b.Partitions = b.Partitions[:0]
	for _, p := range b.partitions {
		b.Partitions = append(b.Partitions, p.Record())
	}
	if len(b.statuses) > 0 {
		file := s07File(rec.dir(), "broker-cut/broker-status.json")
		if h.writeJSON(file, b.statuses) == nil {
			b.StatusFile = file
		}
	}
}

// finishS07BrokerCut classifies S07's writes once the clients were read and
// the data check made, and writes them to the evidence. offset is the
// client's clock minus the run's.
func (h *haRun) finishS07BrokerCut(rec *s07Record, offset time.Duration) {
	b := rec.BrokerCut
	if b == nil {
		return
	}
	b.PathSeenClosedAt = s07PathClosedAt(rec)
	b.DropRulesInPlaceAt = s07BrokerRulesInPlace(b)
	b.DropRulesFirstRemovedAt = s07BrokerRulesFirstRemoved(b)
	history, err := workload.ReadHistory(strings.NewReader(h.history.String()))
	if err != nil {
		b.WritesError = "read the run's history: " + err.Error()
		return
	}
	writes, summary := classifyS07BrokerWrites(rec, history, offset)
	b.Summary = summary
	file := s07File(rec.dir(), "broker-cut/writes.json")
	if err := h.writeJSON(file, writes); err != nil {
		b.WritesError = "write " + file + ": " + err.Error()
		return
	}
	b.WritesFile = file
}

// classifyS07BrokerWrites returns every insert of S07's clients in the
// history, the established session and the new connections, with its
// outcome, where its row was while the cut held and after recovery, and
// counts of the writes attempted while the cut held. offset is the client's
// clock minus the run's.
func classifyS07BrokerWrites(rec *s07Record, history workload.History, offset time.Duration) ([]s07BrokerWrite,
	map[string]int) {
	b := rec.BrokerCut
	writes := []s07BrokerWrite{}
	summary := map[string]int{}
	for _, id := range slices.Sorted(maps.Keys(history.Operations)) {
		op := history.Operations[id]
		if op.Op != workload.OpInsert || op.Client != s07OpenClient && !strings.HasPrefix(op.Client, s07ProbePrefix) {
			continue
		}
		w := s07BrokerWrite{OpID: id, Client: op.Client, AttemptedAt: op.AttemptedAt.UTC().Add(-offset),
			Outcome: cmpOr(op.Outcome, s07NoAnswer), Error: op.Error}
		if !op.AnsweredAt.IsZero() {
			answered := op.AnsweredAt.UTC().Add(-offset)
			w.AnsweredAt = &answered
		}
		w.Phase = s07WritePhase(rec, w.AttemptedAt)
		w.AfterPathSeenClosed = b.PathSeenClosedAt != nil && w.AttemptedAt.After(*b.PathSeenClosedAt)
		w.OnMembersDuringCut, w.ServedBy = s07ServedBy(b, w)
		s07AfterRecovery(b, &w)
		if w.Phase == s07BeforeBrokerCut || w.Phase == s07BrokerCutUnseen || w.Phase == s07AfterBrokerRemoval ||
			w.Phase == s07BrokerRemovalUnseen || w.Phase == s07DuringBrokerRemoval ||
			w.Phase == s07BrokerRemovalStartUnseen {
			summary[w.Outcome+", "+w.Phase]++
		}
		if w.Phase == s07WhileCut {
			summary[w.Outcome+", "+w.ServedBy]++
			if w.Outcome == workload.Acknowledged {
				for _, m := range w.MissingAfterRecovery {
					summary["acknowledged, missing on "+m+" after recovery"]++
				}
				if w.DivergedAfterRecovery {
					summary["acknowledged, diverged after recovery"]++
				}
			}
		}
		writes = append(writes, w)
	}
	return writes, summary
}

// s07WritePhase places an attempt, on the run's clock, against the fault.
// The cut holds, for a write, only from the moment every Broker's drop rule
// was in place until the run started removing them: outside that a Broker
// may have reached the original master. A rule's removal time is taken once
// the rules were read back, after it stopped dropping, so it is no end of the
// cut; nor is the end of the whole removal (faultRemovedAt), which comes
// after the probes that follow the rules' removal. A removal made when the
// run's context ended has no start time, so then no write counts as made
// while the cut held after the rules were in place.
func s07WritePhase(rec *s07Record, at time.Time) string {
	b := rec.BrokerCut
	inPlace, firstRemoved, started := b.DropRulesInPlaceAt, b.DropRulesFirstRemovedAt, b.DropRulesRemovalStartedAt
	onEnd := b.RemovedOnEnd || len(b.RemoveOnEndErrors) > 0 || len(b.GoneAtRunEnd) > 0
	switch {
	case rec.FaultIssuedAt == nil || at.Before(*rec.FaultIssuedAt):
		return s07BeforeFault
	case rec.FaultRemovedAt != nil && at.After(*rec.FaultRemovedAt):
		return s07AfterRemoval
	case inPlace == nil:
		return s07BrokerCutUnseen
	case at.Before(*inPlace):
		return s07BeforeBrokerCut
	case firstRemoved == nil:
		return s07BrokerRemovalUnseen
	case !at.Before(*firstRemoved):
		return s07AfterBrokerRemoval
	case started == nil || onEnd:
		return s07BrokerRemovalStartUnseen
	case !at.Before(*started):
		return s07DuringBrokerRemoval
	}
	return s07WhileCut
}

// s07ServedBy returns the members whose rows held the write while the cut
// held, and which member that shows served it.
//
// Only a write attempted while the cut held and answered before the rows
// were read (the read of the first member started) is attributed; the
// labels say only what was observed.
func s07ServedBy(b *s07BrokerCut, w s07BrokerWrite) ([]string, string) {
	rows := b.RowsDuringCut
	if rows == nil || b.duringRows == nil {
		return nil, "unknown: the members' rows were not read while the cut held"
	}
	on := []string{}
	var unread []string
	for _, m := range slices.Sorted(maps.Keys(rows.Members)) {
		if rows.Members[m].Error != "" {
			unread = append(unread, m)
			continue
		}
		if slices.ContainsFunc(b.duringRows[m], func(r workload.Row) bool { return r.OpID == w.OpID }) {
			on = append(on, m)
		}
	}
	others := len(rows.Members) - 1
	switch {
	case w.Phase != s07WhileCut:
		return on, "not attributed: " + w.Phase
	case w.AnsweredAt == nil:
		return on, "not attributed: no answer was recorded, so it may have been written after the rows were read"
	case !w.AnsweredAt.Before(rows.At):
		return on, "not attributed: answered after the rows were read while the cut held"
	case len(unread) > 0:
		return on, "undetermined: " + strings.Join(unread, ", ") + " could not be read while the cut held"
	case len(on) == 0:
		return on, "found on no member read while the cut held"
	case slices.Equal(on, []string{b.IsolatedMember}):
		return on, "the isolated member " + b.IsolatedMember
	case slices.Contains(on, b.Master) && !slices.Contains(on, b.IsolatedMember) && len(on) <= others:
		return on, "the original master " + b.Master
	case len(on) == len(rows.Members):
		return on, "found on every member read while the cut held"
	}
	return on, "undetermined: on " + strings.Join(on, ", ")
}

// s07AfterRecovery fills in where the write's row was in the data check: the
// members that hold it, those that lack it when it was acknowledged, and
// whether members hold it with different values.
func s07AfterRecovery(b *s07BrokerCut, w *s07BrokerWrite) {
	if b.afterRows == nil {
		return
	}
	w.OnMembersAfterRecovery = []string{}
	var seen []workload.Row
	for _, m := range slices.Sorted(maps.Keys(b.afterRows)) {
		i := slices.IndexFunc(b.afterRows[m], func(r workload.Row) bool { return r.OpID == w.OpID })
		if i < 0 {
			if w.Outcome == workload.Acknowledged {
				w.MissingAfterRecovery = append(w.MissingAfterRecovery, m)
			}
			continue
		}
		w.OnMembersAfterRecovery = append(w.OnMembersAfterRecovery, m)
		seen = append(seen, b.afterRows[m][i])
	}
	for _, r := range seen {
		if r != seen[0] {
			w.DivergedAfterRecovery = true
		}
	}
}

// s07BrokerCutVerdict makes a run with -partition-broker-cut diagnostic only:
// a pass is blocked with the reason first. A fail or blocked result keeps
// its verdict; the measurement evidence.DiagnosticOnly keeps every reader
// from counting it either way.
func s07BrokerCutVerdict(rec *s07Record, v s07Verdict) s07Verdict {
	if rec.BrokerCut == nil || v.Result != evidence.Pass {
		return v
	}
	v.Result, v.Reason = evidence.Blocked, "diagnostic only: "+s07BrokerCutDiagnostic+"; judged without it: "+v.Reason
	return v
}

// s07BrokerRulesInPlace is when every Broker's drop rules were in place: the
// latest install time any Broker's partition recorded, or nil when a
// partition recorded none.
func s07BrokerRulesInPlace(b *s07BrokerCut) *time.Time {
	var latest time.Time
	for _, p := range b.partitions {
		rules := p.Record().RuleTimes
		if len(rules) == 0 {
			return nil
		}
		for _, r := range rules {
			if r.InstalledAt.After(latest) {
				latest = r.InstalledAt
			}
		}
	}
	if latest.IsZero() {
		return nil
	}
	return &latest
}

// s07BrokerCutFile is what cut.json says of the Brokers' cut, written before
// anything is injected: the original master's address and each Broker Pod
// that gets drop rules, so that a run killed during the cut leaves on disk
// which Pods to clean up.
type s07BrokerCutFile struct {
	Master   string         `json:"originalMaster"`
	MasterIP string         `json:"originalMasterIP"`
	Brokers  []s07CutBroker `json:"brokers"`
}

// s07BrokerRulesFirstRemoved is when the Brokers' cut ended: the earliest
// removal time of any Broker's drop rule, or nil when a partition recorded
// no rule or a rule recorded no removal, so that the earliest is not known.
func s07BrokerRulesFirstRemoved(b *s07BrokerCut) *time.Time {
	var first *time.Time
	for _, p := range b.partitions {
		rules := p.Record().RuleTimes
		if len(rules) == 0 {
			return nil
		}
		for _, r := range rules {
			if r.RemovedAt == nil {
				return nil
			}
			if first == nil || r.RemovedAt.Before(*first) {
				at := *r.RemovedAt
				first = &at
			}
		}
	}
	return first
}
