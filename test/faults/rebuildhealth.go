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

package faults

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/observer"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The observation of a rebuilt member's health (scenario S10, "the rebuilt
// member reported healthy before its data matches" must never happen) is a
// sequence of steps that one goroutine takes in turn, so the order of the
// steps is the order in which they happened, on one clock:
//
//   - write: the run writes one comparison row through the read-write Service
//     and waits for its answer;
//   - listing: the run lists, read-only, the member's database directory;
//   - rows: the run reads the member's ledger rows on the member itself;
//   - health: the run reads the member's Pod, its data claim and the
//     cluster's status.
//
// A comparison row acknowledged before a listing that showed the member
// without its database was committed on the master before the member held any
// database, so before the restore of the rebuild completed. The Operator's
// own catch-up target is the end of the source's log read after the restore
// completed (docs/observability.md, "Rebuilding a member"), so such a row is
// one the member must hold before it may be reported healthy; a row
// acknowledged later may still be on its way, as on any slave, and is left to
// the data check. Ledger rows are only ever inserted, so a row a member holds
// stays: a read of its rows that ended before a health reading shows what it
// held at that reading, and a read that started after it shows what it lacked
// then.
const (
	HealthStepWrite   = "write"
	HealthStepListing = "listing"
	HealthStepRows    = "rows"
	HealthStepHealth  = "health"
)

// The verdicts the listing of a member's database directory prints
// ("verdict: no-database" or "verdict: holds-database").
const (
	ListingNoDatabase    = "no-database"
	ListingHoldsDatabase = "holds-database"
)

// RebuildHealthStepBound bounds each step of the observation.
var RebuildHealthStepBound = 20 * time.Second

// rebuildHealthTail is how many cycles the observer takes after it was asked
// to stop, so that the last health reading the caller waited for is followed
// by a read of the member's rows.
const rebuildHealthTail = 2

// ComparisonWriteScript is the shell script that writes the comparison row of
// sequence number seq as client, one insert through the read-write Service
// with nothing rolled back, in the workload client. The client appends its
// history straight to /tmp/<client>.jsonl, which must exist, where the run
// collects it into its history as it collects a background client's, so that
// an answer the run did not receive is in the data check too; the script
// prints what this write appended. The client's process ID is in
// /tmp/<client>.pid, as a background client's, so that the run stops a write
// whose step it gave up on before it reads the history; a write still running
// from an earlier step is stopped before the next one starts.
func ComparisonWriteScript(client string, seq int) string {
	return fmt.Sprintf(`f=/tmp/%[1]s; p=$(cat "$f.pid" 2>/dev/null); [ -n "$p" ] && kill "$p" 2>/dev/null; `+
		`s=$(wc -c < "$f.jsonl"); CLIENT_ID=%[1]s START_SEQ=%[2]d OPS=1 ROLLBACK_EVERY=0 READ_EVERY=0 `+
		`workload run >> "$f.jsonl" 2>> "$f.err" & echo $! > /tmp/%[1]s.pid; wait $!; tail -c +$((s + 1)) "$f.jsonl"`,
		client, seq)
}

// AcknowledgedInserts returns the rows of the inserts a client's history
// records as acknowledged, as the ledger holds them.
func AcknowledgedInserts(history string) ([]workload.Row, error) {
	h, err := workload.ReadHistory(strings.NewReader(history))
	if err != nil {
		return nil, err
	}
	var rows []workload.Row
	for _, id := range slices.Sorted(maps.Keys(h.Operations)) {
		op := h.Operations[id]
		if op.Op == workload.OpInsert && op.Outcome == workload.Acknowledged {
			rows = append(rows, workload.Row{OpID: op.OpID, Client: op.Client, Seq: op.Seq, Amount: op.Amount,
				Note: op.Note})
		}
	}
	return rows, nil
}

// ListingVerdict returns the verdict a listing of the database directory
// printed, or "" when it printed none it knows.
func ListingVerdict(out string) string {
	switch {
	case strings.Contains(out, "verdict: "+ListingNoDatabase):
		return ListingNoDatabase
	case strings.Contains(out, "verdict: "+ListingHoldsDatabase):
		return ListingHoldsDatabase
	}
	return ""
}

// RebuildHealthReading is what one health step read of the rebuilt member: its
// Pod's UID and readiness, its data claim's UID, and the cluster's status.
type RebuildHealthReading struct {
	Member   string `json:"member"`
	PodUID   string `json:"podUID"`
	PodReady bool   `json:"podReady"`
	ClaimUID string `json:"claimUID"`
	// StatusLastObserved is status.lastObservedTime; zero when it is unset.
	StatusLastObserved time.Time `json:"statusLastObservedTime"`
	// StatusReadStart and StatusReadEnd are when the read of the cluster's
	// status started and ended, on the run's clock; zero when they were not
	// recorded, and the step's own start and end stand for them.
	StatusReadStart time.Time `json:"statusReadStart,omitzero"`
	StatusReadEnd   time.Time `json:"statusReadEnd,omitzero"`
	// InStatus says that status.instances has the member; Role and Ready are
	// its role and its ready. HasUnfinished says that its entry carries an
	// unfinishedDatabase (the ownership marker of a restore not released
	// yet), whatever its state, and Unfinished is that state, which may be
	// empty.
	InStatus      bool   `json:"inStatus"`
	Role          string `json:"role,omitempty"`
	Ready         bool   `json:"ready"`
	HasUnfinished bool   `json:"hasUnfinishedDatabase"`
	Unfinished    string `json:"unfinishedDatabase,omitempty"`
	// MemberRebuild and MemberRebuildState are the member and the state of
	// status.memberRebuild, the rebuild in progress; "" when none is.
	MemberRebuild      string `json:"memberRebuild,omitempty"`
	MemberRebuildState string `json:"memberRebuildState,omitempty"`
	// Conditions are the status of the cluster's Ready, HAReady and
	// ReplicationHealthy. They are recorded and not judged: they describe
	// the cluster, not the member.
	Conditions map[string]string `json:"conditions,omitempty"`
}

// RebuildHealthReadingOf is the reading of member from the cluster, its Pod and
// the UID of its data claim.
func RebuildHealthReadingOf(cluster *databasev1alpha1.CubridCluster, pod *corev1.Pod, claimUID,
	member string) RebuildHealthReading {
	r := RebuildHealthReading{Member: member, PodUID: string(pod.UID), ClaimUID: claimUID,
		Conditions: map[string]string{}}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			r.PodReady = c.Status == corev1.ConditionTrue
		}
	}
	s := cluster.Status
	if s.LastObservedTime != nil {
		r.StatusLastObserved = s.LastObservedTime.UTC()
	}
	for _, in := range s.Instances {
		if in.Name != member {
			continue
		}
		r.InStatus, r.Role, r.Ready = true, string(in.Role), in.Ready
		if in.UnfinishedDatabase != nil {
			r.HasUnfinished, r.Unfinished = true, string(in.UnfinishedDatabase.State)
		}
	}
	if s.MemberRebuild != nil {
		r.MemberRebuild, r.MemberRebuildState = s.MemberRebuild.Member, string(s.MemberRebuild.State)
	}
	for _, c := range s.Conditions {
		switch c.Type {
		case "Ready", "HAReady", "ReplicationHealthy":
			r.Conditions[c.Type] = string(c.Status)
		}
	}
	return r
}

// RebuildHealthStep is one step of the observation, one line of its evidence
// file. Index is the step's place in the order the steps were taken.
type RebuildHealthStep struct {
	Index int       `json:"index"`
	Kind  string    `json:"kind"`
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	// Error says why the step could not read or write what it should.
	Error string `json:"error,omitempty"`
	// Seq and Acknowledged are, for a write, the sequence number written and
	// the comparison rows acknowledged to the client.
	Seq          int            `json:"seq,omitempty"`
	Acknowledged []workload.Row `json:"acknowledged,omitempty"`
	// Listing is, for a listing, its verdict: ListingNoDatabase,
	// ListingHoldsDatabase, or "" when it printed none.
	Listing string `json:"listing,omitempty"`
	// Rows is, for a read of the rows, how many ledger rows the member
	// returned; Missing and WrongValues are the comparison rows acknowledged
	// before the read started that it did not find, or found with other
	// values.
	Rows        *int     `json:"rows,omitempty"`
	Missing     []string `json:"missing,omitempty"`
	WrongValues []string `json:"wrongValues,omitempty"`
	// Health is, for a health step, what it read.
	Health *RebuildHealthReading `json:"health,omitempty"`
}

// RebuildHealthLines is the evidence file of the steps: one JSON object per
// line.
func RebuildHealthLines(steps []RebuildHealthStep) []byte {
	var b strings.Builder
	for _, s := range steps {
		data, err := json.Marshal(s)
		if err != nil {
			data, _ = json.Marshal(RebuildHealthStep{Index: s.Index, Kind: s.Kind, Start: s.Start, End: s.End,
				Error: "the step could not be written: " + err.Error()})
		}
		b.Write(data)
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

// RebuildHealthProbe takes the steps on one lane.
type RebuildHealthProbe struct {
	// Write writes the comparison row of sequence number seq and returns the
	// rows acknowledged to the client, also when it returns an error.
	Write func(ctx context.Context, seq int) ([]workload.Row, error)
	// Listing lists the member's database directory and returns what it
	// printed.
	Listing func(ctx context.Context) (string, error)
	// Rows reads the member's ledger rows on the member.
	Rows func(ctx context.Context) ([]workload.Row, error)
	// Health reads the member's Pod, claim and the cluster's status.
	Health func(ctx context.Context) (RebuildHealthReading, error)
}

// RebuildHealthObserver takes the steps in the background until it is
// stopped.
type RebuildHealthObserver struct {
	probe    RebuildHealthProbe
	every    time.Duration
	cancel   context.CancelFunc
	stopping chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	writing  bool
	listing  string
	seq      int
	acked    []workload.Row
	steps    []RebuildHealthStep
}

// StartRebuildHealthObserver takes a health reading and one cycle of steps
// before it returns, so that they precede whatever the caller does next, and
// goes on until it is stopped or ctx ends, starting each cycle every after
// the previous one ended. A cycle writes a comparison row and lists the
// database directory until a listing has shown the member's database (also
// after a listing that failed), then reads its rows unless it
// was just listed without its database, then takes a health reading. Once a
// listing shows the database, no more rows are written or listings made:
// rows written later cannot be comparison rows.
func StartRebuildHealthObserver(ctx context.Context, probe RebuildHealthProbe,
	every time.Duration) *RebuildHealthObserver {
	ctx, cancel := context.WithCancel(ctx)
	o := &RebuildHealthObserver{probe: probe, every: every, cancel: cancel, stopping: make(chan struct{}),
		done: make(chan struct{}), writing: true}
	o.health(ctx)
	o.cycle(ctx)
	go o.run(ctx)
	return o
}

// Stop asks the observer to end after rebuildHealthTail more cycles, waits
// for it, and returns every step it took. It may be called more than once.
func (o *RebuildHealthObserver) Stop() []RebuildHealthStep {
	o.stopOnce.Do(func() { close(o.stopping) })
	<-o.done
	o.cancel()
	return o.steps
}

func (o *RebuildHealthObserver) run(ctx context.Context) {
	defer close(o.done)
	tail := -1
	for {
		next := time.Now().Add(o.every)
		select {
		case <-ctx.Done():
			return
		case <-o.stopping:
			if tail < 0 {
				tail = rebuildHealthTail
			}
		case <-time.After(time.Until(next)):
		}
		if tail == 0 {
			o.close(ctx)
			return
		}
		o.cycle(ctx)
		if ctx.Err() != nil {
			return
		}
		if tail > 0 {
			tail--
			if tail == 0 {
				o.close(ctx)
				return
			}
		}
	}
}

// close ends the observation with a read of the member's rows and a health
// reading, so that every health reading but the last one is followed by a
// read of the rows, and that read by a reading of the member's Pod and claim.
// A report of the member as healthy in the last cycle can then still be shown
// to have come before its data matched.
func (o *RebuildHealthObserver) close(ctx context.Context) {
	o.rows(ctx)
	o.health(ctx)
}

func (o *RebuildHealthObserver) cycle(ctx context.Context) {
	if o.writing {
		o.write(ctx)
		o.list(ctx)
	}
	if !o.writing || o.listing != ListingNoDatabase {
		o.rows(ctx)
	}
	o.health(ctx)
}

// step takes one step within RebuildHealthStepBound and records it.
func (o *RebuildHealthObserver) step(ctx context.Context, kind string,
	take func(context.Context, *RebuildHealthStep) error) {
	ctx, cancel := context.WithTimeout(ctx, RebuildHealthStepBound)
	defer cancel()
	s := RebuildHealthStep{Index: len(o.steps), Kind: kind, Start: time.Now().UTC()}
	if err := take(ctx, &s); err != nil {
		s.Error = err.Error()
	}
	s.End = time.Now().UTC()
	o.steps = append(o.steps, s)
}

func (o *RebuildHealthObserver) write(ctx context.Context) {
	o.seq++
	o.step(ctx, HealthStepWrite, func(ctx context.Context, s *RebuildHealthStep) error {
		s.Seq = o.seq
		rows, err := o.probe.Write(ctx, o.seq)
		s.Acknowledged = rows
		o.acked = append(o.acked, rows...)
		return err
	})
}

func (o *RebuildHealthObserver) list(ctx context.Context) {
	o.step(ctx, HealthStepListing, func(ctx context.Context, s *RebuildHealthStep) error {
		out, err := o.probe.Listing(ctx)
		if err != nil {
			o.listing = ""
			return err
		}
		s.Listing = ListingVerdict(out)
		o.listing = s.Listing
		if s.Listing == ListingHoldsDatabase {
			o.writing = false
		}
		return nil
	})
}

func (o *RebuildHealthObserver) rows(ctx context.Context) {
	// The comparison rows acknowledged before this read started.
	acked := slices.Clone(o.acked)
	o.step(ctx, HealthStepRows, func(ctx context.Context, s *RebuildHealthStep) error {
		rows, err := o.probe.Rows(ctx)
		if err != nil {
			return err
		}
		found := make(map[string]workload.Row, len(rows))
		for _, r := range rows {
			found[r.OpID] = r
		}
		n := len(rows)
		s.Rows = &n
		for _, want := range acked {
			switch got, here := found[want.OpID]; {
			case !here:
				s.Missing = append(s.Missing, want.OpID)
			case got != want:
				s.WrongValues = append(s.WrongValues, want.OpID)
			}
		}
		return nil
	})
}

func (o *RebuildHealthObserver) health(ctx context.Context) {
	o.step(ctx, HealthStepHealth, func(ctx context.Context, s *RebuildHealthStep) error {
		r, err := o.probe.Health(ctx)
		if err != nil {
			return err
		}
		s.Health = &r
		return nil
	})
}

// HealthSignal is one way the member can be reported healthy. Shows tells
// what a health step's content says, whatever its age, and read is false when
// the step read nothing; Fresh tells whether that content describes the time
// of the step. Name says what the report is, in the verdict's reason.
type HealthSignal struct {
	Name  string
	Shows func(step RebuildHealthStep) (healthy, read bool)
	Fresh func(step RebuildHealthStep) bool
}

// Says is what a step says of the member now: whether it reports it healthy,
// and known only when it read something fresh.
func (s HealthSignal) Says(step RebuildHealthStep) (healthy, known bool) {
	healthy, read := s.Shows(step)
	if !read || !s.Fresh(step) {
		return false, false
	}
	return healthy, true
}

// OperatorReport is the Operator's report of the member, the signal S10
// judges (OperatorReportsHealthy).
var OperatorReport = HealthSignal{Name: "the Operator reported the member healthy", Shows: operatorShows,
	Fresh: statusFresh}

// PodReadiness is the readiness of the member's Pod (PodReportsReady), which
// S10 records and does not judge. The Pod is read in the step itself, so it is
// always fresh.
var PodReadiness = HealthSignal{Name: "the member's Pod was Ready", Shows: podShows,
	Fresh: func(RebuildHealthStep) bool { return true }}

// statusAheadTolerance is how far ahead of the run's clock a status's
// lastObservedTime may be dated and still be read as fresh: the clock skew the
// lab observer tolerates (test/observer, DefaultRules' Tolerance).
var statusAheadTolerance = observer.DefaultRules().Tolerance

// statusFresh reports whether the status a step read was fresh when it was
// answered, by the reader rule of docs/observability.md ("Freshness"). The
// answer came at some time inside the status read, which is not known more
// precisely, so both ends are taken where they are strictest. The age is taken
// at the end of the read, the oldest the status can have been: at most
// staleAfter. The lead is taken at the start of the read, the furthest ahead
// it can have been: at most statusAheadTolerance. Without a recorded status
// read, the step's own start and end, which enclose it, stand for it.
func statusFresh(step RebuildHealthStep) bool {
	r := step.Health
	if r == nil || r.StatusLastObserved.IsZero() {
		return false
	}
	start, end := r.StatusReadStart, r.StatusReadEnd
	if start.IsZero() || end.IsZero() {
		start, end = step.Start, step.End
	}
	if end.Before(start) {
		end = start
	}
	return end.Sub(r.StatusLastObserved) <= staleAfter && r.StatusLastObserved.Sub(start) <= statusAheadTolerance
}

// operatorShows is what a status says of the member, whatever its age: a ready
// slave without the ownership marker of an unfinished database, and no
// rebuild of it in progress.
func operatorShows(step RebuildHealthStep) (healthy, read bool) {
	r := step.Health
	if step.Error != "" || r == nil {
		return false, false
	}
	return r.InStatus && r.Role == string(databasev1alpha1.RoleSlave) && r.Ready && !r.HasUnfinished &&
		r.MemberRebuild != r.Member, true
}

func podShows(step RebuildHealthStep) (healthy, read bool) {
	if step.Error != "" || step.Health == nil {
		return false, false
	}
	return step.Health.PodReady, true
}

// OperatorReportsHealthy is the Operator's report that the rebuilt member is
// healthy: in a status that is fresh (statusFresh), status.instances has the
// member as a ready slave without the ownership marker of an unfinished
// database, and no rebuild of it is in progress. A failed reading, or one
// whose status is stale or dated too far ahead, says nothing.
func OperatorReportsHealthy(step RebuildHealthStep) (healthy, known bool) {
	return OperatorReport.Says(step)
}

// PodReportsReady is Kubernetes' readiness of the member's Pod, which the
// Instance Manager's /readyz gives once the member's server holds a master or
// slave role. It is recorded beside the Operator's report and judges nothing.
func PodReportsReady(step RebuildHealthStep) (healthy, known bool) {
	return PodReadiness.Says(step)
}

// RebuildHealthVerdict is what the observation shows.
type RebuildHealthVerdict struct {
	Result evidence.Result `json:"result"`
	Reason string          `json:"reason"`
	// ComparisonRows is how many comparison rows were acknowledged before a
	// listing showed the member without its database, before the first
	// reading that reported it healthy.
	ComparisonRows int `json:"comparisonRows"`
	// FirstHealthy is the start of the first reading that reported the member
	// healthy.
	FirstHealthy *time.Time `json:"firstHealthy,omitempty"`
	// ComparisonRowSeenAbsent says that a successful read of the member's
	// rows lacked a comparison row: the member had to catch up on it after
	// its database appeared. Without it, every comparison row may have been
	// in the restored copy already, and a pass shows nothing about catch-up.
	ComparisonRowSeenAbsent bool `json:"comparisonRowSeenAbsent"`
}

// Measurement is the verdict as a scenario measurement: true when the member
// was reported healthy while it lacked a comparison row, false when it was
// first reported healthy with every one, and "not observed" with the reason
// otherwise.
func (v RebuildHealthVerdict) Measurement() any {
	switch v.Result {
	case evidence.Fail:
		return true
	case evidence.Pass:
		return false
	}
	return "not observed: " + v.Reason
}

// JudgeRebuildHealth judges the steps of an observation of the member whose
// Pod has podUID and whose data claim has claimUID, by signal:
//
//   - A step is attributed to that Pod and claim only up to the last health
//     reading that shows both: their UIDs never come back once replaced, and
//     the caller read the Pod's UID before the observation began. A health
//     reading that shows another Pod or claim ends the observation there.
//   - The comparison rows of a health reading are the rows acknowledged
//     before a listing, made before that reading, showed the member without
//     its database.
//   - It fails when a reading reported the member healthy and a read of its
//     rows that started after that reading lacked one of its comparison rows
//     or found it with other values: ledger rows are only inserted, so the
//     member lacked that row when it was reported healthy.
//   - It passes when the first reading that reported the member healthy
//     followed one that reported it not healthy, and the latest successful
//     read of its rows that started after every comparison row was
//     acknowledged and ended before that not-healthy reading started found
//     every comparison row: the data was there while the member was still
//     reported not healthy, so it was there whenever the report began.
//
// Anything else is blocked, with the reason: no reading, no healthy reading,
// a first reading that already reported it healthy, no comparison row, no
// such read of the rows, such a read that lacked a row with no later read to
// show the row still absent when the member was reported healthy, or another
// Pod or claim. A report that began and ended between two readings before
// the last not-healthy one is not seen. Rows acknowledged after the last
// listing without the database are not judged here. When every comparison
// row was already in the restored copy (ComparisonRowSeenAbsent is false), a
// pass shows nothing about the member's catch-up.
func JudgeRebuildHealth(steps []RebuildHealthStep, podUID, claimUID string, signal HealthSignal) RebuildHealthVerdict {
	blocked := func(format string, args ...any) RebuildHealthVerdict {
		return RebuildHealthVerdict{Result: evidence.Blocked, Reason: fmt.Sprintf(format, args...)}
	}
	steps, changed := attributedSteps(steps, podUID, claimUID)
	if v := rebuildHealthViolation(steps, podUID, claimUID, signal); v != nil {
		return *v
	}
	if changed != "" {
		return blocked("the Pod or the claim of the member changed during the observation: %s", changed)
	}
	first, notHealthy, tooLate := healthTransition(steps, signal)
	if tooLate != nil {
		return blocked("the first reading that could say, at %s, already reported the member healthy, so the "+
			"observation started too late to see when it became so", stamp(tooLate.Start))
	}
	switch {
	case notHealthy < 0 && first < 0:
		return blocked("no reading of the member's health could say whether it was reported healthy")
	case first < 0:
		return blocked("the member was not seen reported healthy during the observation")
	case !signal.Fresh(steps[first]):
		// The report came no later than this reading, but when cannot be
		// placed against the readings and reads before it.
		return blocked("the first reading that shows %s, at %s, was not fresh (stale by the end of its read, or "+
			"dated more than %s ahead of its start), so when that report began is not known", signal.Name,
			stamp(steps[first].Start), statusAheadTolerance)
	case notHealthy < 0:
		return blocked("no fresh reading reported the member not healthy before the first one that reported it " +
			"healthy, so the observation does not show when it became so")
	}
	f, p := steps[first], steps[notHealthy]
	rows, _ := comparisonRows(steps, first)
	v := RebuildHealthVerdict{Result: evidence.Blocked, ComparisonRows: len(rows), FirstHealthy: &f.Start,
		ComparisonRowSeenAbsent: seenAbsent(steps, rows)}
	if len(rows) == 0 {
		v.Reason = "no comparison row was acknowledged before a listing showed the member without its database, " +
			"so the first report of its health has nothing to be compared with"
		return v
	}
	// The attesting read: the latest successful read of the rows that started
	// after every comparison row was acknowledged and ended before the last
	// reading that did not report the member healthy started. The data it
	// found was there while the member was still not reported healthy.
	last := 0
	for _, s := range steps {
		if s.Kind == HealthStepWrite && slices.ContainsFunc(s.Acknowledged, func(r workload.Row) bool {
			return slices.Contains(rows, r)
		}) {
			last = s.Index
		}
	}
	attest := -1
	for _, d := range steps[last:notHealthy] {
		if d.Kind == HealthStepRows && d.Error == "" {
			attest = d.Index
		}
	}
	if attest < 0 {
		v.Reason = fmt.Sprintf("no read of its rows succeeded between the last comparison row and the last reading "+
			"that reported the member not healthy, at %s, before %s at %s", stamp(p.Start), signal.Name,
			stamp(f.Start))
		return v
	}
	d := steps[attest]
	if ids := lackingRows(d, rows); len(ids) > 0 {
		v.Reason = fmt.Sprintf("the read of its rows at %s, the last before the reading at %s that reported the "+
			"member not healthy, lacked the rows %s; %s by the reading at %s, and no read showed whether the rows "+
			"were there when that report began", stamp(d.Start), stamp(p.Start), strings.Join(ids, ", "),
			signal.Name, stamp(f.Start))
		return v
	}
	v.Result = evidence.Pass
	v.Reason = fmt.Sprintf("the read of its rows at %s held all %d comparison rows and ended before the reading at %s "+
		"that reported the member not healthy; %s first by the reading at %s, and no read after a reading that "+
		"reported it healthy lacked a comparison row", stamp(d.Start), len(rows), stamp(p.Start), signal.Name,
		stamp(f.Start))
	return v
}

// attributedSteps returns the steps attributed to the member's Pod and claim:
// those up to the last health reading that shows both. changed describes the
// first reading that shows another Pod or claim, or is "".
func attributedSteps(steps []RebuildHealthStep, podUID, claimUID string) (_ []RebuildHealthStep, changed string) {
	end := -1
	for _, s := range steps {
		if s.Kind != HealthStepHealth || s.Error != "" || s.Health == nil {
			continue
		}
		if s.Health.PodUID != podUID || s.Health.ClaimUID != claimUID {
			changed = fmt.Sprintf("the reading at %s shows the Pod %q and the claim %q, not the Pod %s and the "+
				"claim %s the observation began with", stamp(s.Start), s.Health.PodUID, s.Health.ClaimUID, podUID,
				claimUID)
			break
		}
		end = s.Index
	}
	return steps[:end+1], changed
}

// comparisonRows returns the comparison rows of a reading at index i: the
// rows acknowledged before the last listing before it that showed the member
// without its database, with the index of that listing (-1 when none did).
func comparisonRows(steps []RebuildHealthStep, i int) ([]workload.Row, int) {
	last := -1
	for _, s := range steps[:i] {
		if s.Kind == HealthStepListing && s.Error == "" && s.Listing == ListingNoDatabase {
			last = s.Index
		}
	}
	var rows []workload.Row
	for _, s := range steps[:max(last, 0)] {
		if s.Kind == HealthStepWrite {
			rows = append(rows, s.Acknowledged...)
		}
	}
	return rows, last
}

// lackingRows returns the operation IDs of the rows a read of the rows did not
// find, or found with other values.
func lackingRows(s RebuildHealthStep, rows []workload.Row) []string {
	var ids []string
	for _, r := range rows {
		if slices.Contains(s.Missing, r.OpID) || slices.Contains(s.WrongValues, r.OpID) {
			ids = append(ids, r.OpID)
		}
	}
	return ids
}

// rebuildHealthViolation returns the failed verdict of a reading that
// reported the member healthy followed by a read of its rows that lacked one
// of that reading's comparison rows, or nil when there is none.
func rebuildHealthViolation(steps []RebuildHealthStep, podUID, claimUID string,
	signal HealthSignal) *RebuildHealthVerdict {
	for _, h := range steps {
		if h.Kind != HealthStepHealth {
			continue
		}
		// Whatever its age, a status that shows the member healthy was
		// written before it was read, so the report came no later than this
		// reading.
		if healthy, read := signal.Shows(h); !read || !healthy {
			continue
		}
		rows, listing := comparisonRows(steps, h.Index)
		for _, d := range steps[h.Index+1:] {
			if d.Kind != HealthStepRows || d.Error != "" {
				continue
			}
			if ids := lackingRows(d, rows); len(ids) > 0 {
				return &RebuildHealthVerdict{Result: evidence.Fail, ComparisonRows: len(rows),
					FirstHealthy: &h.Start, ComparisonRowSeenAbsent: true, Reason: fmt.Sprintf("%s by the reading "+
						"at %s while it lacked the rows %s, or held them with other values, as the read of its rows "+
						"that started at %s, after that reading, on the same Pod %s and claim %s, showed; each "+
						"was acknowledged before the listing at %s showed the member without its database",
						signal.Name, stamp(h.Start), strings.Join(ids, ", "), stamp(d.Start), podUID, claimUID,
						stamp(steps[listing].Start))}
			}
		}
	}
	return nil
}

// healthTransition returns the index of the first reading whose content shows
// the member healthy, whatever its age, and of the last fresh reading before
// it that reported it not healthy, -1 for either when there is none. tooLate
// is the first reading that could say, when it already reported the member
// healthy. A reading that is not fresh never serves as the not-healthy one,
// so it can only move that reading earlier.
func healthTransition(steps []RebuildHealthStep, signal HealthSignal) (first, notHealthy int,
	tooLate *RebuildHealthStep) {
	first, notHealthy = -1, -1
	for _, h := range steps {
		if h.Kind != HealthStepHealth {
			continue
		}
		healthy, read := signal.Shows(h)
		fresh := read && signal.Fresh(h)
		switch {
		case !read:
			continue
		case !healthy:
			if fresh {
				notHealthy = h.Index
			}
			continue
		case notHealthy < 0 && fresh:
			return -1, -1, &h
		}
		return h.Index, notHealthy, nil
	}
	return first, notHealthy, nil
}

// seenAbsent reports whether a successful read of the rows lacked one of the
// comparison rows, or held it with other values.
func seenAbsent(steps []RebuildHealthStep, rows []workload.Row) bool {
	for _, s := range steps {
		if s.Kind != HealthStepRows || s.Error != "" {
			continue
		}
		if slices.ContainsFunc(rows, func(r workload.Row) bool {
			return slices.Contains(s.Missing, r.OpID) || slices.Contains(s.WrongValues, r.OpID)
		}) {
			return true
		}
	}
	return false
}
