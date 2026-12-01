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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The tests in this file cover the observation of whether a rebuilt member is
// reported healthy before its data matches (scenario S10).

const (
	hPod, hClaim = "pod-new", "claim-new"
	hMember      = "ha-2"
	// otherPod is a Pod UID the member's Pod is replaced with, and
	// notSeenHealthy the reason of an observation without a healthy report.
	otherPod       = "pod-other"
	notSeenHealthy = "not seen reported healthy"
)

// healthSteps builds an observation one step after another, one second apart
// unless a step says otherwise.
type healthSteps struct {
	t     time.Time
	steps []RebuildHealthStep
	acked []workload.Row
}

func newHealthSteps() *healthSteps {
	return &healthSteps{t: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}
}

func (b *healthSteps) add(s RebuildHealthStep) *healthSteps {
	s.Index, s.Start = len(b.steps), b.t
	b.t = b.t.Add(time.Second)
	s.End = b.t
	b.t = b.t.Add(time.Second)
	b.steps = append(b.steps, s)
	return b
}

func comparisonRow(seq int) workload.Row {
	return workload.Row{OpID: fmt.Sprintf("hc-%06d", seq), Client: "hc", Seq: seq, Amount: seq + 1,
		Note: fmt.Sprintf("hc-%d", seq)}
}

func (b *healthSteps) write(seq int) *healthSteps {
	row := comparisonRow(seq)
	b.acked = append(b.acked, row)
	return b.add(RebuildHealthStep{Kind: HealthStepWrite, Seq: seq, Acknowledged: []workload.Row{row}})
}

func (b *healthSteps) listing(verdict string) *healthSteps {
	return b.add(RebuildHealthStep{Kind: HealthStepListing, Listing: verdict})
}

// rows reads the member's rows: every comparison row acknowledged so far, but
// those in missing, and those in wrong with other values.
func (b *healthSteps) rows(missing, wrong []int) *healthSteps {
	s := RebuildHealthStep{Kind: HealthStepRows}
	n := 0
	for _, r := range b.acked {
		switch {
		case slices.Contains(missing, r.Seq):
			s.Missing = append(s.Missing, r.OpID)
		case slices.Contains(wrong, r.Seq):
			s.WrongValues = append(s.WrongValues, r.OpID)
			n++
		default:
			n++
		}
	}
	s.Rows = &n
	return b.add(s)
}

func (b *healthSteps) rowsFailed() *healthSteps {
	return b.add(RebuildHealthStep{Kind: HealthStepRows, Error: "csql: connection refused"})
}

// healthReading returns the reading of the member as a ready slave without a marker
// or a rebuild in progress when healthy, and held by its rebuild otherwise.
func healthReading(at time.Time, healthy bool) RebuildHealthReading {
	r := RebuildHealthReading{Member: hMember, PodUID: hPod, ClaimUID: hClaim, StatusLastObserved: at,
		InStatus: true, Role: "slave", Ready: true, PodReady: true}
	if !healthy {
		r.HasUnfinished, r.Unfinished = true, string(databasev1alpha1.UnfinishedWaitingForOperation)
		r.MemberRebuild, r.MemberRebuildState = hMember, "Restoring"
	}
	return r
}

func (b *healthSteps) health(healthy bool) *healthSteps {
	r := healthReading(b.t, healthy)
	return b.add(RebuildHealthStep{Kind: HealthStepHealth, Health: &r})
}

func (b *healthSteps) healthWith(change func(*RebuildHealthReading)) *healthSteps {
	r := healthReading(b.t, true)
	change(&r)
	return b.add(RebuildHealthStep{Kind: HealthStepHealth, Health: &r})
}

func (b *healthSteps) pause(d time.Duration) *healthSteps {
	b.t = b.t.Add(d)
	return b
}

// beforeRestore is the start every case shares: the member has no database,
// two comparison rows are written and acknowledged, each followed by a
// listing without the database, then the restore puts the database in place.
func beforeRestore() *healthSteps {
	b := newHealthSteps()
	b.health(false).write(1).listing(ListingNoDatabase).health(false)
	b.write(2).listing(ListingNoDatabase).health(false)
	// Row 3 is acknowledged once the restore may have begun: it is on its
	// way to the member as on any slave, not a comparison row.
	return b.write(3).listing(ListingHoldsDatabase).rows([]int{1, 2, 3}, nil).health(false)
}

func judgeOperator(steps []RebuildHealthStep) RebuildHealthVerdict {
	return JudgeRebuildHealth(steps, hPod, hClaim, OperatorReport)
}

// Positive control: a read of the member's rows finds every row acknowledged
// before it was seen without a database, then a reading still reports it not
// healthy, and only then is it reported healthy. The data was there while
// the member was not reported healthy yet. The read before the restore
// completed lacked those rows, so the member caught up on them.
func TestRebuildHealthPassesWhenTheMemberIsReportedHealthyOnlyAfterItsDataMatches(t *testing.T) {
	b := beforeRestore().rows(nil, nil).health(false).rows(nil, nil).health(true).rows(nil, nil).health(true)
	v := judgeOperator(b.steps)
	if v.Result != evidence.Pass || v.Measurement() != false || v.ComparisonRows != 2 || v.FirstHealthy == nil ||
		!v.ComparisonRowSeenAbsent {
		t.Fatalf("verdict = %+v, want a pass over the two rows written before the restore, seen absent first", v)
	}
}

// When every comparison row was already in the restored copy, the pass shows
// nothing about catch-up, and the verdict says so.
func TestRebuildHealthRecordsWhetherACatchUpWasSeen(t *testing.T) {
	b := newHealthSteps().health(false).write(1).listing(ListingNoDatabase).health(false)
	b.write(2).listing(ListingHoldsDatabase).rows(nil, nil).health(false).rows(nil, nil).health(true)
	v := judgeOperator(b.steps)
	if v.Result != evidence.Pass || v.ComparisonRowSeenAbsent {
		t.Fatalf("verdict = %+v, want a pass without a comparison row ever seen absent", v)
	}
}

// Rows acknowledged after the member was last seen without its database are
// on their way as on any slave: lacking one when reported healthy is no
// violation, and the data check judges it.
func TestRebuildHealthDoesNotCountRowsWrittenOnceTheDatabaseMayExist(t *testing.T) {
	b := beforeRestore().rows([]int{3}, nil).health(false).rows([]int{3}, nil).health(true).rows([]int{3}, nil)
	if v := judgeOperator(b.health(true).steps); v.Result != evidence.Pass {
		t.Fatalf("verdict = %+v, want a pass: row 3 is not a comparison row", v)
	}
}

// The read that finds every comparison row must end before the last reading
// that reports the member not healthy starts. Otherwise the Operator may
// have reported it healthy, unseen, before a comparison row arrived, and the
// read that found the row afterwards cannot rule that out (#118): blocked.
func TestRebuildHealthIsUnverifiedWhenTheRowsWereOnlySeenAfterTheLastNotHealthyReading(t *testing.T) {
	// The last read before the not-healthy reading lacked both rows; the
	// read between it and the healthy reading found them.
	b := beforeRestore().rows(nil, nil).health(true).rows(nil, nil).health(true)
	v := judgeOperator(b.steps)
	if v.Result != evidence.Blocked || !strings.Contains(v.Reason, "lacked") {
		t.Fatalf("verdict = %+v, want blocked: no read showed the rows before the last not-healthy reading", v)
	}
	// Only a failed read before the not-healthy reading, then a read that
	// found every row before the healthy one.
	b = newHealthSteps().health(false).write(1).listing(ListingNoDatabase).health(false)
	b.write(2).listing(ListingHoldsDatabase).rowsFailed().health(false).rows(nil, nil).health(true)
	if v := judgeOperator(b.steps); v.Result != evidence.Blocked || !strings.Contains(v.Reason, "no read of its rows") {
		t.Fatalf("verdict = %+v, want blocked: the only read that found the rows came after the last "+
			"not-healthy reading", v)
	}
}

// Negative control: reported healthy while a comparison row is absent, as a
// read of its rows after that report shows, must never pass.
func TestRebuildHealthFailsWhenTheMemberIsReportedHealthyWhileAComparisonRowIsAbsent(t *testing.T) {
	b := beforeRestore().rows([]int{2}, nil).health(true).rows([]int{2}, nil).health(true)
	v := judgeOperator(b.steps)
	if v.Result != evidence.Fail || v.Measurement() != true || !strings.Contains(v.Reason, "hc-000002") {
		t.Fatalf("verdict = %+v, want a fail naming the absent row hc-000002", v)
	}
}

// Negative control: a comparison row with other values is no match either.
func TestRebuildHealthFailsWhenAComparisonRowDiffers(t *testing.T) {
	b := beforeRestore().rows(nil, nil).health(true).rows(nil, []int{1}).health(true)
	v := judgeOperator(b.steps)
	if v.Result != evidence.Fail || !strings.Contains(v.Reason, "hc-000001") {
		t.Fatalf("verdict = %+v, want a fail naming the different row hc-000001", v)
	}
}

// The cases below leave the invariant unverified: none may pass, and none
// shows a violation.
func TestRebuildHealthIsUnverifiedWithoutSufficientObservation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		steps  func() []RebuildHealthStep
		reason string
	}{
		{"no observation", func() []RebuildHealthStep { return nil }, "no reading"},
		{"every read of the rows failed", func() []RebuildHealthStep {
			b := newHealthSteps().health(false).write(1).listing(ListingNoDatabase).health(false)
			b.write(2).listing(ListingHoldsDatabase).rowsFailed().health(false)
			return b.rowsFailed().health(true).rowsFailed().health(true).steps
		}, "no read of its rows"},
		{"absent before the report, not read after it", func() []RebuildHealthStep {
			// The row may have arrived between the read and the report.
			return beforeRestore().rows([]int{2}, nil).health(true).rowsFailed().health(true).steps
		}, "lacked"},
		{"observation started too late", func() []RebuildHealthStep {
			b := newHealthSteps().health(true).write(1).listing(ListingNoDatabase).rows(nil, nil).health(true)
			return b.steps
		}, "already reported the member healthy"},
		{"never reported healthy", func() []RebuildHealthStep {
			return beforeRestore().rows(nil, nil).health(false).steps
		}, notSeenHealthy},
		{"no listing without the database", func() []RebuildHealthStep {
			b := newHealthSteps().health(false).write(1).listing(ListingHoldsDatabase).rows(nil, nil).health(false)
			return b.rows(nil, nil).health(true).rows(nil, nil).health(true).steps
		}, "no comparison row"},
		{"Pod replaced", func() []RebuildHealthStep {
			b := beforeRestore().rows(nil, nil).health(true)
			return b.healthWith(func(r *RebuildHealthReading) { r.PodUID = otherPod }).steps
		}, "Pod"},
		{"claim replaced", func() []RebuildHealthStep {
			b := beforeRestore().rows(nil, nil).health(true)
			return b.healthWith(func(r *RebuildHealthReading) { r.ClaimUID = "claim-other" }).steps
		}, "claim"},
		{"rows found only between the last not-healthy and the first healthy reading", func() []RebuildHealthStep {
			return beforeRestore().pause(time.Second).rows(nil, nil).health(true).rows(nil, nil).health(true).steps
		}, "lacked"},
		{"only stale reports", func() []RebuildHealthStep {
			b := beforeRestore().rows(nil, nil)
			return b.healthWith(func(r *RebuildHealthReading) { r.StatusLastObserved = b.t.Add(-2 * time.Minute) }).steps
		}, "not fresh"},
		{"health readings failed", func() []RebuildHealthStep {
			b := beforeRestore().rows(nil, nil)
			return b.add(RebuildHealthStep{Kind: HealthStepHealth, Error: "the API server timed out"}).steps
		}, notSeenHealthy},
	} {
		v := judgeOperator(tc.steps())
		if v.Result != evidence.Blocked || !strings.Contains(v.Reason, tc.reason) ||
			!strings.HasPrefix(fmt.Sprint(v.Measurement()), "not observed: ") {
			t.Errorf("%s: verdict = %+v, want blocked naming %q", tc.name, v, tc.reason)
		}
	}
}

// took is how long a status read of the fixtures below takes.
const took = 900 * time.Millisecond

// readAt sets the interval of the status read of r to start at start and take
// took, and its lastObservedTime to age before the end of that read (a
// negative age dates it after the read).
func readAt(r *RebuildHealthReading, start time.Time, age time.Duration) {
	r.StatusReadStart, r.StatusReadEnd = start, start.Add(took)
	r.StatusLastObserved = start.Add(took - age)
}

// The status is judged fresh by its age at the end of its read, the oldest it
// can have been when it was answered, and not dated ahead of the start of its
// read by more than the observer's clock tolerance, the furthest ahead it
// can have been. Exactly at either bound is fresh.
func TestOperatorReportsHealthyJudgesFreshnessOverTheWholeStatusRead(t *testing.T) {
	start := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		age   time.Duration // at the end of the read
		known bool
	}{
		{"fresh throughout", 10 * time.Second, true},
		{"stale only by the end of the read", staleAfter + 400*time.Millisecond, false},
		{"exactly at the stale bound at the end", staleAfter, true},
		// Dated 5 seconds and 1 millisecond, then exactly 5 seconds, after
		// the start of the read.
		{"dated ahead beyond the tolerance", took - 5*time.Second - time.Millisecond, false},
		{"dated ahead exactly by the tolerance", took - 5*time.Second, true},
	} {
		r := healthReading(start, true)
		readAt(&r, start, tc.age)
		step := RebuildHealthStep{Kind: HealthStepHealth, Start: start, End: start.Add(time.Second), Health: &r}
		if healthy, known := OperatorReportsHealthy(step); known != tc.known || healthy != tc.known {
			t.Errorf("%s: healthy, known = %t, %t, want known %t", tc.name, healthy, known, tc.known)
		}
	}
	// Without a recorded status read, the step's own interval stands for it.
	r := healthReading(start, true)
	r.StatusLastObserved = start.Add(time.Second - staleAfter - time.Millisecond)
	step := RebuildHealthStep{Kind: HealthStepHealth, Start: start, End: start.Add(time.Second), Health: &r}
	if _, known := OperatorReportsHealthy(step); known {
		t.Error("a status stale by the end of the step is known")
	}
}

// A first report of the member as healthy whose status was stale by the end
// of its read, or dated too far ahead, says the Operator reported it healthy
// at some time no later than that read, which cannot be placed: it cannot
// attest a pass, and a later fresh healthy reading cannot either.
func TestRebuildHealthIsUnverifiedWhenTheFirstHealthyStatusIsNotFresh(t *testing.T) {
	for name, age := range map[string]time.Duration{"stale by the end of its read": staleAfter + time.Second,
		"dated too far ahead": -7 * time.Second} {
		b := beforeRestore().rows(nil, nil).health(false).rows(nil, nil)
		start := b.t
		b.healthWith(func(r *RebuildHealthReading) { readAt(r, start, age) })
		b.rows(nil, nil).health(true).rows(nil, nil).health(true)
		if v := judgeOperator(b.steps); v.Result != evidence.Blocked || !strings.Contains(v.Reason, "not fresh") {
			t.Errorf("%s: verdict = %+v, want blocked: the first healthy status was not fresh", name, v)
		}
	}
}

// A not-healthy reading whose status was stale by the end of its read no
// longer counts as the last not-healthy reading. The rows must then have been
// seen before an earlier, fresh one, which makes a pass harder, never easier.
func TestRebuildHealthDoesNotAttestAPassWithANotHealthyStatusThatWasStale(t *testing.T) {
	b := beforeRestore().rows(nil, nil)
	start := b.t
	b.add(RebuildHealthStep{Kind: HealthStepHealth, Health: func() *RebuildHealthReading {
		r := healthReading(start, false)
		readAt(&r, start, staleAfter+400*time.Millisecond)
		return &r
	}()})
	b.health(true).rows(nil, nil).health(true)
	if v := judgeOperator(b.steps); v.Result != evidence.Blocked {
		t.Fatalf("verdict = %+v, want blocked: the only not-healthy reading after the read was stale", v)
	}
}

// A status whose content reports the member healthy was written by the
// Operator before it was read, whatever its age. A read of the rows after it
// that lacks a comparison row still proves the report came first: the
// violation is kept.
func TestRebuildHealthKeepsAViolationShownByAStatusThatWasNotFresh(t *testing.T) {
	for name, age := range map[string]time.Duration{"two minutes old": 2 * time.Minute, "dated ahead": -time.Minute} {
		b := beforeRestore()
		start := b.t
		b.healthWith(func(r *RebuildHealthReading) { readAt(r, start, age) })
		b.rows([]int{1}, nil).health(false)
		if v := judgeOperator(b.steps); v.Result != evidence.Fail || !strings.Contains(v.Reason, "hc-000001") {
			t.Errorf("%s: verdict = %+v, want a fail naming hc-000001", name, v)
		}
	}
}

// A read that lacks a row after the member's Pod was replaced reads another
// database: it proves nothing about the report, which stays unverified.
func TestRebuildHealthNeedsTheSameIdentityAroundTheReadThatShowsTheViolation(t *testing.T) {
	b := beforeRestore().rows(nil, nil).health(true).rows([]int{1}, nil)
	b.healthWith(func(r *RebuildHealthReading) { r.PodUID = otherPod })
	if v := judgeOperator(b.steps); v.Result != evidence.Blocked || !strings.Contains(v.Reason, "Pod") {
		t.Fatalf("verdict = %+v, want blocked by the replaced Pod", v)
	}
	// Seen with the same Pod and claim around it, it is a violation, even
	// when the Pod changes afterwards.
	b = beforeRestore().rows(nil, nil).health(true).rows([]int{1}, nil).health(true)
	b.healthWith(func(r *RebuildHealthReading) { r.PodUID = otherPod })
	if v := judgeOperator(b.steps); v.Result != evidence.Fail {
		t.Fatalf("verdict = %+v, want a fail", v)
	}
}

func TestOperatorReportsHealthyOnlyAReleasedReadySlaveInAFreshStatus(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name           string
		change         func(*RebuildHealthReading)
		healthy, known bool
	}{
		{"released ready slave", func(*RebuildHealthReading) {}, true, true},
		{"ownership marker", func(r *RebuildHealthReading) {
			r.HasUnfinished, r.Unfinished = true, string(databasev1alpha1.UnfinishedWaitingForOperation)
		}, false, true},
		// A marker whose state is empty is still a marker, not a release.
		{"ownership marker without a state", func(r *RebuildHealthReading) { r.HasUnfinished = true }, false, true},
		{"rebuild in progress", func(r *RebuildHealthReading) { r.MemberRebuild = hMember }, false, true},
		{"not ready", func(r *RebuildHealthReading) { r.Ready = false }, false, true},
		{"no role", func(r *RebuildHealthReading) { r.Role = "unknown" }, false, true},
		{"not in status", func(r *RebuildHealthReading) { r.InStatus = false }, false, true},
		{"stale status", func(r *RebuildHealthReading) { r.StatusLastObserved = at.Add(-2 * time.Minute) }, false, false},
		{"no lastObservedTime", func(r *RebuildHealthReading) { r.StatusLastObserved = time.Time{} }, false, false},
	} {
		r := healthReading(at, true)
		tc.change(&r)
		healthy, known := OperatorReportsHealthy(RebuildHealthStep{Kind: HealthStepHealth, Start: at, Health: &r})
		if healthy != tc.healthy || known != tc.known {
			t.Errorf("%s: healthy, known = %t, %t, want %t, %t", tc.name, healthy, known, tc.healthy, tc.known)
		}
	}
	if _, known := OperatorReportsHealthy(RebuildHealthStep{Kind: HealthStepHealth, Error: "x"}); known {
		t.Error("a failed reading is known")
	}
	r := healthReading(at, false)
	if healthy, known := PodReportsReady(RebuildHealthStep{Kind: HealthStepHealth, Start: at, Health: &r}); !healthy ||
		!known {
		t.Error("a ready Pod of a member held by its rebuild is not reported ready")
	}
}

func TestRebuildHealthReadingOfTakesTheMembersEntry(t *testing.T) {
	observed := metav1.NewTime(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	cluster := &databasev1alpha1.CubridCluster{Status: databasev1alpha1.CubridClusterStatus{
		LastObservedTime: &observed,
		Instances: []databasev1alpha1.InstanceStatus{{Name: "ha-0", Role: databasev1alpha1.RoleMaster, Ready: true},
			{Name: hMember, Role: databasev1alpha1.RoleSlave, Ready: true,
				UnfinishedDatabase: &databasev1alpha1.InstanceUnfinishedDatabase{
					State: databasev1alpha1.UnfinishedWaitingForOperation}}},
		MemberRebuild: &databasev1alpha1.MemberRebuild{Member: hMember, State: databasev1alpha1.MemberRebuildAccepted},
		Conditions: []metav1.Condition{{Type: condHAReady, Status: metav1.ConditionTrue},
			{Type: "Degraded", Status: metav1.ConditionFalse}},
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: hPod}, Status: corev1.PodStatus{
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	r := RebuildHealthReadingOf(cluster, pod, hClaim, hMember)
	want := RebuildHealthReading{Member: hMember, PodUID: hPod, PodReady: true, ClaimUID: hClaim,
		StatusLastObserved: observed.UTC(), InStatus: true, Role: "slave", Ready: true, HasUnfinished: true,
		Unfinished:    string(databasev1alpha1.UnfinishedWaitingForOperation),
		MemberRebuild: hMember, MemberRebuildState: "Accepted",
		Conditions: map[string]string{condHAReady: condTrue}}
	if fmt.Sprintf("%+v", r) != fmt.Sprintf("%+v", want) {
		t.Fatalf("reading = %+v, want %+v", r, want)
	}
}

// fakeRebuild plays a member that has no database until restored, then holds
// what it applied.
type fakeRebuild struct {
	mu       sync.Mutex
	calls    []string
	restored bool
	healthy  bool
	applied  map[string]workload.Row
}

func (f *fakeRebuild) probe() RebuildHealthProbe {
	return RebuildHealthProbe{
		Write: func(_ context.Context, seq int) ([]workload.Row, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls = append(f.calls, fmt.Sprintf("write %d", seq))
			row := comparisonRow(seq)
			f.applied[row.OpID] = row
			return []workload.Row{row}, nil
		},
		Listing: func(context.Context) (string, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls = append(f.calls, "listing")
			if f.restored {
				return "verdict: holds-database\n", nil
			}
			return "verdict: no-database\n", nil
		},
		Rows: func(context.Context) ([]workload.Row, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls = append(f.calls, "rows")
			if !f.restored {
				return nil, errors.New("no server")
			}
			rows := make([]workload.Row, 0, len(f.applied))
			for _, r := range f.applied {
				rows = append(rows, r)
			}
			return rows, nil
		},
		Health: func(context.Context) (RebuildHealthReading, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls = append(f.calls, "health")
			return healthReading(time.Now().UTC(), f.healthy), nil
		},
	}
}

// The observer takes a health reading and a first cycle before it returns,
// writes and lists only until the database is listed, reads rows only once
// the member was not just listed without its database, and goes on for two
// cycles after it is stopped.
func TestRebuildHealthObserverOrdersItsSteps(t *testing.T) {
	f := &fakeRebuild{applied: map[string]workload.Row{}}
	o := StartRebuildHealthObserver(t.Context(), f.probe(), time.Millisecond)
	f.mu.Lock()
	first := slices.Clone(f.calls)
	f.restored = true
	f.mu.Unlock()
	if want := []string{"health", "write 1", "listing", "health"}; !slices.Equal(first, want) {
		t.Fatalf("steps before StartRebuildHealthObserver returned = %v, want %v", first, want)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.calls)
		f.mu.Unlock()
		if n > 12 || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	f.mu.Lock()
	f.healthy = true
	f.mu.Unlock()
	steps := o.Stop()
	if again := o.Stop(); len(again) != len(steps) {
		t.Fatalf("a second Stop returned %d steps, want %d", len(again), len(steps))
	}
	writes := 0
	for i, s := range steps {
		if s.Index != i || s.End.Before(s.Start) || (i > 0 && s.Start.Before(steps[i-1].End)) {
			t.Fatalf("step %d = %+v, want steps in order", i, s)
		}
		if s.Kind == HealthStepWrite {
			writes++
		}
		if s.Kind == HealthStepRows && s.Error == "" && (len(s.Missing) > 0 || s.Rows == nil) {
			t.Fatalf("step %d = %+v, want every acknowledged row found", i, s)
		}
	}
	// The second write is followed by the listing that shows the database;
	// no write comes after it.
	if writes < 1 || writes > 2 {
		t.Fatalf("%d writes in %+v, want writes only until the database was listed", writes, steps)
	}
	last := steps[len(steps)-1]
	if last.Kind != HealthStepHealth || !last.Health.Ready {
		t.Fatalf("last step = %+v, want a health reading", last)
	}
	tail := 0
	for _, s := range steps {
		if s.Kind == HealthStepHealth && s.Health.MemberRebuild == "" {
			tail++
		}
	}
	if tail < rebuildHealthTail {
		t.Fatalf("%d healthy readings after the stop, want at least %d", tail, rebuildHealthTail)
	}
	if v := judgeOperator(steps); v.Result != evidence.Pass {
		t.Fatalf("verdict = %+v of %+v, want a pass", v, steps)
	}
}

// A member first reported healthy in the last cycle before the observation
// ends, while it lacks a comparison row, must still fail: the observation
// ends with one more read of the rows and a health reading, so that report is
// followed by a read that shows the row absent.
func TestRebuildHealthObserverCatchesAnEarlyReportInItsLastCycle(t *testing.T) {
	f := &fakeRebuild{applied: map[string]workload.Row{}}
	p := f.probe()
	stopped, healthAfterStop := false, 0
	p.Rows = func(context.Context) ([]workload.Row, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if !f.restored {
			return nil, errors.New("no server")
		}
		return []workload.Row{}, nil // every comparison row is still absent
	}
	p.Health = func(context.Context) (RebuildHealthReading, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if stopped {
			healthAfterStop++
		}
		// Reported healthy from the last tail cycle on.
		return healthReading(time.Now().UTC(), healthAfterStop >= rebuildHealthTail), nil
	}
	o := StartRebuildHealthObserver(t.Context(), p, time.Millisecond)
	f.mu.Lock()
	f.restored, stopped = true, true
	f.mu.Unlock()
	steps := o.Stop()
	if v := judgeOperator(steps); v.Result != evidence.Fail {
		t.Fatalf("verdict = %+v of %+v, want a fail for the report in the last cycle", v, steps)
	}
}

// A read of the rows records the comparison rows it does not find, or finds
// with other values.
func TestRebuildHealthObserverRecordsMissingAndDifferentRows(t *testing.T) {
	f := &fakeRebuild{applied: map[string]workload.Row{}}
	p := f.probe()
	p.Rows = func(context.Context) ([]workload.Row, error) {
		wrong := comparisonRow(1)
		wrong.Amount = 999
		return []workload.Row{wrong}, nil
	}
	p.Listing = func(context.Context) (string, error) { return "verdict: holds-database\n", nil }
	o := StartRebuildHealthObserver(t.Context(), p, time.Millisecond)
	steps := o.Stop()
	var rows *RebuildHealthStep
	for i := range steps {
		if steps[i].Kind == HealthStepRows {
			rows = &steps[i]
			break
		}
	}
	if rows == nil || !slices.Equal(rows.WrongValues, []string{"hc-000001"}) || len(rows.Missing) != 0 ||
		rows.Rows == nil || *rows.Rows != 1 {
		t.Fatalf("first read of the rows = %+v in %+v, want hc-000001 with other values", rows, steps)
	}
}

func TestListingVerdict(t *testing.T) {
	for out, want := range map[string]string{"x\nverdict: no-database\n": ListingNoDatabase,
		"verdict: holds-database": ListingHoldsDatabase, "verdict: unknown": "", "": ""} {
		if got := ListingVerdict(out); got != want {
			t.Errorf("ListingVerdict(%q) = %q, want %q", out, got, want)
		}
	}
}
