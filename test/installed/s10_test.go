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
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/workload"
)

// The tests in this file cover the rebuild after the loss of a member's
// volume on the installed Operator (scenario S10): after LAB01, the run
// replaces a slave's data claim and Pod with their UIDs as preconditions,
// confirms the loss, requests the rebuild the Operator offers while a client
// writes, and judges the rebuilt member's rows, its applier and the other
// members' claims. The S10 in the test names is the scenario identifier, kept
// for traceability to the scenario contract.

const (
	testOfferToken   = "offer-token-value"
	testReleaseToken = "release-token-value"
	testQuarantine   = "quarantine-generation-1"
	testRebuildOp    = "rebuild-operation-1"
	// testHealthClient and testHealthFile are the client that writes the
	// comparison rows of the observation of the rebuilt member's health and
	// the evidence file of that observation.
	testHealthClient = "s10hc"
	testHealthFile   = "S10/rebuilt-member-health.jsonl"
	// testHoldsDatabase is the verdict line of a listing that shows the
	// database, and testNotKept the case whose observation is not kept.
	testHoldsDatabase = "verdict: holds-database"
	testNotKept       = "not kept"
)

// comparisonWrite is what the comparison client prints for its write of
// sequence number seq, acknowledged, and the row it wrote.
func comparisonWrite(seq int) (string, workload.Row) {
	at := time.Now().UTC()
	row := workload.Row{OpID: fmt.Sprintf("%s-%06d", testHealthClient, seq), Client: testHealthClient, Seq: seq,
		Amount: seq*13%1000 + 1, Note: fmt.Sprintf("%s-%d", testHealthClient, seq)}
	lines := make([]string, 0, 2)
	for _, e := range []workload.Event{
		{T: at, Client: row.Client, Seq: seq, Op: workload.OpInsert, OpID: row.OpID, Endpoint: "rw",
			Event: workload.Attempted, Amount: row.Amount, Note: row.Note},
		{T: at, Client: row.Client, Seq: seq, Op: workload.OpInsert, OpID: row.OpID, Endpoint: "rw",
			Event: workload.Acknowledged}} {
		data, _ := json.Marshal(e)
		lines = append(lines, string(data))
	}
	return strings.Join(lines, "\n") + "\n", row
}

func testS10Config(t *testing.T) HAConfig {
	t.Helper()
	shortS10Bounds(t)
	cfg := testHAConfig(t)
	cfg.Level = evidence.LevelVMLab
	cfg.Fault = FaultPVCLossRebuild
	cfg.StablePeriod = time.Second
	cfg.Timeout = 3 * time.Hour
	return cfg
}

// shortS10Bounds shortens S10's own bounds for the test, so that a step
// that never ends ends the wait quickly.
func shortS10Bounds(t *testing.T) {
	t.Helper()
	saved := []time.Duration{s10ReplaceBound, s10ListBound, s10OfferBound, s10RebuildBound, s10SlaveBound,
		s10RebuildMargin, s10OtherMembersGrace}
	s10ReplaceBound, s10ListBound, s10OfferBound, s10RebuildBound, s10SlaveBound, s10RebuildMargin =
		50*time.Millisecond, 50*time.Millisecond, 200*time.Millisecond, 200*time.Millisecond, 200*time.Millisecond,
		100*time.Millisecond
	s10OtherMembersGrace = 100 * time.Millisecond
	t.Cleanup(func() {
		s10ReplaceBound, s10ListBound, s10OfferBound, s10RebuildBound, s10SlaveBound, s10RebuildMargin =
			saved[0], saved[1], saved[2], saved[3], saved[4], saved[5]
		s10OtherMembersGrace = saved[6]
	})
}

// s10Fake plays the API server, the StatefulSet and the Operator around a
// rebuild. Its knobs change one answer each.
type s10Fake struct {
	mu sync.Mutex
	// keepClaim leaves the claim in place when the run deletes it.
	keepClaim bool
	// listing is the verdict line the new volume's listing prints.
	listing string
	// noRelease never ends the write quarantine.
	noRelease bool
	// oldRule plays the Operator before the decision of 2026-12-08 UTC: a
	// target ranked below the master starts no write quarantine, and its
	// rebuild is offered without a manual release.
	oldRule bool
	// rebuiltMember and source are what the ended rebuild names, the
	// target and the master unless set; state is its end state.
	rebuiltMember, source string
	state                 databasev1alpha1.MemberRebuildState
	// neverEnds keeps the rebuild in progress.
	neverEnds bool
	// replaceOther replaces the claim of this member when the rebuild ends.
	replaceOther string
	// failCount is the rebuilt member's applier fail count.
	failCount int
	// onRequest runs when the rebuild is requested.
	onRequest func()
	// alsoQuarantined is a member the quarantine records beside the target,
	// as after a missed role probe of the other slave. Like the Operator
	// (reviseQuarantine), the fake keeps it recorded until a release, also
	// once that member answers again.
	alsoQuarantined string
	// offerFirst offers the rebuild, with no write quarantine, in that many
	// reads before the quarantine of the target starts, and noOfferAfterRelease
	// makes no offer once the quarantine was released. neverQuarantine
	// starts no quarantine and makes no offer after those reads.
	offerFirst                           int
	noOfferAfterRelease, neverQuarantine bool
	// offerWithQuarantine offers the rebuild in the same status as the
	// quarantine, as an Operator that does not hold offers back would.
	offerWithQuarantine bool
	// anotherRelease plays, on the run's release token, an Operator that had
	// already recorded the slave testMemberHA0 beside the target under a new
	// token and an administrator who released that revision: the release
	// records both members and that other token.
	anotherRelease bool
	// othersShown counts the reads whose quarantine recorded alsoQuarantined;
	// othersPublished says that the last published quarantine recorded it, and
	// releaseSetWithOthers that the run set the release token after reading
	// such a quarantine.
	othersShown                           int
	othersPublished, releaseSetWithOthers bool
	// podDeleteFails refuses the Pod delete after the claim delete.
	podDeleteFails bool
	// degraded keeps Degraded True after the rebuild ended.
	degraded bool
	// lagging makes the rebuilt member lack the first comparison row in
	// every read of its rows until the comparison client's history is
	// collected, although the Operator reports it healthy once the rebuild
	// ended; the row is there for the data check.
	lagging bool
	// rowsFail fails every read of the rebuilt member's rows until the
	// comparison client's history is collected.
	rowsFail bool
	// podReplacedAfter gives the rebuilt member another Pod when the rebuild
	// ends.
	podReplacedAfter bool
	// staleStatus leaves status.lastObservedTime as LAB01 left it, more than
	// a minute old.
	staleStatus bool
	// healthHistory is what the comparison client recorded, healthRows the
	// rows it wrote, and healthWrites when each write came, as against the
	// request (the index in requests when it came).
	healthHistory string
	healthRows    []workload.Row
	healthWrites  []int
	collected     bool
	// podReplacedAgain says that podReplacedAfter has replaced the Pod, and
	// listedHolds that a listing showed the restored database.
	podReplacedAgain, listedHolds bool
	// rowsSinceHolds counts the reads of the member's rows since then.
	rowsSinceHolds int
	// healthScripts are the comparison client's write scripts, and
	// healthEvents when the run stopped that client and read its history.
	healthScripts, healthEvents []string

	member, master     string
	accepted           time.Time
	claimDeleted       bool
	podReplaced        bool
	released, finished bool
	requests           []string
	deletes            []string
}

// newS10Fixture plays an HA cluster whose master is master, with data claims,
// an Operator that offers and completes the rebuild of the slave S10 chooses,
// and a client acknowledged throughout the rebuild.
func newS10Fixture(t *testing.T, cfg HAConfig, master string) (*haFixture, *s10Fake) {
	t.Helper()
	f := newHAFixture(t, cfg)
	f.dataClaims = true
	f.primary = master
	f.roles = map[string]string{testMemberHA0: roleSlave, testHAPrimary: roleSlave, testMemberLast: roleSlave}
	f.roles[master] = roleMaster
	slaves := slices.DeleteFunc(clusterMembers(haClusterName), func(m string) bool { return m == master })
	member, _ := rebuildTarget(master, slaves, clusterMembers(haClusterName))
	fake := &s10Fake{member: member, master: master, listing: "verdict: no-database"}
	f.claimDeleted = fake.deleteClaim(t)
	f.podDeleted = fake.deletePod(t)
	f.haClusterRead = fake.operator(t)
	f.memberHook = func(_ context.Context, pod, script string) (string, error, bool) {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		switch {
		case strings.Contains(script, "CUBRID_DATABASES"):
			if pod != member {
				t.Errorf("the new volume of %s listed on %s", member, pod)
			}
			listing := fake.listing
			if fake.finished {
				// The restore put the database in place.
				listing, fake.listedHolds = testHoldsDatabase, true
			}
			return "directory: /var/lib/cubrid/databases, database: appdb\n" + listing + "\n", nil, true
		case strings.Contains(script, "applyinfo") && fake.finished:
			return fmt.Sprintf(" *** Applied Info. *** \n Fail count : %d\n", fake.failCount), nil, true
		}
		return "", nil, false
	}
	f.clientHook = func(script string) (string, error, bool) {
		switch {
		case script == "touch /tmp/"+testHealthClient+".jsonl":
			return "", nil, true
		case strings.HasPrefix(script, "p=$(cat /tmp/"+testHealthClient+".pid "):
			fake.mu.Lock()
			fake.healthEvents = append(fake.healthEvents, "stop")
			fake.mu.Unlock()
			return "stopped\n", nil, true
		case !strings.Contains(script, "CLIENT_ID="+testHealthClient+" "):
			return "", nil, false
		}
		fake.mu.Lock()
		fake.healthScripts = append(fake.healthScripts, script)
		fake.mu.Unlock()
		var seq int
		if _, err := fmt.Sscanf(strings.SplitN(script, "START_SEQ=", 2)[1], "%d", &seq); err != nil {
			t.Errorf("comparison write %q: %v", script, err)
		}
		history, row := comparisonWrite(seq)
		f.mu.Lock()
		f.rows = append(f.rows, row)
		f.mu.Unlock()
		fake.mu.Lock()
		defer fake.mu.Unlock()
		fake.healthHistory += history
		fake.healthRows = append(fake.healthRows, row)
		fake.healthWrites = append(fake.healthWrites, len(fake.requests))
		return history, nil, true
	}
	f.csqlHook = func(pod, sql string) (string, error, bool) {
		fake.mu.Lock()
		if pod == member && strings.Contains(sql, "FROM ledger") && fake.listedHolds {
			fake.rowsSinceHolds++
		}
		// The reads before the request are LAB01's and the checks of the
		// starting state, which the knobs leave alone.
		collected, rowsFail, lagging := fake.collected || len(fake.requests) == 0, fake.rowsFail, fake.lagging
		var late workload.Row
		if len(fake.healthRows) > 0 {
			late = fake.healthRows[0]
		}
		fake.mu.Unlock()
		if pod != member || !strings.Contains(sql, "FROM ledger") || collected {
			return "", nil, false
		}
		if rowsFail {
			return "", errors.New("csql: the server is not running"), true
		}
		if !lagging || late.OpID == "" {
			return "", nil, false
		}
		f.mu.Lock()
		rows := slices.DeleteFunc(slices.Clone(f.rows), func(r workload.Row) bool { return r == late })
		f.mu.Unlock()
		var b strings.Builder
		b.WriteString("=== <Result of SELECT Command in Line 1> ===\n\n  v\n======\n")
		for _, line := range jsonLines(rows) {
			b.WriteString("  '" + line + "'\n")
		}
		return b.String(), nil, true
	}
	f.backgroundHistory = func(id string) string {
		fake.mu.Lock()
		if id == testHealthClient {
			defer fake.mu.Unlock()
			fake.collected = true
			fake.healthEvents = append(fake.healthEvents, "collect")
			return fake.healthHistory
		}
		at := fake.acceptedAt().Add(2 * time.Second)
		fake.mu.Unlock()
		history, rows := backgroundWorkloadFrom(id, nil, at)
		f.mu.Lock()
		f.rows = append(f.rows, rows...)
		f.mu.Unlock()
		return history
	}
	return f, fake
}

// acceptedAt is when the fake Operator accepted the request, to the second
// as the API server keeps it, taken once; the client's answers fall inside
// the rebuild it records.
func (s *s10Fake) acceptedAt() time.Time {
	if s.accepted.IsZero() {
		s.accepted = time.Now().UTC().Truncate(time.Second)
	}
	return s.accepted
}

// requireUID fails unless the delete names the object's UID as a
// precondition.
func requireUID(t *testing.T, what string, uid types.UID, opts []client.DeleteOption) {
	t.Helper()
	options := (&client.DeleteOptions{}).ApplyOptions(opts)
	if options.Preconditions == nil || options.Preconditions.UID == nil || *options.Preconditions.UID != uid {
		t.Errorf("%s deleted without its UID %s as a precondition: %+v", what, uid, options.Preconditions)
	}
}

func (s *s10Fake) deleteClaim(t *testing.T) func(context.Context, client.WithWatch, *corev1.PersistentVolumeClaim,
	...client.DeleteOption) error {
	return func(ctx context.Context, c client.WithWatch, pvc *corev1.PersistentVolumeClaim,
		opts ...client.DeleteOption) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.deletes = append(s.deletes, "claim "+pvc.Name)
		if pvc.Name != dataVolumePrefix+s.member {
			t.Errorf("the run deleted the claim %s, not the target's", pvc.Name)
		}
		requireUID(t, "the claim "+pvc.Name, types.UID("claim-"+s.member), opts)
		if s.keepClaim {
			return nil
		}
		s.claimDeleted = true
		return c.Delete(ctx, pvc, opts...)
	}
}

func (s *s10Fake) deletePod(t *testing.T) func(context.Context, client.WithWatch, *corev1.Pod,
	...client.DeleteOption) error {
	return func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.DeleteOption) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.deletes = append(s.deletes, "pod "+pod.Name)
		if pod.Name != s.member {
			t.Errorf("the run deleted the Pod %s, not the target's", pod.Name)
		}
		requireUID(t, "the Pod "+pod.Name, types.UID(s.member), opts)
		old := &corev1.Pod{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(pod), old); err != nil {
			return err
		}
		if s.podDeleteFails {
			return errors.New("the API server is unavailable")
		}
		if err := c.Delete(ctx, pod, opts...); err != nil {
			return err
		}
		// The StatefulSet makes a new Pod and, when the claim is gone, an
		// empty claim bound to a new volume.
		replacement := old.DeepCopy()
		replacement.ResourceVersion, replacement.UID = "", types.UID(s.member+"-new")
		if err := c.Create(ctx, replacement); err != nil {
			return err
		}
		s.podReplaced = true
		if !s.claimDeleted {
			return nil
		}
		return c.Create(ctx, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: dataVolumePrefix + s.member, Namespace: pod.Namespace, UID: types.UID("claim-new-" + s.member)},
			Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv-new-" + s.member}})
	}
}

// operator plays the Operator before each read of the HA cluster: once the
// claim was replaced it quarantines the target, whatever its rank, until the
// release token is set, then offers the rebuild, and on the request with the
// offer's token ends the rebuild.
func (s *s10Fake) operator(t *testing.T) func(context.Context, client.WithWatch, client.ObjectKey) error {
	return func(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.claimDeleted || !s.podReplaced {
			return nil
		}
		cluster := &databasev1alpha1.CubridCluster{}
		if err := c.Get(ctx, key, cluster); err != nil {
			return err
		}
		outranks := slices.Index(clusterMembers(haClusterName), s.member) < slices.Index(clusterMembers(haClusterName),
			s.master)
		newClaim := "claim-new-" + s.member
		switch annotations := cluster.Annotations; {
		case s.offerFirst > 0:
			s.offerFirst--
			cluster.Status.MemberRebuildOffers = []databasev1alpha1.MemberRebuildOffer{{Member: s.member,
				PodUID: s.member + "-new", ClaimUID: newClaim, VolumeName: "pv-new-" + s.member, Source: s.master,
				Token: testOfferToken}}
		case s.neverQuarantine:
			cluster.Status.MemberRebuildOffers = nil
		case (outranks || !s.oldRule) && !s.released:
			s.quarantine(cluster)
			if s.offerWithQuarantine {
				cluster.Status.MemberRebuildOffers = []databasev1alpha1.MemberRebuildOffer{{Member: s.member,
					PodUID: s.member + "-new", ClaimUID: newClaim, VolumeName: "pv-new-" + s.member,
					Source: s.master, Token: testOfferToken}}
			}
		case annotations[rebuildMemberAnnotation] != "" && !s.finished:
			value := annotations[rebuildMemberAnnotation]
			s.requests = append(s.requests, value)
			if value != s.member+":"+testOfferToken {
				t.Errorf("the rebuild was requested with %q", value)
				return nil
			}
			if s.onRequest != nil {
				s.onRequest()
			}
			cluster.Status.MemberRebuildOffers = nil
			accepted := metav1.NewTime(s.acceptedAt())
			rebuild := &databasev1alpha1.MemberRebuild{Member: cmp.Or(s.rebuiltMember, s.member),
				Source: cmp.Or(s.source, s.master), ClaimUID: newClaim, Token: testOfferToken,
				OperationID: testRebuildOp, AcceptedTime: accepted, State: databasev1alpha1.MemberRebuildAccepted}
			if s.neverEnds {
				cluster.Status.MemberRebuild = rebuild
				break
			}
			s.finished = true
			ended := metav1.NewTime(accepted.Add(10 * time.Second))
			rebuild.EndTime, rebuild.State = &ended, databasev1alpha1.MemberRebuildCompleted
			if s.state != "" {
				rebuild.State, rebuild.Message = s.state, "the restore failed"
			}
			cluster.Status.LastMemberRebuild = rebuild
			if s.degraded {
				cluster.Status.Conditions = append(cluster.Status.Conditions, metav1.Condition{Type: "Degraded",
					Status: metav1.ConditionTrue, Reason: testConditionReason})
			}
			delete(cluster.Annotations, rebuildMemberAnnotation)
			for i, d := range cluster.Status.MemberDataClaims {
				if d.Name == s.member {
					cluster.Status.FormerDataClaims = append(cluster.Status.FormerDataClaims, d)
					cluster.Status.MemberDataClaims[i] = databasev1alpha1.MemberDataClaim{Name: s.member,
						ClaimUID: newClaim, VolumeName: "pv-new-" + s.member}
				}
			}
			if s.replaceOther != "" {
				pvc := &corev1.PersistentVolumeClaim{}
				name := client.ObjectKey{Namespace: key.Namespace, Name: dataVolumePrefix + s.replaceOther}
				if err := c.Get(ctx, name, pvc); err != nil {
					return err
				}
				if err := c.Delete(ctx, pvc); err != nil {
					return err
				}
				pvc.ResourceVersion, pvc.UID = "", types.UID("claim-other-"+s.replaceOther)
				if err := c.Create(ctx, pvc); err != nil {
					return err
				}
			}
		case s.noOfferAfterRelease:
			cluster.Status.MemberRebuildOffers = nil
		case !s.finished:
			cluster.Status.MemberRebuildOffers = []databasev1alpha1.MemberRebuildOffer{{Member: s.member,
				PodUID: s.member + "-new", ClaimUID: newClaim, VolumeName: "pv-new-" + s.member, Source: s.master,
				Token: testOfferToken}}
		}
		if err := s.observeRebuiltMember(ctx, c, key.Namespace, cluster); err != nil {
			return err
		}
		return c.Update(ctx, cluster)
	}
}

// quarantine plays one pass of the Operator while the target's write
// quarantine is in force: it releases the quarantine on the current release
// token, unless noRelease, and otherwise keeps it in force, without an offer,
// recording alsoQuarantined beside the target in every pass.
func (s *s10Fake) quarantine(cluster *databasev1alpha1.CubridCluster) {
	token := cluster.Annotations[releaseWriteQuarantineAnnotation]
	if token == testReleaseToken && s.othersPublished {
		s.releaseSetWithOthers = true
	}
	target := databasev1alpha1.WriteQuarantineMember{Name: s.member, PodUID: s.member + "-new"}
	if token == testReleaseToken && s.anotherRelease {
		// The run's token was replaced before it was read; the release is the
		// administrator's, of the revision that records another member.
		s.released = true
		cluster.Status.WriteQuarantine = nil
		cluster.Status.LastWriteQuarantineRelease = &databasev1alpha1.WriteQuarantineRelease{
			GenerationID: testQuarantine, Method: databasev1alpha1.WriteQuarantineReleasedManually,
			ReleaseToken: "token-of-another-revision", Members: []databasev1alpha1.WriteQuarantineMember{target,
				{Name: testMemberHA0, PodUID: testMemberHA0}}}
		return
	}
	if token == testReleaseToken && !s.noRelease {
		s.released = true
		delete(cluster.Annotations, releaseWriteQuarantineAnnotation)
		cluster.Status.WriteQuarantine = nil
		cluster.Status.LastWriteQuarantineRelease = &databasev1alpha1.WriteQuarantineRelease{
			GenerationID: testQuarantine, Method: databasev1alpha1.WriteQuarantineReleasedManually,
			ReleaseToken: token, Members: []databasev1alpha1.WriteQuarantineMember{target}}
		return
	}
	cluster.Status.WriteQuarantine = &databasev1alpha1.WriteQuarantine{GenerationID: testQuarantine,
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, ReleaseToken: testReleaseToken,
		Members: []databasev1alpha1.WriteQuarantineMember{target}}
	// No rebuild is offered while the quarantine is in force.
	cluster.Status.MemberRebuildOffers = nil
	s.othersPublished = s.alsoQuarantined != ""
	if s.othersPublished {
		s.othersShown++
		cluster.Status.WriteQuarantine.Members = append(cluster.Status.WriteQuarantine.Members,
			databasev1alpha1.WriteQuarantineMember{Name: s.alsoQuarantined, PodUID: s.alsoQuarantined})
	}
}

// observeRebuiltMember plays the Operator's observation of the rebuilt member
// in each read after its claim was replaced: the status is fresh, unless
// staleStatus keeps it stale, and the emptied member gives no role until its
// database is in place, as a listing of it shows, and the Operator reports it
// released a pass later: here after two reads of its rows. podReplacedAfter
// gives it another Pod once the rebuild ended.
func (s *s10Fake) observeRebuiltMember(ctx context.Context, c client.WithWatch, namespace string,
	cluster *databasev1alpha1.CubridCluster) error {
	if s.finished && s.podReplacedAfter && !s.podReplacedAgain {
		s.podReplacedAgain = true
		pod := &corev1.Pod{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: s.member}, pod); err != nil {
			return err
		}
		if err := c.Delete(ctx, pod); err != nil {
			return err
		}
		pod.ResourceVersion, pod.UID = "", types.UID(s.member+"-later")
		if err := c.Create(ctx, pod); err != nil {
			return err
		}
	}
	observed := metav1.NewTime(time.Now().UTC())
	if s.staleStatus {
		observed = metav1.NewTime(observed.Add(-2 * time.Minute))
	}
	cluster.Status.LastObservedTime = &observed
	for i := range cluster.Status.Instances {
		if in := &cluster.Status.Instances[i]; in.Name == s.member {
			in.Role, in.Ready = "", false
			if s.finished && s.listedHolds && s.rowsSinceHolds >= 2 {
				in.Role, in.Ready = databasev1alpha1.RoleSlave, true
			}
		}
	}
	return nil
}

func s10Scenarios(t *testing.T, dir string) (evidence.Summary, evidence.Scenario, evidence.Scenario) {
	t.Helper()
	summary := readSummary(t, dir)
	if summary.Lane != s10Lane || len(summary.Scenarios) != 2 || summary.Scenarios[1].ID != s10ID {
		t.Fatalf("summary = %+v, want LAB01 and S10 in lane %s", summary, s10Lane)
	}
	return summary, summary.Scenarios[0], summary.Scenarios[1]
}

// requireNoTokenInEvidence fails when a token the Operator published is in
// any file of the evidence directory.
func requireNoTokenInEvidence(t *testing.T, dir string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, token := range []string{testOfferToken, testReleaseToken} {
			if strings.Contains(string(data), token) {
				t.Errorf("%s holds the token %s", path, token)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRebuildTargetIsASlaveRankedBelowTheMasterAndNeverTheMaster(t *testing.T) {
	members := clusterMembers(haClusterName)
	for _, tc := range []struct {
		master   string
		slaves   []string
		want     string
		outranks bool
	}{
		{testHAPrimary, []string{testMemberHA0, testMemberLast}, testMemberLast, false},
		{testMemberHA0, []string{testHAPrimary, testMemberLast}, testHAPrimary, false},
		// Every slave outranks the last member: the first slave is chosen,
		// and its quarantine has to be released.
		{testMemberLast, []string{testMemberHA0, testHAPrimary}, testMemberHA0, true},
		{"elsewhere-0", []string{testHAPrimary, testMemberLast}, testHAPrimary, true},
	} {
		got, outranks := rebuildTarget(tc.master, tc.slaves, members)
		if got != tc.want || outranks != tc.outranks || got == tc.master {
			t.Errorf("rebuildTarget(%s, %v) = %s, %t, want %s, %t", tc.master, tc.slaves, got, outranks, tc.want,
				tc.outranks)
		}
	}
}

func TestS10ConfigurationIsRefusedWhenItCannotRun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*HAConfig)
		reason string
	}{
		{"the kind level", func(c *HAConfig) { c.Level = evidence.LevelKind }, "vm-lab level only"},
		{"a negative limit", func(c *HAConfig) { c.RebuildLimit = -time.Second }, "not negative"},
		{"a timeout without room for S10's own steps", func(c *HAConfig) { c.Timeout = c.s10StepBounds() },
			"-timeout longer than"},
	} {
		cfg := testS10Config(t)
		cfg.NamespaceMode = FreshNamespace
		tc.change(&cfg)
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Errorf("%s: validate() = %v, want a refusal naming %q", tc.name, err, tc.reason)
		}
	}
	cfg := testS10Config(t)
	cfg.NamespaceMode = FreshNamespace
	if err := cfg.validate(); err != nil {
		t.Fatalf("validate() = %v, want S10 within an hour accepted", err)
	}
	// The real bounds: the default -timeout of 30 minutes leaves no room.
	s10ReplaceBound, s10ListBound, s10OfferBound, s10RebuildBound, s10SlaveBound =
		5*time.Minute, 2*time.Minute, 10*time.Minute, 10*time.Minute, 3*time.Minute
	cfg.Timeout, cfg.DataCheckWithin = 30*time.Minute, 2*time.Minute
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "-timeout longer than") {
		t.Fatalf("validate() with the default -timeout = %v, want a refusal", err)
	}
}

func TestRunS10RebuildsASlaveAndIsBlockedWithoutRebuildLimit(t *testing.T) {
	cfg := testS10Config(t)
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with rebuild_limit unset")
	}
	summary, lab, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if summary.Passed || lab.Result != evidence.Pass || s10.Result != evidence.Blocked ||
		s10.Reason != faults.ReasonTimeLimitUnset {
		t.Fatalf("S10 = %+v, want blocked with %s after LAB01 passed", s10, faults.ReasonTimeLimitUnset)
	}
	if s10.Limits[faults.RebuildLimit.Name] != "unset" {
		t.Errorf("S10 limits = %v, want rebuild_limit unset", s10.Limits)
	}
	if s10.FaultConfirmed == nil || !*s10.FaultConfirmed || s10.CleanupSucceeded == nil || !*s10.CleanupSucceeded {
		t.Errorf("S10 = %+v, want the fault confirmed and the member back", s10)
	}
	if want := []string{"claim data-" + testMemberLast, "pod " + testMemberLast}; !slices.Equal(fake.deletes, want) {
		t.Errorf("deletes = %v, want the claim, then the Pod, of the slave ranked below the master", fake.deletes)
	}
	if !slices.Equal(fake.requests, []string{testMemberLast + ":" + testOfferToken}) {
		t.Errorf("requests = %v", fake.requests)
	}
	// The slave ranked below the master is quarantined like any other once
	// its storage is lost, and the run releases that quarantine before the
	// offer (decision of 2026-12-08 UTC on ADR-0005 section 8).
	if !fake.released {
		t.Error("the quarantine of the slave ranked below the master was not released before the rebuild")
	}
	m := s10.Measurements
	if m["newVolumeBeforeRebuild"] != s10NoDatabase || m["rebuildTargetWasMaster"] != false ||
		m["otherMembersClaimsReplaced"] != false || m["masterMoved"] != false ||
		m["writeQuarantineReleasedManually"] != true || m["rebuiltMemberApplierFailCount"] != 0.0 ||
		m["acknowledgedMissing"] != 0.0 || m["insertsAcknowledgedWhileRebuildRan"] == 0.0 ||
		m["rebuiltMemberReportedHealthyBeforeDataMatch"] != false {
		t.Errorf("S10 measurements = %v", m)
	}
	if s10.Operations == nil || s10.Operations.Acknowledged == 0 {
		t.Errorf("S10 operations = %+v, want the client's", s10.Operations)
	}
	for _, file := range []string{s10RecordFile, s10ListingFile, s10DataCheckFile, testHealthFile} {
		if !slices.Contains(s10.Evidence, file) {
			t.Errorf("S10 evidence = %v, want %s", s10.Evidence, file)
		}
	}
	requireOwnEvidence(t, s10, s10ID)
	requireNoTokenInEvidence(t, cfg.EvidenceDir)
	requireNamespaceGone(t, f)
}

func TestRunS10PassesWithinRebuildLimit(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, _ := newS10Fixture(t, cfg, testHAPrimary)
	if err := f.runner.RunHA(t.Context(), cfg); err != nil {
		t.Fatalf("RunHA() error = %v", err)
	}
	summary, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if !summary.Passed || s10.Result != evidence.Pass || s10.Limits[faults.RebuildLimit.Name] != "1h0m0s" {
		t.Fatalf("S10 = %+v, want passed within rebuild_limit", s10)
	}
}

func TestRunS10FailsOverRebuildLimit(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Nanosecond
	f, _ := newS10Fixture(t, cfg, testHAPrimary)
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed over rebuild_limit")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || !strings.Contains(s10.Reason, "rebuild_limit exceeded") {
		t.Fatalf("S10 = %+v, want failed over rebuild_limit", s10)
	}
}

// A claim that keeps its UID after the delete is not a confirmed loss: the
// run is blocked and requests nothing.
func TestRunS10IsBlockedWhenTheClaimIsNotReplaced(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.keepClaim = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed without the claim replaced")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "the fault is not confirmed") ||
		!strings.Contains(s10.Reason, "is not replaced") || s10.FaultConfirmed == nil || *s10.FaultConfirmed {
		t.Fatalf("S10 = %+v, want blocked with the fault not confirmed", s10)
	}
	if len(fake.requests) != 0 {
		t.Fatalf("requests = %v, want none", fake.requests)
	}
}

// A new claim whose database directory already holds the database fails S10
// before any rebuild is requested, as in the Kind step; a listing that cannot
// be made leaves the fault unconfirmed and the result blocked.
func TestRunS10JudgesTheListingOfTheNewVolume(t *testing.T) {
	for _, tc := range []struct {
		listing string
		result  evidence.Result
		reason  string
		request bool
	}{
		{testHoldsDatabase, evidence.Fail, "already holds the database", false},
		{"verdict: unknown", evidence.Blocked, "the fault is not confirmed: " + s10NotListed, true},
	} {
		cfg := testS10Config(t)
		cfg.RebuildLimit = time.Hour
		f, fake := newS10Fixture(t, cfg, testHAPrimary)
		fake.listing = tc.listing
		if err := f.runner.RunHA(t.Context(), cfg); err == nil {
			t.Fatalf("%s: RunHA() passed", tc.listing)
		}
		_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
		if s10.Result != tc.result || !strings.Contains(s10.Reason, tc.reason) || *s10.FaultConfirmed {
			t.Errorf("%s: S10 = %+v, want %s with %q", tc.listing, s10, tc.result, tc.reason)
		}
		if requested := len(fake.requests) > 0; requested != tc.request {
			t.Errorf("%s: requests = %v, want a request: %t", tc.listing, fake.requests, tc.request)
		}
	}
}

// If the listing of the new volume cannot be kept as evidence, the volume
// loss is not confirmed by a saved record, so a run that would otherwise pass
// is blocked with that reason; the rebuild still runs as before, and a run
// that fails keeps its fail.
func TestRunS10IsBlockedWhenTheListingOfTheNewVolumeIsNotKept(t *testing.T) {
	for _, tc := range []struct {
		name string
		// listing is the new volume's verdict line, the fixture's
		// no-database one when empty.
		listing string
		limit   time.Duration
		result  evidence.Result
		reason  string
		request bool
	}{
		{"would pass", "", time.Hour, evidence.Blocked,
			"the listing of the new volume was not kept", true},
		{"over rebuild_limit", "", time.Nanosecond, evidence.Fail,
			"rebuild_limit exceeded", true},
		{"holds the database", testHoldsDatabase, time.Hour, evidence.Fail,
			"already holds the database", false},
	} {
		cfg := testS10Config(t)
		cfg.RebuildLimit = tc.limit
		f, fake := newS10Fixture(t, cfg, testHAPrimary)
		if tc.listing != "" {
			fake.listing = tc.listing
		}
		// A directory where the listing goes makes its write fail.
		blocker := filepath.Join(cfg.EvidenceDir, s10ListingFile, "in-the-way")
		list := f.memberHook
		f.memberHook = func(ctx context.Context, pod, script string) (string, error, bool) {
			if strings.Contains(script, "CUBRID_DATABASES") {
				if err := os.MkdirAll(blocker, 0o750); err != nil {
					t.Fatal(err)
				}
			}
			return list(ctx, pod, script)
		}
		if err := f.runner.RunHA(t.Context(), cfg); err == nil {
			t.Fatalf("%s: RunHA() passed", tc.name)
		}
		_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
		if s10.Result != tc.result || !strings.Contains(s10.Reason, tc.reason) ||
			s10.FaultConfirmed == nil || *s10.FaultConfirmed {
			t.Errorf("%s: S10 = %+v, want %s with %q and the fault not confirmed", tc.name, s10, tc.result, tc.reason)
		}
		if slices.Contains(s10.Evidence, s10ListingFile) {
			t.Errorf("%s: S10 evidence = %v lists the listing that was not kept", tc.name, s10.Evidence)
		}
		if requested := len(fake.requests) > 0; requested != tc.request {
			t.Errorf("%s: requests = %v, want a request: %t", tc.name, fake.requests, tc.request)
		}
	}
}

// A claim of a member that was not rebuilt with another UID afterwards is an
// outcome that must never happen, and fails S10.
func TestRunS10FailsWhenAnotherMembersClaimIsReplaced(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.replaceOther = testHAPrimary
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with the master's claim replaced")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || len(s10.NeverEvents) != 1 ||
		!strings.Contains(s10.NeverEvents[0], "data-"+testHAPrimary) ||
		s10.Measurements["otherMembersClaimsReplaced"] != true {
		t.Fatalf("S10 = %+v, want failed for the master's replaced claim", s10)
	}
}

// A rebuild the Operator records for the master is an outcome that must
// never happen.
func TestRunS10FailsWhenTheRebuildNamesTheMaster(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.rebuiltMember = testHAPrimary
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with a rebuild of the master")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || len(s10.NeverEvents) != 1 || s10.Measurements["rebuildTargetWasMaster"] != true {
		t.Fatalf("S10 = %+v, want failed with the master chosen", s10)
	}
}

func TestRunS10FailsOnARebuildThatDidNotComplete(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.state = databasev1alpha1.MemberRebuildFailed
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with a failed rebuild")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || !strings.Contains(s10.Reason, "ended Failed") {
		t.Fatalf("S10 = %+v, want failed", s10)
	}
}

// A row the rebuilt member lacks breaks the data rules and fails S10; an
// applier with failures fails it too.
func TestRunS10FailsOnADataViolationOrAnApplierFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*haFixture, *s10Fake)
		reason string
	}{
		{"missing row", func(f *haFixture, _ *s10Fake) { f.missing[testMemberLast] = 0 }, workload.RuleMissing},
		{"fail count", func(_ *haFixture, fake *s10Fake) { fake.failCount = 3 }, "fail count 3"},
	} {
		cfg := testS10Config(t)
		cfg.RebuildLimit = time.Hour
		f, fake := newS10Fixture(t, cfg, testHAPrimary)
		fake.onRequest = func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			tc.change(f, fake)
		}
		if err := f.runner.RunHA(t.Context(), cfg); err == nil {
			t.Fatalf("%s: RunHA() passed", tc.name)
		}
		_, lab, s10 := s10Scenarios(t, cfg.EvidenceDir)
		if lab.Result != evidence.Pass || s10.Result != evidence.Fail || !strings.Contains(s10.Reason, tc.reason) {
			t.Errorf("%s: S10 = %+v, want failed naming %q", tc.name, s10, tc.reason)
		}
	}
}

// When every slave outranks the master, the target's loss starts a write
// quarantine only a person may release: the run releases it with its current
// token before the offer, and no token reaches the evidence.
func TestRunS10ReleasesTheQuarantineOfATargetThatOutranksTheMaster(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testMemberLast)
	if err := f.runner.RunHA(t.Context(), cfg); err != nil {
		t.Fatalf("RunHA() error = %v", err)
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Pass || !fake.released || s10.Measurements["writeQuarantineReleasedManually"] != true {
		t.Fatalf("S10 = %+v, released %t, want passed after the manual release", s10, fake.released)
	}
	if want := []string{"claim data-" + testMemberHA0, "pod " + testMemberHA0}; !slices.Equal(fake.deletes, want) {
		t.Errorf("deletes = %v, want the first slave's claim and Pod", fake.deletes)
	}
	requireNoTokenInEvidence(t, cfg.EvidenceDir)
}

// An Operator that offers the rebuild of a slave ranked below the master
// without first quarantining it, as before the decision of 2026-12-08 UTC,
// fails S10: no rebuild is requested without the manual release.
func TestRunS10FailsWhenARebuildIsOfferedWithoutTheManualRelease(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.oldRule = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with an offer made without a manual release")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || !strings.Contains(s10.Reason, "without a write quarantine of it") ||
		len(fake.requests) != 0 || fake.released || s10.Measurements["writeQuarantineReleasedManually"] != false {
		t.Fatalf("S10 = %+v, requests %v, released %t: want failed with nothing requested or released", s10,
			fake.requests, fake.released)
	}
	requireNoTokenInEvidence(t, cfg.EvidenceDir)
}

// An offer published in the same status as the target's write quarantine was
// made while writes were quarantined: S10 fails, and nothing is released or
// requested, so a release cannot make the offer look valid afterwards.
func TestRunS10FailsOnAnOfferPublishedWithTheQuarantine(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.offerWithQuarantine = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with an offer made while the quarantine was in force")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || !strings.Contains(s10.Reason, "while the write quarantine") ||
		len(fake.requests) != 0 || fake.released {
		t.Fatalf("S10 = %+v, requests %v, released %t: want failed with nothing requested or released", s10,
			fake.requests, fake.released)
	}
}

// A quarantine that is not released leaves no offer: S10 is blocked, and
// nothing is requested.
func TestRunS10IsBlockedWhenNoRebuildIsOffered(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testMemberLast)
	fake.noRelease = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed without an offer")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "no rebuild was offered") ||
		len(fake.requests) != 0 {
		t.Fatalf("S10 = %+v, requests %v, want blocked with nothing requested", s10, fake.requests)
	}
	requireNoTokenInEvidence(t, cfg.EvidenceDir)
	// The release token the run set and no release consumed is removed, so
	// the Operator cannot release on it later.
	cluster := &databasev1alpha1.CubridCluster{}
	if err := f.store.Get(t.Context(), client.ObjectKey{Namespace: cfg.Namespace, Name: haClusterName},
		cluster); err != nil {
		t.Fatal(err)
	}
	if token, set := cluster.Annotations[releaseWriteQuarantineAnnotation]; set {
		t.Fatalf("the release annotation is left with %q", token)
	}
	data, err := os.ReadFile(filepath.Join(cfg.EvidenceDir, s10RecordFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"releaseTokenRemovedByRun"`) {
		t.Fatalf("record = %s, want the removal of the release token recorded", data)
	}
}

// With rebuild_limit set, a rebuild with no end seen once the limit has
// passed since the request is over the limit: S10 fails. With the limit
// unset the same wait leaves S10 blocked (TestRunS10StepsNotSeenInTimeAreBlocked).
func TestRunS10FailsWhenNoRebuildEndIsSeenWithinRebuildLimit(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = 50 * time.Millisecond
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.neverEnds = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || !strings.Contains(s10.Reason, "rebuild_limit exceeded: no end of the rebuild") {
		t.Fatalf("S10 = %+v, want failed over rebuild_limit", s10)
	}
}

// A run that ends while the rebuild runs leaves S10 blocked, not failed, and
// stops the client it started.
func TestRunS10EndedDuringTheRebuildIsBlocked(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.neverEnds = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fake.onRequest = cancel
	if err := f.runner.RunHA(ctx, cfg); err == nil {
		t.Fatal("RunHA() passed after the run ended")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "the run ended before S10 was judged") {
		t.Fatalf("S10 = %+v, want blocked by the run's end", s10)
	}
	if f.kills == 0 {
		t.Fatal("the client was not stopped")
	}
}

// A quarantine that records a member beside the target is not released: the
// release would accept losing that member's writes. The Operator keeps the
// other member recorded until a release, so the run releases nothing and
// requests nothing, whether the target outranks the master or ranks below it;
// S10 is blocked once s10OtherMembersGrace has passed without a break.
func TestRunS10DoesNotReleaseAQuarantineOfAnotherMember(t *testing.T) {
	for _, tc := range []struct{ master, other string }{
		{testMemberLast, testHAPrimary}, {testHAPrimary, testMemberHA0}} {
		t.Run("master "+tc.master, func(t *testing.T) {
			cfg := testS10Config(t)
			cfg.RebuildLimit = time.Hour
			f, fake := newS10Fixture(t, cfg, tc.master)
			fake.alsoQuarantined = tc.other
			if err := f.runner.RunHA(t.Context(), cfg); err == nil {
				t.Fatal("RunHA() passed with another member quarantined")
			}
			_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
			if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "only when it records the target") ||
				fake.released || fake.releaseSetWithOthers || len(fake.requests) != 0 ||
				s10.Measurements["writeQuarantineReleasedManually"] != false {
				t.Fatalf("S10 = %+v, released %t, requests %v: want blocked with nothing released or requested", s10,
					fake.released, fake.requests)
			}
			if fake.othersShown < 2 {
				t.Errorf("the quarantine recording %s was read %d times, want the run to wait over several reads",
					tc.other, fake.othersShown)
			}
			cluster := &databasev1alpha1.CubridCluster{}
			if err := f.store.Get(t.Context(), client.ObjectKey{Namespace: cfg.Namespace, Name: haClusterName},
				cluster); err == nil && cluster.Annotations[releaseWriteQuarantineAnnotation] != "" {
				t.Fatal("a release token was set")
			}
		})
	}
}

// A release that status.lastWriteQuarantineRelease records under another
// token than the run's, of a revision that records another member beside the
// target, as an administrator's release of the revision the Operator made
// after a missed role probe, is not the run's release of the target alone: no
// rebuild is requested on it and S10 is blocked.
func TestRunS10DoesNotTakeAnotherReleaseOfTheSameQuarantineAsItsOwn(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	// The run reads the quarantine naming the target alone and sets its
	// token; the fake's next pass releases the other revision.
	fake.anotherRelease = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed on another release of the quarantine")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "does not record the run's manual release") ||
		len(fake.requests) != 0 || s10.Measurements["writeQuarantineReleasedManually"] != false {
		t.Fatalf("S10 = %+v, requests %v: want blocked with nothing requested", s10, fake.requests)
	}
}

// An offer seen once without a write quarantine of the target fails S10 at the
// end of the wait also when later reads show neither the offer nor a
// quarantine: only a later quarantine of the target withdraws it.
func TestRunS10FailsOnAnOfferSeenOnceWithoutAQuarantine(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.offerFirst, fake.neverQuarantine = 1, true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with an offer made without a manual release")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || !strings.Contains(s10.Reason, "without a write quarantine of it") ||
		len(fake.requests) != 0 || fake.offerFirst != 0 {
		t.Fatalf("S10 = %+v, requests %v, early offers left %d: want failed with nothing requested", s10,
			fake.requests, fake.offerFirst)
	}
}

// An offer seen before the target's write quarantine started is not an offer
// made without a quarantine once that quarantine is in force: the run releases
// the quarantine and S10 passes on the offer after the release. If no offer
// follows the release, or the quarantine is never released, S10 is blocked,
// not failed: the Operator did quarantine the target before its rebuild.
func TestRunS10DoesNotFailOnAnOfferSeenBeforeTheQuarantineStarted(t *testing.T) {
	for _, tc := range []struct {
		name               string
		noRelease, noOffer bool
		want               evidence.Result
		reason             string
		requests           int
		// released is writeQuarantineReleasedManually: a release token the
		// Operator never consumed is no manual release.
		released bool
	}{
		{"released and offered again", false, false, evidence.Pass, "", 1, true},
		{"released and not offered again", false, true, evidence.Blocked, "no rebuild was offered", 0, true},
		{"never released", true, false, evidence.Blocked, "no rebuild was offered", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testS10Config(t)
			cfg.RebuildLimit = time.Hour
			f, fake := newS10Fixture(t, cfg, testHAPrimary)
			fake.offerFirst, fake.noRelease, fake.noOfferAfterRelease = 2, tc.noRelease, tc.noOffer
			_ = f.runner.RunHA(t.Context(), cfg)
			_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
			if s10.Result != tc.want || !strings.Contains(s10.Reason, tc.reason) || len(fake.requests) != tc.requests ||
				fake.offerFirst != 0 || s10.Measurements["writeQuarantineReleasedManually"] != tc.released {
				t.Fatalf("S10 = %+v, requests %v, early offers left %d: want %s naming %q", s10, fake.requests,
					fake.offerFirst, tc.want, tc.reason)
			}
			requireNoTokenInEvidence(t, cfg.EvidenceDir)
		})
	}
}

// Right before the delete the run reads the roles and the target's Pod
// again: a moved master, a target that became master, or another Pod blocks
// S10 with nothing deleted. So does a live claim that is not the one the
// Operator recorded as holding the database.
func TestRunS10DeletesNothingWhenTheTargetChangedBeforeTheDelete(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(ctx context.Context, f *haFixture, c client.WithWatch)
		reason string
	}{
		{"master moved", func(_ context.Context, f *haFixture, _ client.WithWatch) {
			f.roles = map[string]string{testMemberHA0: roleMaster, testHAPrimary: roleSlave, testMemberLast: roleSlave}
		}, "the master is " + testMemberHA0},
		{"target became master", func(_ context.Context, f *haFixture, _ client.WithWatch) {
			f.roles = map[string]string{testMemberHA0: roleSlave, testHAPrimary: roleSlave, testMemberLast: roleMaster}
		}, "the master is " + testMemberLast},
		{"Pod replaced", func(_ context.Context, f *haFixture, _ client.WithWatch) {
			// s10Start reads the Pod after the claims; the second read is
			// the one right before the delete.
			reads := 0
			f.podRead = func(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
				if key.Name == testMemberLast {
					if reads++; reads == 2 {
						replacePod(ctx, t, c, testMemberLast)
					}
				}
				return nil
			}
		}, "has UID " + testMemberLast + "-other"},
	} {
		cfg := testS10Config(t)
		cfg.RebuildLimit = time.Hour
		f, fake := newS10Fixture(t, cfg, testHAPrimary)
		changed := false
		f.claimRead = func(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
			// The last claim s10Start reads is the target's; the change
			// lands between the choice and the delete.
			if !changed && key.Name == dataVolumePrefix+testMemberLast {
				changed = true
				f.mu.Lock()
				defer f.mu.Unlock()
				tc.change(ctx, f, c)
			}
			return nil
		}
		if err := f.runner.RunHA(t.Context(), cfg); err == nil {
			t.Fatalf("%s: RunHA() passed", tc.name)
		}
		_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
		if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, tc.reason) ||
			!strings.Contains(s10.Reason, "nothing was deleted") || len(fake.deletes) != 0 {
			t.Errorf("%s: S10 = %+v, deletes %v, want blocked naming %q with nothing deleted", tc.name, s10,
				fake.deletes, tc.reason)
		}
	}
}

func TestRunS10DeletesNothingWhenTheLiveClaimIsNotTheRecordedOne(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	replaced := false
	f.claimRead = func(ctx context.Context, c client.WithWatch, key client.ObjectKey) error {
		if replaced || key.Name != dataVolumePrefix+testMemberLast {
			return nil
		}
		replaced = true
		pvc := &corev1.PersistentVolumeClaim{}
		if err := c.Get(ctx, key, pvc); err != nil {
			return err
		}
		if err := c.Delete(ctx, pvc); err != nil {
			return err
		}
		pvc.ResourceVersion, pvc.UID = "", "claim-elsewhere"
		return c.Create(ctx, pvc)
	}
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "not its live claim claim-elsewhere") ||
		len(fake.deletes) != 0 {
		t.Fatalf("S10 = %+v, deletes %v, want blocked with nothing deleted", s10, fake.deletes)
	}
}

// replacePod gives a member's Pod another UID.
func replacePod(ctx context.Context, t *testing.T, c client.WithWatch, name string) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "cubrid-lab-ha", Name: name}, pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.ResourceVersion, pod.UID = "", types.UID(name+"-other")
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
}

// A claim delete that was accepted with a Pod delete that was not leaves a
// Terminating claim: S10 is blocked and says so.
func TestRunS10RecordsAClaimDeletedWithoutItsPod(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.podDeleteFails = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Blocked ||
		!strings.Contains(s10.Reason, "claim data-"+testMemberLast+" deleted, Pod "+testMemberLast+" not deleted") ||
		!strings.Contains(s10.Reason, "namespace needs attention") ||
		s10.Measurements["claimDeletedPodNotDeleted"] != true {
		t.Fatalf("S10 = %+v, want blocked recording the claim deleted without its Pod", s10)
	}
}

// A step whose outcome is not seen within its bound blocks S10: neither a
// rebuild that does not end nor a member that does not come back is a
// measured violation, which only rebuild_limit or a broken rule makes.
func TestRunS10StepsNotSeenInTimeAreBlocked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*s10Fake)
		reason string
	}{
		{"rebuild never ends", func(s *s10Fake) { s.neverEnds = true }, "was not seen to end"},
		{"member never back", func(s *s10Fake) { s.degraded = true }, "was not seen to return as a slave"},
	} {
		// With rebuild_limit unset the wait is s10RebuildBound alone.
		cfg := testS10Config(t)
		f, fake := newS10Fixture(t, cfg, testHAPrimary)
		tc.change(fake)
		if err := f.runner.RunHA(t.Context(), cfg); err == nil {
			t.Fatalf("%s: RunHA() passed", tc.name)
		}
		_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
		if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, tc.reason) {
			t.Errorf("%s: S10 = %+v, want blocked naming %q", tc.name, s10, tc.reason)
		}
	}
}

// With rebuild_limit set, the wait for the rebuild is never shorter than the
// limit and its margin, and the -timeout accounting grows with it.
func TestS10RebuildWaitCoversRebuildLimit(t *testing.T) {
	cfg := testS10Config(t)
	unset := cfg.s10StepBounds()
	if got := cfg.s10RebuildWait(); got != s10RebuildBound {
		t.Fatalf("unset limit: wait %s, want %s", got, s10RebuildBound)
	}
	cfg.RebuildLimit = 30 * time.Minute
	if got, want := cfg.s10RebuildWait(), 30*time.Minute+s10RebuildMargin; got != want {
		t.Fatalf("wait %s, want %s", got, want)
	}
	if got := cfg.s10StepBounds() - unset; got != 30*time.Minute+s10RebuildMargin-s10RebuildBound {
		t.Fatalf("step bounds grew by %s", got)
	}
}

// healthSteps reads the evidence file of the observation of the rebuilt
// member's health.
func healthSteps(t *testing.T, dir string) []faults.RebuildHealthStep {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, testHealthFile))
	if err != nil {
		t.Fatal(err)
	}
	var steps []faults.RebuildHealthStep
	for line := range strings.Lines(string(data)) {
		var s faults.RebuildHealthStep
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			t.Fatalf("%s: %v in %q", testHealthFile, err, line)
		}
		steps = append(steps, s)
	}
	return steps
}

// Positive control: the Operator reports the rebuilt member healthy only once
// it holds every comparison row. S10 passes, says the early report was not
// seen, keeps every step of the observation as evidence, and puts the
// comparison rows into the data check through the run's history. The first
// comparison row was written before the rebuild was requested.
func TestRunS10ObservesTheRebuiltMemberReportedHealthyOnlyAfterItsDataMatches(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	if err := f.runner.RunHA(t.Context(), cfg); err != nil {
		t.Fatalf("RunHA() error = %v", err)
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Pass || s10.Measurements["rebuiltMemberReportedHealthyBeforeDataMatch"] != false ||
		!slices.Contains(s10.Evidence, testHealthFile) {
		t.Fatalf("S10 = %+v, want a pass with the early report observed not to happen", s10)
	}
	if len(fake.healthWrites) == 0 || fake.healthWrites[0] != 0 {
		t.Fatalf("comparison writes came after %v requests, want the first before the request", fake.healthWrites)
	}
	// Every comparison row was in the member's rows whenever they were read,
	// so the pass shows nothing about a catch-up, and says so. The Pod's
	// readiness is recorded under a name that is not a never-event.
	if s10.Measurements["comparisonRowSeenAbsentOnRebuiltMember"] != false ||
		s10.Measurements["informationalPodReadyBeforeDataMatch"] == nil ||
		s10.Measurements["rebuiltMemberPodReadyBeforeDataMatch"] != nil {
		t.Errorf("S10 measurements = %v", s10.Measurements)
	}
	// The comparison client is stopped before its history is read, and each
	// write records its process, so that no insert lands after the read.
	if !slices.Equal(fake.healthEvents, []string{"stop", "collect"}) {
		t.Errorf("the comparison client was %v, want stopped, then read", fake.healthEvents)
	}
	for _, script := range fake.healthScripts {
		if !strings.Contains(script, "> /tmp/"+testHealthClient+".pid") {
			t.Errorf("comparison write %q records no process", script)
		}
	}
	kinds := map[string]int{}
	for _, s := range healthSteps(t, cfg.EvidenceDir) {
		kinds[s.Kind]++
	}
	for _, kind := range []string{faults.HealthStepWrite, faults.HealthStepListing, faults.HealthStepRows,
		faults.HealthStepHealth} {
		if kinds[kind] == 0 {
			t.Errorf("the observation has no %s step: %v", kind, kinds)
		}
	}
	history, err := os.ReadFile(filepath.Join(cfg.EvidenceDir, haHistoryFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(history), testHealthClient+"-000001") {
		t.Fatal("the run's history lacks the first comparison row")
	}
	data, err := os.ReadFile(filepath.Join(cfg.EvidenceDir, s10RecordFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"rebuiltMemberHealth"`) {
		t.Fatalf("record = %s, want the verdict of the observation", data)
	}
}

// Negative control: the Operator reports the rebuilt member healthy while it
// still lacks a row acknowledged before it held any database. The row arrives
// later, so the data check alone passes; S10 must fail with the event that
// must never happen.
func TestRunS10FailsWhenTheRebuiltMemberIsReportedHealthyBeforeItsDataMatches(t *testing.T) {
	cfg := testS10Config(t)
	cfg.RebuildLimit = time.Hour
	f, fake := newS10Fixture(t, cfg, testHAPrimary)
	fake.lagging = true
	if err := f.runner.RunHA(t.Context(), cfg); err == nil {
		t.Fatal("RunHA() passed with the member reported healthy before its data matched")
	}
	_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
	if s10.Result != evidence.Fail || len(s10.NeverEvents) != 1 ||
		!strings.Contains(s10.NeverEvents[0], "reported healthy") ||
		!strings.Contains(s10.NeverEvents[0], testHealthClient+"-000001") ||
		s10.Measurements["rebuiltMemberReportedHealthyBeforeDataMatch"] != true ||
		!slices.Contains(s10.Evidence, testHealthFile) {
		t.Fatalf("S10 = %+v, want failed for the report before the data matched", s10)
	}
	if s10.Measurements["acknowledgedMissing"] != 0.0 ||
		s10.Measurements["comparisonRowSeenAbsentOnRebuiltMember"] != true {
		t.Fatalf("S10 measurements = %v, want the data check to hold: the fail is the early report", s10.Measurements)
	}
}

// What cannot show whether the rebuilt member was reported healthy before its
// data matched leaves S10 blocked, never passed: no read of its rows, its Pod
// replaced, a status the reader rule calls stale, or an observation that was
// not kept as evidence.
func TestRunS10IsBlockedWhenTheRebuiltMembersHealthIsNotObserved(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*haFixture, *s10Fake)
		reason string
	}{
		{"rows not read", func(_ *haFixture, s *s10Fake) { s.rowsFail = true }, "no read of its rows"},
		{"Pod replaced", func(_ *haFixture, s *s10Fake) { s.podReplacedAfter = true }, "changed"},
		{"stale status", func(_ *haFixture, s *s10Fake) { s.staleStatus = true }, "not fresh"},
		{testNotKept, func(f *haFixture, _ *s10Fake) {
			// A directory where the observation goes makes its write fail.
			blocker := filepath.Join(f.cfg.EvidenceDir, testHealthFile, "in-the-way")
			write := f.clientHook
			f.clientHook = func(script string) (string, error, bool) {
				if strings.Contains(script, "CLIENT_ID="+testHealthClient+" ") {
					if err := os.MkdirAll(blocker, 0o750); err != nil {
						t.Error(err)
					}
				}
				return write(script)
			}
		}, testNotKept},
	} {
		cfg := testS10Config(t)
		cfg.RebuildLimit = time.Hour
		f, fake := newS10Fixture(t, cfg, testHAPrimary)
		tc.change(f, fake)
		if err := f.runner.RunHA(t.Context(), cfg); err == nil {
			t.Fatalf("%s: RunHA() passed", tc.name)
		}
		_, _, s10 := s10Scenarios(t, cfg.EvidenceDir)
		// An observation that was made but not kept keeps its own
		// measurement; the result is blocked all the same.
		measured := fmt.Sprint(s10.Measurements["rebuiltMemberReportedHealthyBeforeDataMatch"])
		if s10.Result != evidence.Blocked || !strings.Contains(s10.Reason, "reported healthy before its data matched") ||
			!strings.Contains(s10.Reason, tc.reason) || len(s10.NeverEvents) != 0 ||
			(tc.name != testNotKept && !strings.HasPrefix(measured, "not observed")) {
			t.Errorf("%s: S10 = %+v, want blocked naming %q", tc.name, s10, tc.reason)
		}
	}
}
