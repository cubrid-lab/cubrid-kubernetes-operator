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

package controller

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/internal/instancemanager"
)

// Rule 2 names every unverified member beside the one active master, whatever
// its rank (ADR-0005, section 8, decided by the maintainer on 2026-12-08 UTC,
// #115, #126). In these tests qc-0 is the active master and the last resolved
// primary, and qc-2, ranked below it, is the member under test. The Instance
// Managers' answers are made up; the engine's behavior is not reproduced.

// lowSlaveObs is qc-0 the active master, qc-1 a slave and qc-2 answering a.
func lowSlaveObs(now time.Time, a RoleObservation) map[string]RoleObservation {
	return map[string]RoleObservation{q0: activeMasterAt(now), q1: slaveAt(now), q2: a}
}

// lowSlaveScenario is a cluster that ran with qc-0 as master and both slaves
// verified.
func lowSlaveScenario(t *testing.T) *quarantineScenario {
	s := newQuarantineScenario(t, q0)
	s.verifiedAll(q1, q2)
	return s
}

// wantUnverifiedQuarantine fails unless d started or holds a
// WriteQuarantinedMemberUnverified quarantine beside qc-0 naming exactly
// members.
func wantUnverifiedQuarantine(t *testing.T, d quarantineDecision, members ...string) {
	t.Helper()
	q := d.Quarantine
	if q == nil || q.Reason != databasev1alpha1.WriteQuarantinedMemberUnverified || q.ObservedMaster != q0 ||
		!slices.Equal(memberNamesOf(q.Members), members) {
		t.Fatalf("quarantine = %+v, want %s beside %s naming %v", q,
			databasev1alpha1.WriteQuarantinedMemberUnverified, q0, members)
	}
}

// A lower-ranked slave whose Pod was deleted with --force is in another Pod
// that the Operator never saw end: no kubelet confirmation covers it, its
// old database process may still run elsewhere, and it starts a quarantine
// as soon as its new Pod gives no usable answer.
func TestQuarantineLowerRankedForcedPodDeletionStartsOne(t *testing.T) {
	s := lowSlaveScenario(t)
	if d := s.pass(testNow, lowSlaveObs(testNow, slaveAt(testNow))); d.Quarantine != nil {
		t.Fatalf("a healthy pass quarantined: %+v", d.Quarantine)
	}
	// The Pod is gone with no confirmed termination; the StatefulSet made a
	// new one.
	s.identities[q2] = memberIdentity{PodUID: "uid-2-forced", Created: testNow}
	now := testNow.Add(unverifiedResyncInterval)
	d := s.pass(now, lowSlaveObs(now, noAnswerAt(now)))
	wantUnverifiedQuarantine(t, d, q2)
	if d.Quarantine.Members[0].PodUID != "uid-2-forced" {
		t.Errorf("recorded Pod %s, want the new Pod uid-2-forced", d.Quarantine.Members[0].PodUID)
	}
}

// confirmLowSlaveEnd records that the kubelet confirmed the end of qc-2's Pod
// uid-2 at ended, and gives qc-2 the next Pod, created after the deletion.
func (s *quarantineScenario) confirmLowSlaveEnd(ended time.Time) {
	s.terminations = append(s.terminations, databasev1alpha1.MemberTermination{
		Name: q2, PodUID: uid2, ConfirmedAt: metav1.NewTime(ended),
		PodCreated:          &metav1.Time{Time: ended.Add(-time.Hour)},
		DeletionRequestedAt: &metav1.Time{Time: ended.Add(-5 * time.Second)}})
	s.identities[q2] = memberIdentity{PodUID: "uid-2-next", Created: ended.Add(time.Second)}
}

// A lower-ranked member whose old Pod's end the kubelet confirmed is covered
// for quarantineStartBound while its next Pod starts, and starts no
// quarantine then. A member on an empty replacement claim, waiting for a
// rebuild, never answers: once the cover ends it is named.
func TestQuarantineLowerRankedMemberAwaitingRebuild(t *testing.T) {
	s := lowSlaveScenario(t)
	s.confirmLowSlaveEnd(testNow)
	for at := testNow.Add(time.Second); at.Sub(testNow) <= quarantineStartBound; at = at.Add(10 * time.Second) {
		if d := s.pass(at, lowSlaveObs(at, noRoleAt(at))); d.Quarantine != nil || !slices.Contains(d.Confirmed, q2) {
			t.Fatalf("%s after the confirmed end: decision = %+v, want no quarantine and %s covered",
				at.Sub(testNow), d, q2)
		}
	}
	past := testNow.Add(quarantineStartBound + time.Second)
	d := s.pass(past, lowSlaveObs(past, noRoleAt(past)))
	wantUnverifiedQuarantine(t, d, q2)
}

// A lower-ranked member that answers once as no active master is pending and
// starts no quarantine; its second answer verifies it (#931).
func TestQuarantineLowerRankedPendingAnswerStartsNone(t *testing.T) {
	s := newQuarantineScenario(t, q0)
	s.verifiedAll(q1)
	d := s.pass(testNow, lowSlaveObs(testNow, slaveAt(testNow)))
	if d.Quarantine != nil || !slices.Equal(d.Pending, []string{q2}) {
		t.Fatalf("decision = %+v, want no quarantine and %s pending", d, q2)
	}
	next := testNow.Add(quarantineVerifyGap + time.Second)
	if d = s.pass(next, lowSlaveObs(next, slaveAt(next))); d.Quarantine != nil || slices.Contains(d.Unverified, q2) {
		t.Fatalf("decision = %+v, want %s verified and no quarantine", d, q2)
	}
}

// A lower-ranked member that answers as an active master beside the master
// starts a rule 1 quarantine, as before the decision.
func TestQuarantineLowerRankedSecondActiveMaster(t *testing.T) {
	s := lowSlaveScenario(t)
	d := s.pass(testNow, lowSlaveObs(testNow, activeMasterAt(testNow)))
	if d.Quarantine == nil || d.Quarantine.Reason != databasev1alpha1.WriteQuarantinedMultipleMasters ||
		!slices.Equal(memberNamesOf(d.Quarantine.Members), []string{q0, q2}) {
		t.Fatalf("quarantine = %+v, want %s naming %s and %s", d.Quarantine,
			databasev1alpha1.WriteQuarantinedMultipleMasters, q0, q2)
	}
}

// lowSlaveExempt is a cluster after a manual release that accepted the
// lower-ranked qc-2 as unverified beside qc-0, the only active master.
func lowSlaveExempt(t *testing.T) *quarantineScenario {
	s := newQuarantineScenario(t, q0)
	s.verifiedAll(q1)
	s.lastRelease = &databasev1alpha1.WriteQuarantineRelease{GenerationID: releaseGeneration,
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, Method: databasev1alpha1.WriteQuarantineReleasedManually,
		ObservedMaster: q0, ObservedMasterPodUID: uid0, ReleaseToken: releaseToken2,
		Members:       []databasev1alpha1.WriteQuarantineMember{{Name: q2, PodUID: uid2}},
		ExemptMembers: []string{q2}}
	return s
}

// A lower-ranked member a manual release accepted stays exempt while it gives
// no answer, as the rebuild of a member needs; once it answers as an active
// master, its exemption ends and rule 1 quarantines.
func TestQuarantineLowerRankedExemptMemberEscalates(t *testing.T) {
	s := lowSlaveExempt(t)
	for i := range 3 {
		now := testNow.Add(time.Duration(i) * unverifiedResyncInterval)
		if d := s.pass(now, lowSlaveObs(now, noAnswerAt(now))); d.Quarantine != nil {
			t.Fatalf("pass %d quarantined the accepted member: %+v", i, d.Quarantine)
		}
	}
	now := testNow.Add(3 * unverifiedResyncInterval)
	d := s.pass(now, lowSlaveObs(now, activeMasterAt(now)))
	if d.Quarantine == nil || d.Quarantine.Reason != databasev1alpha1.WriteQuarantinedMultipleMasters {
		t.Fatalf("quarantine = %+v, want %s", d.Quarantine, databasev1alpha1.WriteQuarantinedMultipleMasters)
	}
	if s.lastRelease != nil && slices.Contains(s.lastRelease.ExemptMembers, q2) {
		t.Errorf("exempt members %v, want %s's exemption ended", s.lastRelease.ExemptMembers, q2)
	}
}

// An exempt lower-ranked member stays exempt for an Operator that accepted the
// release; another process (after a restart or a change of leader) ends the
// exemption, and the member, still unverified, starts a new quarantine.
func TestQuarantineLowerRankedExemptionEndsOnRestart(t *testing.T) {
	s := lowSlaveExempt(t)
	s.exemptionNotOwned = true
	d := s.pass(testNow, lowSlaveObs(testNow, noAnswerAt(testNow)))
	wantUnverifiedQuarantine(t, d, q2)
}

// The first start of an HA cluster: the database exists on qc-0 only, and
// the other members give no role until the HA bootstrap seeded them. Rule 2
// starts a quarantine; it does not wait for a person, and is released
// automatically once both seeded members answer as slaves.
func TestQuarantineDuringSeedingReleasesByItself(t *testing.T) {
	s := newQuarantineScenario(t, q0)
	unseeded := func(now time.Time) map[string]RoleObservation {
		return map[string]RoleObservation{q0: activeMasterAt(now), q1: noRoleAt(now), q2: noRoleAt(now)}
	}
	d := s.pass(testNow, unseeded(testNow))
	wantUnverifiedQuarantine(t, d, q1, q2)
	now := testNow
	for range 20 {
		now = now.Add(unverifiedResyncInterval)
		d = s.pass(now, unseeded(now))
	}
	wantUnverifiedQuarantine(t, d, q1, q2)
	// qc-1 is seeded first, then qc-2.
	for range 3 {
		now = now.Add(unverifiedResyncInterval)
		d = s.pass(now, map[string]RoleObservation{q0: activeMasterAt(now), q1: slaveAt(now), q2: noRoleAt(now)})
		if d.Quarantine == nil {
			t.Fatalf("released while %s is not seeded: %+v", q2, d.Released)
		}
	}
	for range 10 {
		now = now.Add(unverifiedResyncInterval)
		if d = s.pass(now, lowSlaveObs(now, slaveAt(now))); d.Released != nil {
			break
		}
	}
	if d.Released == nil || d.Released.Method != databasev1alpha1.WriteQuarantineReleasedAutomatically {
		t.Fatalf("decision = %+v, want the quarantine released automatically", d)
	}
}

// coverLowTarget records, in the rebuild fixture's status, that the kubelet
// confirmed the end of rb-2's former Pod at ended: rb-2 now runs in its next
// Pod on the empty replacement claim, as the write quarantine step leaves
// status.memberTerminations while rb-2 is covered.
func coverLowTarget(f *rebuildCopyFixture, ended time.Time) {
	f.cluster.Status.MemberTerminations = []databasev1alpha1.MemberTermination{{Name: cpTarget,
		PodUID: "pod-" + cpTarget + "-old", ConfirmedAt: metav1.NewTime(ended), NextPodUID: "pod-" + cpTarget}}
}

// offeredTo reports whether offers hold one for member.
func offeredTo(offers []databasev1alpha1.MemberRebuildOffer, member string) bool {
	return slices.ContainsFunc(offers, func(o databasev1alpha1.MemberRebuildOffer) bool { return o.Member == member })
}

// A lower-ranked slave that rule 2 spares only by the cover after its old
// Pod's confirmed end is not offered a rebuild, its rebuild request is
// refused, and an accepted rebuild whose restore has not started is
// withdrawn: the member on its empty claim gives no role, so a quarantine for
// it starts when the cover ends, and a restore started inside the cover would
// fail then. The person waits for that quarantine, releases it, and requests
// the rebuild (ADR-0005, section 8, "Effect on rebuilding a slave", decided by
// the maintainer on 2026-12-08 UTC, #126). The covered members are the
// records the write quarantine step leaves in status.memberTerminations.
func TestRebuildIsNotOfferedInsideTheConfirmedEndCover(t *testing.T) {
	// The write quarantine: covered inside quarantineStartBound, with its
	// confirmed-end record kept; named after it.
	s := lowSlaveScenario(t)
	s.confirmLowSlaveEnd(testNow)
	for at := testNow.Add(time.Second); at.Sub(testNow) <= quarantineStartBound; at = at.Add(10 * time.Second) {
		d := s.pass(at, lowSlaveObs(at, noRoleAt(at)))
		if d.Quarantine != nil || !slices.ContainsFunc(d.Terminations, func(r databasev1alpha1.MemberTermination) bool {
			return r.Name == q2
		}) {
			t.Fatalf("%s inside the cover: decision = %+v, want no quarantine and %s's confirmed end kept",
				at.Sub(testNow), d, q2)
		}
	}
	past := testNow.Add(quarantineStartBound + time.Second)
	d := s.pass(past, lowSlaveObs(past, noRoleAt(past)))
	wantUnverifiedQuarantine(t, d, q2)

	// A member that rejoins and is verified inside the cover loses its
	// record, so the cover refuses it nothing from then on.
	v := lowSlaveScenario(t)
	v.confirmLowSlaveEnd(testNow)
	first, second := testNow.Add(10*time.Second), testNow.Add(10*time.Second+quarantineVerifyGap+time.Second)
	v.pass(first, lowSlaveObs(first, slaveAt(first)))
	if d := v.pass(second, lowSlaveObs(second, slaveAt(second))); d.Quarantine != nil || len(d.Terminations) != 0 {
		t.Fatalf("decision = %+v, want %s verified with no confirmed-end record kept", d, q2)
	}

	// Inside the cover no quarantine is in force, yet no rebuild is offered.
	f := newRebuildCopyFixture(t)
	f.cluster.Status.MemberRebuild = nil
	coverLowTarget(f, f.now.Add(-10*time.Second))
	got, _, _ := f.pass()
	if offeredTo(got.Status.MemberRebuildOffers, cpTarget) {
		t.Fatalf("offers = %+v, want none for %s inside the cover", got.Status.MemberRebuildOffers, cpTarget)
	}

	// A request made inside the cover, as with an offer published before the
	// upgrade, is refused and says what to do.
	f.cluster.Annotations = map[string]string{rebuildMemberAnnotation: cpTarget + ":" + cpToken}
	f.cluster.Status.MemberRebuildOffers = []databasev1alpha1.MemberRebuildOffer{{Member: cpTarget,
		PodUID: "pod-" + cpTarget, ClaimUID: "claim-" + cpTarget, VolumeName: "pv-" + cpTarget, Source: cpSource,
		SourcePodUID: "pod-" + cpSource, Token: cpToken}}
	got, events, _ := f.pass()
	if got.Status.MemberRebuild != nil {
		t.Fatalf("accepted %+v inside the cover", got.Status.MemberRebuild)
	}
	if !slices.ContainsFunc(events, func(e string) bool {
		return strings.Contains(e, reasonMemberRebuildRefused) && strings.Contains(e, "cover") &&
			strings.Contains(e, "quarantine for "+cpTarget+" starts") && strings.Contains(e, "release")
	}) {
		t.Fatalf("events = %q, want %s saying the quarantine starts when the cover ends and to release it first",
			events, reasonMemberRebuildRefused)
	}

	// An accepted rebuild whose restore has not started is withdrawn inside
	// the cover, before anything is copied.
	f = newRebuildCopyFixture(t)
	coverLowTarget(f, f.now.Add(-10*time.Second))
	got, _, _ = f.pass()
	if last := got.Status.LastMemberRebuild; got.Status.MemberRebuild != nil || last == nil ||
		last.State != databasev1alpha1.MemberRebuildWithdrawn {
		t.Fatalf("active %+v, last %+v, want the rebuild withdrawn inside the cover", got.Status.MemberRebuild, last)
	}
	if len(f.seed.backupOn) != 0 {
		t.Fatalf("backups on %v, want none for a withdrawn rebuild", f.seed.backupOn)
	}

	// A pass that could not be read still withdraws it while the record is
	// inside the cover; withdrawing restores nothing.
	f = newRebuildCopyFixture(t)
	coverLowTarget(f, f.now.Add(-10*time.Second))
	f.quarantineErr = errors.New("status write failed")
	if got, _, _ = f.pass(); got.Status.MemberRebuild != nil {
		t.Fatalf("active %+v, want the rebuild withdrawn in a pass that could not be read", got.Status.MemberRebuild)
	}

	// Once the cover is over, a record left in the status refuses nothing: a
	// member that was verified inside the cover, or whose quarantine a person
	// released, is offered its rebuild.
	f = newRebuildCopyFixture(t)
	f.cluster.Status.MemberRebuild = nil
	coverLowTarget(f, f.now.Add(-quarantineStartBound-time.Second))
	if got, _, _ = f.pass(); !offeredTo(got.Status.MemberRebuildOffers, cpTarget) {
		t.Fatalf("offers = %+v, want one for %s after the cover", got.Status.MemberRebuildOffers, cpTarget)
	}
}

// A restore an earlier Operator started inside the cover, before the
// decision above, is judged by the unchanged rules: the quarantine that
// starts when the cover ends fails the rebuild, its claim and volume are
// recorded in status.formerDataClaims and never offered again, even after
// the quarantine is released. Nothing is deleted.
func TestRebuildRestoreStartedBeforeTheCoverEndsFailsWhenItEnds(t *testing.T) {
	f := newRebuildCopyFixture(t)
	f.restoreRecorded(instancemanager.OpRestoring)
	f.cluster.Status.WriteQuarantine = &databasev1alpha1.WriteQuarantine{
		Reason: databasev1alpha1.WriteQuarantinedMemberUnverified, ObservedMaster: cpSource,
		Members: []databasev1alpha1.WriteQuarantineMember{{Name: cpTarget, PodUID: "pod-" + cpTarget}}}
	got, _, _ := f.pass()
	ended := got.Status.LastMemberRebuild
	if got.Status.MemberRebuild != nil || ended == nil || ended.State != databasev1alpha1.MemberRebuildFailed {
		t.Fatalf("active %+v, last %+v, want the rebuild failed by the quarantine", got.Status.MemberRebuild, ended)
	}
	lost := databasev1alpha1.MemberDataClaim{Name: cpTarget, ClaimUID: "claim-" + cpTarget, VolumeName: "pv-" + cpTarget}
	if !slices.Contains(got.Status.FormerDataClaims, lost) {
		t.Fatalf("former data claims = %+v, want %+v recorded", got.Status.FormerDataClaims, lost)
	}

	// After a release the claim is still not offered: a new empty claim is
	// needed.
	f.cluster = got
	f.cluster.Status.WriteQuarantine = nil
	if got, _, _ = f.pass(); offeredTo(got.Status.MemberRebuildOffers, cpTarget) {
		t.Fatalf("offers = %+v, want none for %s's recorded claim", got.Status.MemberRebuildOffers, cpTarget)
	}
}
