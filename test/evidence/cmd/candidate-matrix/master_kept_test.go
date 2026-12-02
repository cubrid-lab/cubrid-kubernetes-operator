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

package main

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// The tests in this file cover the disclosed outcome the maintainer approved
// on 2026-12-02 (#126, item 7): a blocked S07 master-isolated run in which no
// quarantine trigger fired, the cut-off master stayed the only active master
// and kept serving writes, and after the heal no acknowledged write was
// missing and no rows differed. It counts as Go for the candidate only with
// every proof recorded, and is no failover pass. This accepts a run that the
// verifier refused before, so every proof has a negative case.

const (
	masterKeptVerdict = "| BLOCKED | BLOCKED | MEASURED, DISCLOSED — cut-off master kept, no trigger |"
	// keptMaster is the cut-off master of the fixture, also its final master.
	keptMaster = "cluster-cubrid-1"
	s07Higher  = "S07/higher-rank-isolated"
	s07Slave   = "S07/slave-isolated"
)

// masterKept records the S07 master-isolated result as the runner records a
// run in which no trigger fired and the cut-off master was kept: blocked,
// no closure of the managed path measured, every role sweep read with no
// other member an active master, and the data rules held.
func masterKept(runs []evidence.Summary) {
	sc := scenarioOf(runs, vmRunID, s07MasterIsolated)
	setResult(sc, evidence.Blocked, "no sweep pair showed a quarantine trigger while the partition held; "+
		"no member but the cut-off master answered as an active master")
	succeeded := true
	sc.CleanupSucceeded = &succeeded
	sc.Limits = maps.Clone(recordedLimits[s07MasterIsolated])
	for _, name := range s07Closure {
		sc.Measurements[name] = evidence.Unknown
	}
	maps.Copy(sc.Measurements, map[string]any{
		"triggerObservedWithin": evidence.Unknown, "establishedAcknowledgedAfterFault": 1631,
		roleSweepsFromFault: 33, roleSweepsWhileCut: 7, otherMemberUnreadSweeps: 0, otherActiveMasterSweeps: 0,
		cutOffMember: keptMaster, masterMissingAcknowledged: 0,
		laggingByMember: map[string]any{}, conflictingByMember: map[string]any{},
	})
	sc.NoTriggerMasterKept = true
	failRun(runs, vmRunID, s07MasterIsolated+": blocked: "+sc.Reason)
}

// A run that showed every proof is Go for the candidate, shown as measured
// and disclosed with the raw blocked kept and as no failover pass.
func TestVerifierCountsACutOffMasterKeptWithoutATriggerAsDisclosed(t *testing.T) {
	root, manifest := buildCandidate(t, masterKept)
	out, ok := runVerifier(t, root, manifest, v01Families)
	if !ok || !strings.Contains(out, overallGo) {
		t.Fatalf("a disclosed kept master did not leave the candidate Go:\n%s", out)
	}
	row := recordedRow(t, out, masterIsolatedKey)
	for _, want := range []string{masterKeptVerdict, "raw blocked kept", "the managed -rw path stayed open",
		"not a failover pass"} {
		if !strings.Contains(row, want) {
			t.Errorf("recorded row does not say %q: %s", want, row)
		}
	}
	if row := requiredRow(t, out, masterIsolatedKey); !strings.Contains(row, "| GO |") ||
		!strings.Contains(row, "1 of them measured and disclosed") {
		t.Errorf("required row is not Go and disclosed: %s", row)
	}
}

// Each proof missing, contradicted or forged keeps the candidate No-Go, and
// so does the marker on any other result.
func TestVerifierRefusesACutOffMasterKeptWithoutItsProof(t *testing.T) {
	isolated := func(change func(*evidence.Scenario)) func([]evidence.Summary) {
		return then(masterKept, func(runs []evidence.Summary) { change(scenarioOf(runs, vmRunID, s07MasterIsolated)) })
	}
	measured := func(name string, value any) func([]evidence.Summary) {
		return isolated(func(sc *evidence.Scenario) { sc.Measurements[name] = value })
	}
	unmeasured := func(name string) func([]evidence.Summary) {
		return isolated(func(sc *evidence.Scenario) { delete(sc.Measurements, name) })
	}
	marked := func(runID, name string, result evidence.Result) func([]evidence.Summary) {
		return func(runs []evidence.Summary) {
			sc := scenarioOf(runs, runID, name)
			if result != evidence.Pass {
				setResult(sc, result, "no sweep pair showed a quarantine trigger")
				failRun(runs, runID, name+": "+string(result)+": "+sc.Reason)
			}
			sc.NoTriggerMasterKept = true
		}
	}
	const onlyMasterIsolated = "only the master-isolated partition records"
	tests := []struct {
		name, key string
		mutate    func([]evidence.Summary)
		want      string
	}{
		// The marker itself.
		{"the marker absent", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.NoTriggerMasterKept = false
		}), judgedBlocked},
		{"the marker on a fail", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.Result = evidence.Fail
		}), "marked as keeping the cut-off master without a trigger, but recorded fail"},
		{"the marker on a pass", masterIsolatedKey, then(func(runs []evidence.Summary) {
			scenarioOf(runs, vmRunID, s07MasterIsolated).NoTriggerMasterKept = true
		}), "marked as keeping the cut-off master without a trigger, but recorded pass"},
		{"the marker beside no promotion", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.NoPromotion = true
		}), "more than one disclosure marker"},
		{"the marker beside a time-limit-only fail", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.TimeLimitOnly, sc.ExceededLimits = true, map[string]string{quarantineLimit: "41s > 30s"}
		}), "more than one disclosure marker"},
		// Another scenario using the marker.
		{"the marker on the higher-rank partition", higherRankKey, marked(vmRunID, s07Higher, evidence.Blocked),
			onlyMasterIsolated},
		{"the marker on the slave-isolated control", slaveIsolatedKey, marked(vmRunID, s07Slave, evidence.Blocked),
			onlyMasterIsolated},
		{"the marker on a passed higher-rank partition", higherRankKey, marked(vmRunID, s07Higher, evidence.Pass),
			onlyMasterIsolated},
		{"the marker on a passed must-pass result", oneBrokerPodKey,
			marked(kindRunID, "S05/one-broker-pod", evidence.Pass), onlyMasterIsolated},
		{"the marker on a blocked must-measure result of another scenario", powerOffKey,
			marked(powerOffRunID, s04PowerOff, evidence.Blocked), onlyMasterIsolated},
		// The fault confirmed and held.
		{"the fault not recorded as confirmed", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.FaultConfirmed = nil
		}), faultUnconfirmed},
		{"the fault recorded as not confirmed", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			confirmed := false
			sc.FaultConfirmed = &confirmed
		}), faultUnconfirmed},
		{"the confirmation not measured", masterIsolatedKey, measured("faultConfirmedWithin", evidence.Unknown),
			"faultConfirmedWithin is not measured"},
		{"a partition held shorter than partition_duration", masterIsolatedKey,
			measured(partitionHeldFor, "10s"), "partitionHeldFor 10s is under partition_duration"},
		{"the hold not measured", masterIsolatedKey, measured(partitionHeldFor, evidence.Unknown),
			"partitionHeldFor is not measured"},
		{"a baseline run with every limit unset", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.Limits = map[string]string{quarantineLimit: unsetLimit, limitPartition: unsetLimit}
		}), "a baseline run is not a disclosed measurement"},
		{"the limits not recorded", masterIsolatedKey, isolated(func(sc *evidence.Scenario) { sc.Limits = nil }),
			"is not recorded"},
		{"a trigger observed", masterIsolatedKey, measured("triggerObservedWithin", "14s"),
			"a quarantine trigger was observed (triggerObservedWithin 14s)"},
		{"whether a trigger was observed not recorded", masterIsolatedKey, unmeasured("triggerObservedWithin"),
			"a quarantine trigger was observed (triggerObservedWithin <nil>)"},
		{"the cleanup not recorded", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.CleanupSucceeded = nil
		}), "the cleanup is not recorded as succeeded"},
		{"a never-event", masterIsolatedKey, isolated(func(sc *evidence.Scenario) {
			sc.NeverEvents = []string{"the run was about to cut Pods that are not its own"}
		}), "an outcome that must never happen was recorded"},
		{"a one-way cut", masterIsolatedKey, measured(partitionDirection, "inbound"),
			"a one-way network cut"},
		// Another member an active master at any point.
		{"another member an active master in one sweep", masterIsolatedKey, measured(otherActiveMasterSweeps, 1),
			"otherActiveMasterSweeps is 1, not 0"},
		{"the active-master sweeps not measured", masterIsolatedKey, measured(otherActiveMasterSweeps,
			evidence.Unknown), "otherActiveMasterSweeps is not measured"},
		{"another member's role unread in two sweeps", masterIsolatedKey, measured(otherMemberUnreadSweeps, 2),
			"otherMemberUnreadSweeps is 2, not 0"},
		{"the unread sweeps not measured", masterIsolatedKey, unmeasured(otherMemberUnreadSweeps),
			"otherMemberUnreadSweeps is not measured"},
		{"no sweep while the cut held", masterIsolatedKey, measured(roleSweepsWhileCut, 0),
			"no role sweep was made while the cut held"},
		{"more sweeps while the cut held than from the fault on", masterIsolatedKey,
			measured(roleSweepsWhileCut, 40), "40 role sweep(s) while the cut held but 33 from the fault on"},
		{"the sweeps not measured", masterIsolatedKey, measured(roleSweepsFromFault, evidence.Unknown),
			"roleSweepsFromFault is not measured"},
		{"the cluster settled on another master", masterIsolatedKey, measured(finalMaster, "cluster-cubrid-2"),
			"the cluster settled on cluster-cubrid-2, not on the cut-off master " + keptMaster},
		{"the cut-off member not recorded", masterIsolatedKey, measured(cutOffMember, evidence.Unknown),
			"cutOffMember is not measured"},
		// An acknowledged write missing.
		{"an acknowledged write missing on a member", masterIsolatedKey, measured(acknowledgedMissing, 1),
			"acknowledgedMissing is 1"},
		{"an acknowledged write missing on the final master", masterIsolatedKey,
			measured(masterMissingAcknowledged, 2), "masterMissingAcknowledged is 2, not 0"},
		{"the final master's missing writes not measured", masterIsolatedKey,
			unmeasured(masterMissingAcknowledged), "masterMissingAcknowledged is not measured"},
		{"the data check's count unknown", masterIsolatedKey, measured(acknowledgedMissing, evidence.Unknown),
			"acknowledgedMissing is not measured"},
		{"an established-session write after a closure", masterIsolatedKey, measured(afterPathClosed, 1),
			"establishedAcknowledgedAfterPathClosed is 1, not 0"},
		// Rows that differ.
		{"rows that differ between members", masterIsolatedKey, measured(membersDiverged, 2),
			"membersDiverged is 2"},
		{"a slave with conflicting rows", masterIsolatedKey, measured(conflictingByMember,
			map[string]any{"cluster-cubrid-2": 1}), "conflictingByMember of cluster-cubrid-2 is 1, not 0"},
		{"a slave lacking the master's rows", masterIsolatedKey, measured(laggingByMember,
			map[string]any{"cluster-cubrid-3": 4}), "laggingByMember of cluster-cubrid-3 is 4, not 0"},
		{"the lagging rows not recorded", masterIsolatedKey, unmeasured(laggingByMember),
			"laggingByMember is not recorded"},
		{"the conflicting rows recorded as a count", masterIsolatedKey, measured(conflictingByMember, 0),
			"conflictingByMember is not recorded"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, tc.mutate)
			out, ok := runVerifier(t, root, manifest, v01Families)
			if ok || !strings.Contains(out, overallNoGo) {
				t.Fatalf("not No-Go:\n%s", out)
			}
			if row := requiredRow(t, out, tc.key); !strings.Contains(row, "| NO-GO |") ||
				!strings.Contains(row, tc.want) {
				t.Errorf("row of %s does not say %q: %s", tc.key, tc.want, row)
			}
		})
	}
}

// The marker does not excuse the minimum evidence: without its data check the
// result stays No-Go.
func TestVerifierRequiresTheMinimumEvidenceOfACutOffMasterKept(t *testing.T) {
	const data = "S07/master-isolated/data-check.json"
	root, manifest := buildCandidate(t, then(masterKept, func(runs []evidence.Summary) {
		sc := scenarioOf(runs, vmRunID, s07MasterIsolated)
		sc.Evidence = slices.DeleteFunc(sc.Evidence, func(p string) bool { return p == data })
	}))
	out, ok := runVerifier(t, root, manifest, v01Families)
	if ok || !strings.Contains(out, overallNoGo) {
		t.Fatalf("not No-Go:\n%s", out)
	}
	if row := requiredRow(t, out, masterIsolatedKey); !strings.Contains(row,
		"required evidence "+data+": MISSING EVIDENCE") {
		t.Errorf("row does not name the missing data check: %s", row)
	}
}
