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
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

const (
	s11Complete     = "S11/complete"
	s11StoreLoss    = "S11/operation-store-loss"
	s11Overlapping  = "S11/overlapping"
	s12Exact        = "S12/exact"
	s06Restart      = "S06/restart"
	backupKey       = "installed-backup-complete"
	labS06Key       = "installed-operator-failure-recovery-restart"
	overlappingKey  = "installed-backup-overlapping"
	contractsValue  = "not the contract's VM-lab value"
	limitNotWritten = "is not recorded: the contract sets it"
)

// setLimit records a limit of one result as its runner would have run it.
func setLimit(runID, name, limit, value string) func([]evidence.Summary) {
	return func(runs []evidence.Summary) {
		sc := scenarioOf(runs, runID, name)
		if sc.Limits == nil {
			sc.Limits = map[string]string{}
		}
		sc.Limits[limit] = value
	}
}

// dropLimit records a result whose runner did not record a limit.
func dropLimit(runID, name, limit string) func([]evidence.Summary) {
	return func(runs []evidence.Summary) { delete(scenarioOf(runs, runID, name).Limits, limit) }
}

// A VM-lab result counts only when it was judged by the time limits the
// contract records for the VM lab (maintainer decision of 2026-12-02 on #126,
// item 8): a limit its runner records that is missing, zero, unset, not a
// duration, one step above or below the contract's value, or another
// environment's value leaves the candidate No-Go. So does a raw fail over
// the limit and a raw blocked result whose measurement is missing.
func TestVerifierRequiresTheContractsVMLabTimeLimits(t *testing.T) {
	tests := []struct {
		name, key string
		mutate    func([]evidence.Summary)
		want      string
	}{
		{"backup limit not recorded", backupKey, dropLimit(vmRunID, s11Complete, limitBackup),
			"limit backup_limit " + limitNotWritten + " to 15m0s"},
		{"backup limit zero", backupKey, setLimit(vmRunID, s11Complete, limitBackup, "0s"), contractsValue},
		{"backup limit unset", backupKey, setLimit(vmRunID, s11Complete, limitBackup, unsetLimit),
			contractsValue},
		{"backup limit not a duration", backupKey, setLimit(vmRunID, s11Complete, limitBackup, "15 minutes"),
			contractsValue},
		{"backup limit one second over", backupKey, setLimit(vmRunID, s11Complete, limitBackup, "15m1s"),
			contractsValue},
		{"backup limit one second under", backupKey, setLimit(vmRunID, s11Complete, limitBackup, "14m59s"),
			contractsValue},
		{"backup limit of the operation-store-loss run on another backup", backupKey,
			setLimit(vmRunID, s11Complete, limitBackup, "40m0s"), contractsValue},
		{"operation-store-loss at the shared backup limit", storeLossKey,
			setLimit(vmRunID, s11StoreLoss, limitBackup, "15m0s"), `"15m0s", not the contract's VM-lab value 40m0s`},
		{"operation-store-loss at the runner's floor", storeLossKey,
			setLimit(vmRunID, s11StoreLoss, limitBackup, "35m0s"), contractsValue},
		{"backup ready limit raised", overlappingKey, setLimit(vmRunID, s11Overlapping, limitBackupReady, "30m0s"),
			contractsValue},
		{"backup ready limit not recorded", overlappingKey, dropLimit(vmRunID, s11Overlapping, limitBackupReady),
			"limit readyLimit " + limitNotWritten},
		{"restore limit raised", restoreExact, setLimit(vmRunID, s12Exact, limitRestore, "1h0m0s"), contractsValue},
		{"restore limit not recorded", restoreExact, dropLimit(vmRunID, s12Exact, limitRestore),
			"limit restore_limit " + limitNotWritten + " to 20m0s"},
		{"operator resync limit at another value", labS06Key,
			setLimit(vmRunID, s06Restart, limitOperatorResync, "5m0s"), contractsValue},
		{"VM return limit unset", powerOffKey, setLimit(powerOffRunID, s04PowerOff, limitVMReturn, unsetLimit),
			contractsValue},
		{"VM return limit raised on a disclosed measurement", powerOffKey,
			then(timeLimitOnly(powerOffRunID, s04PowerOff, failoverLimit, thirtySeconds, "48.017s > 30s"),
				setLimit(powerOffRunID, s04PowerOff, limitVMReturn, "20m0s")), contractsValue},
		// The verifier does not take the measurement over from the runner:
		// a limit at the contract's value whose measurement was over it or
		// was not taken keeps the raw verdict, which is No-Go.
		{"backup over its limit", backupKey, func(runs []evidence.Summary) {
			setResult(scenarioOf(runs, vmRunID, s11Complete), evidence.Fail,
				"the backup was neither Completed nor Failed within backup_limit 15m0s")
			failRun(runs, vmRunID, s11Complete+": fail: the backup was neither Completed nor Failed within "+
				"backup_limit 15m0s")
		}, judgedFail},
		{"restore not measured", restoreExact, func(runs []evidence.Summary) {
			setResult(scenarioOf(runs, vmRunID, s12Exact), evidence.Blocked, "measurement_missing: restoredWithin")
			failRun(runs, vmRunID, s12Exact+": blocked: measurement_missing: restoredWithin")
		}, judgedBlocked},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, tc.mutate)
			requireNoGo(t, root, manifest, tc.key, tc.want)
		})
	}
}

// The contract's value in another duration spelling is the same limit, and
// the Kind lane keeps its own measured values: neither changes the verdict.
func TestVerifierAcceptsTheContractsVMLabTimeLimits(t *testing.T) {
	tests := []struct {
		name   string
		mutate func([]evidence.Summary)
	}{
		{"backup limit in minutes", setLimit(vmRunID, s11Complete, limitBackup, "15m")},
		{"restore limit in seconds", setLimit(vmRunID, s12Exact, limitRestore, "1200s")},
		{"a Kind operator resync limit", setLimit(kindRunID, s06Restart, limitOperatorResync, "5m0s")},
		{"a limit the contract has no VM-lab value for", setLimit(vmRunID, s11StoreLoss, "missingWait", "31m0s")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root, manifest := buildCandidate(t, tc.mutate)
			if out, ok := runVerifier(t, root, manifest, v01Families); !ok || !strings.Contains(out, overallGo) {
				t.Fatalf("a candidate judged by the contract's limits is not Go:\n%s", out)
			}
		})
	}
}

// S11 complete runs in the operation-store-loss lane under that variant's
// backup limit, because the runner takes one -backup-limit for both; in any
// other lane it keeps 15 minutes. Kind results are not judged here.
func TestLimitProblemTakesTheOperationStoreLossLanesBackupLimit(t *testing.T) {
	complete := func(limit string) evidence.RecordedResult {
		return evidence.RecordedResult{Key: backupKey,
			Scenario: evidence.Scenario{Limits: map[string]string{limitBackup: limit}}}
	}
	tests := []struct {
		level, lane, limit string
		ok                 bool
	}{
		{evidence.LevelVMLab, storeLossLane, "40m0s", true},
		{evidence.LevelVMLab, storeLossLane, "15m0s", false},
		{evidence.LevelVMLab, "lab-installed-ha-s11", "15m0s", true},
		{evidence.LevelVMLab, "lab-installed-ha-s11", "40m0s", false},
		{evidence.LevelKind, "kind", "1h0m0s", true},
	}
	for _, tc := range tests {
		problem := limitProblem(tc.level, tc.lane, complete(tc.limit))
		if (problem == "") != tc.ok {
			t.Errorf("%s lane %s, backup_limit %s: problem %q, want accepted %t", tc.level, tc.lane, tc.limit,
				problem, tc.ok)
		}
	}
}

// Every result whose runner records a contract VM-lab limit is listed, and
// the table "Time limits" of docs/testing/scenario-contract.md holds the
// values the verifier compares with.
func TestVMLabTimeLimitsMatchTheContract(t *testing.T) {
	for key := range recordedVMLabLimits {
		if !slices.Contains(evidence.RegisteredKeys(evidence.LevelVMLab), key) {
			t.Errorf("%s is not a registered VM-lab result", key)
		}
	}
	data, err := os.ReadFile("../../../../docs/testing/scenario-contract.md")
	if err != nil {
		t.Fatal(err)
	}
	contract := string(data)
	minutes := func(d time.Duration) string { return strings.TrimSuffix(d.String(), "m0s") + " minutes" }
	for name, value := range vmLabLimits {
		row := regexp.MustCompile("(?m)^\\| `" + regexp.QuoteMeta(name) + "` \\|.*$").FindString(contract)
		if !strings.Contains(row, "VM lab: "+minutes(value)) {
			t.Errorf("the contract's row of %s does not say \"VM lab: %s\": %s", name, minutes(value), row)
		}
	}
	row := regexp.MustCompile("(?m)^\\| `" + limitBackup + "` \\|.*$").FindString(contract)
	if !strings.Contains(row, minutes(storeLossBackupLimit)+" for the operation-store-loss lane") {
		t.Errorf("the contract's row of backup_limit does not give %s for the operation-store-loss lane: %s",
			minutes(storeLossBackupLimit), row)
	}
}
