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
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/evidence"
)

// The VM-lab time limits the table "Time limits" of
// docs/testing/scenario-contract.md records as choices (maintainer decision
// of 2026-12-02 on #126, item 8), under the names test/installed records them
// with. Change the table there and here together.
const (
	limitBackup         = "backup_limit"
	limitBackupReady    = "readyLimit"
	limitRestore        = "restore_limit"
	limitOperatorResync = "operator_resync_limit"
	// storeLossLane runs S11 complete and S11 operation-store-loss under one
	// -backup-limit, which the Operator's 30-minute wait for a lost operation
	// record needs raised.
	storeLossLane = "lab-installed-ha-s11-operation-store-loss"
	storeLossKey  = "installed-backup-operation-store-loss"
)

var vmLabLimits = map[string]time.Duration{
	limitBackup:         15 * time.Minute,
	limitBackupReady:    15 * time.Minute,
	limitRestore:        20 * time.Minute,
	limitVMReturn:       10 * time.Minute,
	limitOperatorResync: 2 * time.Minute,
}

// storeLossBackupLimit is backup_limit for the operation-store-loss result and
// for every result of its lane.
const storeLossBackupLimit = 40 * time.Minute

// recordedVMLabLimits are, for each VM-lab result whose runner records one of
// vmLabLimits, the ones it records (result.Limits in test/installed).
var recordedVMLabLimits = map[string][]string{
	powerOffKey: {limitVMReturn},
	"installed-operator-failure-recovery-restart":                        {limitOperatorResync},
	"installed-backup-complete":                                          {limitBackup},
	"installed-backup-missing-destination":                               {limitBackup},
	"installed-backup-denied-credentials":                                {limitBackup},
	"installed-backup-signature-mismatch":                                {limitBackup},
	"installed-backup-interrupted-upload":                                {limitBackup},
	"installed-backup-operator-restart":                                  {limitBackup, limitOperatorResync},
	"installed-backup-instance-manager-restart":                          {limitBackup, limitBackupReady},
	"installed-backup-overlapping":                                       {limitBackup, limitBackupReady},
	storeLossKey:                                                         {limitBackup, limitBackupReady},
	"installed-backup-graceful-stop":                                     {limitBackup, limitBackupReady},
	"installed-restore-new-cluster-exact":                                {limitRestore},
	"installed-restore-new-cluster-tampered":                             {limitRestore},
	"installed-restore-new-cluster-wrong-target":                         {limitRestore},
	"installed-restore-new-cluster-operator-restart":                     {limitRestore, limitOperatorResync},
	"installed-restore-new-cluster-instance-manager-restart-restoring":   {limitRestore},
	"installed-restore-new-cluster-instance-manager-restart-preparing":   {limitRestore},
	"installed-restore-new-cluster-instance-manager-restart-seeding":     {limitRestore},
	"installed-restore-new-cluster-instance-manager-restart-starting":    {limitRestore},
	"installed-restore-new-cluster-instance-manager-restart-seed-backup": {limitRestore},
	"installed-restore-new-cluster-graceful-stop-restoring":              {limitRestore},
	"installed-restore-new-cluster-graceful-stop-seeding":                {limitRestore},
}

// contractLimit is the contract's value of a VM-lab limit for a result of the
// lane, and whether the contract records one.
func contractLimit(lane, key, name string) (time.Duration, bool) {
	if name == limitBackup && (lane == storeLossLane || key == storeLossKey) {
		return storeLossBackupLimit, true
	}
	value, ok := vmLabLimits[name]
	return value, ok
}

// limitProblem is why a VM-lab result was not judged by the contract's time
// limits, or "": a limit its runner records is missing, or any recorded limit
// the contract has a VM-lab value for holds another value. Zero, "unset" or a
// value that is not a duration is never the contract's value, so a baseline
// run cannot count; a value above or below it would judge by another bound.
// Whether the measurement kept within the limit stays the runner's raw
// verdict, which the verifier reads separately.
func limitProblem(level, lane string, result evidence.RecordedResult) string {
	if level != evidence.LevelVMLab {
		return ""
	}
	limits := result.Scenario.Limits
	for _, name := range recordedVMLabLimits[result.Key] {
		if _, ok := limits[name]; !ok {
			want, _ := contractLimit(lane, result.Key, name)
			return fmt.Sprintf("limit %s is not recorded: the contract sets it to %s on the VM lab", name, want)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(limits)) {
		want, ok := contractLimit(lane, result.Key, name)
		if !ok {
			continue
		}
		if got, err := time.ParseDuration(limits[name]); err != nil || got != want {
			return fmt.Sprintf("limit %s is %q, not the contract's VM-lab value %s", name, limits[name], want)
		}
	}
	return ""
}
