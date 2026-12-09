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

// Command ha runs LAB01 against an installed Operator: a three-member HA
// cluster in a fresh namespace, S01's starting state, the SQL workload client
// and the data rules on every member and both Services, and with
// -fault operator-restart S06 restart after it, with -fault pvc-loss-rebuild
// S10, or with -backup-bucket S11
// complete, and with -restore also S12 exact, followed by S12 tampered,
// wrong-target, operator-restart or instance-manager-restart when selected,
// or with -soak-duration a soak with data checks at intervals
// (docs/testing/installed-ha.md).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	databasev1alpha1 "github.com/cubrid-lab/cubrid-kubernetes-operator/api/v1alpha1"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/faults"
	"github.com/cubrid-lab/cubrid-kubernetes-operator/test/installed"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (runErr error) {
	flags := flag.NewFlagSet("installed-ha", flag.ContinueOnError)
	var path, targetContext, check string
	var cfg installed.HAConfig
	flags.StringVar(&path, "kubeconfig", "", "explicit target kubeconfig (credentials stay private)")
	flags.StringVar(&targetContext, "context", "", "explicit context to snapshot")
	flags.StringVar(&cfg.ClusterUID, "cluster-uid", "", "expected kube-system namespace UID")
	flags.StringVar(&cfg.Namespace, "namespace", "", "explicit fresh run namespace (cubrid-lab-*)")
	flags.StringVar(&cfg.OperatorNamespace, "operator-namespace", "", "namespace of the installed Operator")
	flags.StringVar(&cfg.OperatorDeployment, "operator-deployment", "", "installed manager Deployment name")
	flags.StringVar(&cfg.OperatorImage, "operator-image", "", "expected digest or main-commit manager image")
	flags.StringVar(&cfg.InstanceManagerImage, "instance-manager-image", "",
		"expected digest or main-commit database image")
	flags.StringVar(&cfg.WorkloadImage, "workload-image", "", "SQL workload client image, pinned by digest")
	flags.StringVar(&cfg.Commit, "commit", "", "full selected source revision")
	flags.StringVar(&cfg.StorageClass, "storage-class", "", "explicit StorageClass for the 2Gi data volumes")
	flags.StringVar(&cfg.SeedEndpoint, "seed-endpoint", "", "object store host[:port] the members are seeded through")
	flags.StringVar(&cfg.SeedBucket, "seed-bucket", "", "bucket for the seed backups")
	flags.BoolVar(&cfg.SeedInsecure, "seed-insecure", false, "reach the object store over plain HTTP")
	flags.StringVar(&cfg.SeedSecretNamespace, "seed-secret-namespace", "", "namespace of the object store Secret")
	flags.StringVar(&cfg.SeedSecret, "seed-secret", "", "Secret with accessKey and secretKey, copied into the run")
	flags.IntVar(&cfg.Operations, "operations", 200, "workload operations through the read-write Service")
	flags.DurationVar(&cfg.DataCheckWithin, "data-check-within", 2*time.Minute,
		"how long after the workload the data rules may take to hold")
	flags.DurationVar(&cfg.StableFor, "stable-for", 15*time.Second,
		"how long the starting state must keep holding before the workload starts")
	flags.StringVar(&cfg.Fault, "fault", "",
		"scenario after LAB01: empty for none, operator-restart for S06 restart (deletes the manager Pod), "+
			"vm-power-off for S04 power-off (powers off the VM of the master's node; vm-lab only), "+
			"drain-slave-node or drain-master-node for S15 (cordons that member's node and evicts the run's Pods "+
			"on it; vm-lab only), or partition-master-isolated, partition-slave-isolated or "+
			"partition-higher-rank-isolated for S07 (cuts the master, a slave ranked below it, or a slave ranked "+
			"above it, off the other members and the manager Pod; the last first moves the master off the first "+
			"member by deleting its Pod when it is there; vm-lab only), or pvc-loss-rebuild for S10 (deletes a slave's data "+
			"claim and Pod with their UIDs as preconditions and requests the rebuild the Operator offers; vm-lab only)")
	flags.DurationVar(&cfg.StablePeriod, "stable-period", 30*time.Second,
		"S04, S06 and S15: how long the clients must stay acknowledged after the fault (stable_period)")
	flags.StringVar(&cfg.VMStopCommand, "vm-stop-command", "",
		"S04: shell command that powers off the VM of node $NODE without a shutdown; the lab's own control")
	flags.StringVar(&cfg.VMStartCommand, "vm-start-command", "",
		"S04: shell command that powers on the VM of node $NODE")
	flags.StringVar(&cfg.VMStatusCommand, "vm-status-command", "",
		"S04: shell command that prints \"stopped\" when the VM of node $NODE is powered off and \"running\" when it "+
			"runs")
	flags.DurationVar(&cfg.FailoverLimit, "failover-limit", 30*time.Second,
		"S04: bound from the VM stop being issued, S15: from the member's eviction, until every client's writes "+
			"are acknowledged again (failover_limit); in S15 the default is not used: unset unless this flag is "+
			"given")
	flags.DurationVar(&cfg.DrainLimit, "drain-limit", 0,
		"S15: bound from the cordon until the drained node's member and Broker Pods are gone or the eviction is "+
			"refused (drain_limit); 0, the default, is unset and makes the run a baseline, blocked, never a pass")
	flags.DurationVar(&cfg.RebuildLimit, "rebuild-limit", faults.RebuildLimit.Default,
		"S10: bound from the rebuild request until every row was checked on every member and both Services "+
			"(rebuild_limit); 0 is unset and makes the run a baseline, blocked, never a pass")
	flags.DurationVar(&cfg.QuarantineLimit, "quarantine-limit", 0,
		"S07: bound from the quarantine-triggering observation until new connections through the read-write "+
			"Service stop succeeding (quarantine_limit); 0, the default, is unset and makes the run a baseline")
	flags.DurationVar(&cfg.PartitionDuration, "partition-duration", 0,
		"S07: least time the confirmed partition must be held (partition_duration); 0, the default, is unset "+
			"and makes the run a baseline")
	flags.DurationVar(&cfg.PartitionHold, "partition-hold", 2*time.Minute,
		"S07: how long the run holds the confirmed partition before it removes it; at least -partition-duration")
	flags.DurationVar(&cfg.PartitionSettle, "partition-settle", 0,
		"S07: how long the run waits for the cluster to settle after the cut was removed, recording when a "+
			"member's server first becomes active; 0, the default, waits 5m. Counted in the -timeout check")
	flags.BoolVar(&cfg.PartitionManualRelease, "partition-manual-release", false,
		"S07: after the settle wait, when a quarantine only a person may release is in force on the run's own "+
			"cluster, set a stale release token, which must be ignored, then the current one, and measure the "+
			"return to service; off by default. Counted in the -timeout check")
	flags.DurationVar(&cfg.PartitionKeepalive, "partition-keepalive", 0,
		"S07: before the cut, set TCP keepalive in every member Pod's network namespace to this idle time, with "+
			"a 10s interval and 3 probes, through a privileged ephemeral container, read it back, and reset the "+
			"cut-off member's connection to the master so that CUBRID makes it again under the new values; "+
			"whole seconds under 2h, not with partition-master-isolated; 0, the default, leaves the kernel's "+
			"values. A value that cannot be applied blocks the run. Counted in the -timeout check")
	flags.BoolVar(&cfg.PartitionOperatorRestart, "partition-operator-restart", false,
		"S07: once the quarantine is enforced while the cut holds, delete the manager Pod without a grace period, "+
			"cut its replacement off the cut-off member before it leads, and record whether the quarantine and the "+
			"closed read-write path hold until the heal; the hold lasts until that step ends, within 5m; not with "+
			"partition-slave-isolated; off by default. Counted in the -timeout check")
	flags.BoolVar(&cfg.PartitionRepeat, "partition-repeat", false,
		"S07: once the first cut's quarantine was released (by the run with -partition-manual-release, or by "+
			"the Operator) and the read-write path reopened, pick the variant's member again against the new "+
			"master, moving the master off the first member again for partition-higher-rank-isolated, cut it "+
			"off again and check that a new quarantine generation closes the path within -quarantine-limit, that "+
			"a token of the first quarantine does not release it and that no write is acknowledged after the "+
			"second closure; not with partition-slave-isolated or -partition-operator-restart; off by default. "+
			"Counted in the -timeout check")
	flags.BoolVar(&cfg.PartitionEngineLogs, "partition-engine-logs", false,
		"S07 diagnostic: keep the cut-off member's applyinfo readings (twice), sockets and HA log tails once "+
			"while the cut holds and its server is registered_and_to_be_active, and again at the end when the "+
			"cluster settled; never judged; off by default. Counted in the -timeout check")
	flags.BoolVar(&cfg.PartitionBrokerCut, "partition-broker-cut", false,
		"S07 diagnostic, with partition-slave-isolated only: also cut each read-write Broker Pod of the run "+
			"cluster off the original master, both ways, for as long as the member cut holds, and record per "+
			"write where it went; the result is never a qualifying one; off by default. Counted in the -timeout "+
			"check")
	flags.StringVar(&cfg.PartitionDirection, "partition-direction", "both",
		"S07: the direction the cut-off member is cut off the other two members in: both (the default), inbound "+
			"(their packets to it are dropped where it receives them, its own still arrive) or outbound (its "+
			"packets to them are dropped where they receive them, theirs still arrive); the manager Pod is cut both "+
			"ways in every direction. A one-way drop still fails a TCP connection both ways; the confirmation "+
			"probes the dropped direction cut and the other open. Recorded as partitionDirection and in cut.json")
	flags.DurationVar(&cfg.VMReturnLimit, "vm-return-limit", 10*time.Minute,
		"S04: bound from the VM's start until its node is Ready and the cluster converged (vm_return_limit)")
	flags.DurationVar(&cfg.VMDownFor, "vm-down-for", time.Minute,
		"S04: how long the VM stays off at least, from when it was confirmed off; at least 1m, and with "+
			"-failover-limit and a 2m boot under the member Pod's taint toleration (300s by default)")
	flags.DurationVar(&cfg.ResyncLimit, "resync-limit", 2*time.Minute,
		"S06: bound for the replacement manager's first fresh status, S11 and S12 operator-restart: for its "+
			"return (operator_resync_limit)")
	flags.StringVar(&cfg.LeaderLease, "leader-lease", "91d4fe35.cubrid.io",
		"S06 and S11 and S12 operator-restart: the manager's leader election Lease in its namespace")
	flags.StringVar(&cfg.BackupBucket, "backup-bucket", "",
		"scenario after LAB01: S11 complete, a full backup to this bucket; not with -fault")
	flags.DurationVar(&cfg.BackupLimit, "backup-limit", 15*time.Minute,
		"S11: bound from the backup request until Completed or Failed (backup_limit)")
	flags.BoolVar(&cfg.BackupMissingDestination, "backup-missing-destination", false,
		"scenario after S11 complete: S11 missing-destination, a backup to a bucket that does not exist must end "+
			"Failed; needs -backup-bucket, not with -restore or another S11 variant: -backup-denied-credentials, "+
			"-backup-signature-mismatch, -backup-interrupted-upload, -backup-operator-restart, "+
			"-backup-instance-manager-restart, -backup-overlapping, -backup-operation-store-loss or "+
			"-backup-graceful-stop")
	flags.BoolVar(&cfg.BackupDeniedCredentials, "backup-denied-credentials", false,
		"scenario after S11 complete: S11 denied-credentials, a backup of a standalone cluster whose object store "+
			"Secret holds keys the store refuses must end Failed; needs -backup-bucket, not with -restore or another "+
			"S11 variant: -backup-missing-destination, -backup-signature-mismatch, -backup-interrupted-upload, "+
			"-backup-operator-restart, -backup-instance-manager-restart, -backup-overlapping, "+
			"-backup-operation-store-loss or -backup-graceful-stop")
	flags.DurationVar(&cfg.BackupDeniedReadyLimit, "backup-denied-ready-limit", 15*time.Minute,
		"S11 denied-credentials: bound from the standalone cluster's creation until it is Ready")
	flags.BoolVar(&cfg.BackupSignatureMismatch, "backup-signature-mismatch", false,
		"scenario after S11 complete: S11 signature-mismatch, a backup of a standalone cluster whose object store "+
			"Secret holds the seed access key with a wrong secret key must end Failed; needs -backup-bucket, not "+
			"with -restore, -backup-missing-destination, -backup-denied-credentials, -backup-interrupted-upload, "+
			"-backup-operator-restart, -backup-instance-manager-restart, -backup-overlapping, "+
			"-backup-operation-store-loss or -backup-graceful-stop")
	flags.DurationVar(&cfg.BackupSignatureMismatchReadyLimit, "backup-signature-mismatch-ready-limit", 15*time.Minute,
		"S11 signature-mismatch: bound from the standalone cluster's creation until it is Ready")
	flags.BoolVar(&cfg.BackupInterruptedUpload, "backup-interrupted-upload", false,
		"scenario after S11 complete: S11 interrupted-upload, a backup of a standalone cluster whose upload is "+
			"slowed and then reset by network faults in its member's Pod must end Failed; makes the run namespace "+
			"enforce Pod Security privileged; needs -backup-bucket, not with -restore, -backup-missing-destination, "+
			"-backup-denied-credentials, -backup-signature-mismatch, -backup-operator-restart, "+
			"-backup-instance-manager-restart, -backup-overlapping, -backup-operation-store-loss or "+
			"-backup-graceful-stop")
	flags.DurationVar(&cfg.BackupInterruptedReadyLimit, "backup-interrupted-ready-limit", 15*time.Minute,
		"S11 interrupted-upload: bound from the standalone cluster's creation until it is Ready")
	flags.BoolVar(&cfg.BackupOperatorRestart, "backup-operator-restart", false,
		"scenario after S11 complete: S11 operator-restart, a second backup of the HA cluster during which the "+
			"manager Pod is deleted without a grace period must end Completed with the same operation and one "+
			"verified artifact; needs -backup-bucket, not with -restore, -backup-missing-destination, "+
			"-backup-denied-credentials, -backup-signature-mismatch, -backup-interrupted-upload, "+
			"-backup-instance-manager-restart, -backup-overlapping, -backup-operation-store-loss or "+
			"-backup-graceful-stop")
	flags.BoolVar(&cfg.BackupInstanceManagerRestart, "backup-instance-manager-restart", false,
		"scenario after S11 complete: S11 instance-manager-restart, a backup of a standalone cluster whose upload "+
			"is slowed by a network fault in its member's Pod and whose Instance Manager is killed during it must "+
			"end Failed for the restart; makes the run namespace enforce Pod Security privileged; needs "+
			"-backup-bucket, not with -restore, -backup-missing-destination, -backup-denied-credentials, "+
			"-backup-signature-mismatch, -backup-interrupted-upload, -backup-operator-restart, "+
			"-backup-overlapping, -backup-operation-store-loss or -backup-graceful-stop")
	flags.DurationVar(&cfg.BackupInstanceManagerRestartReadyLimit, "backup-instance-manager-restart-ready-limit",
		15*time.Minute, "S11 instance-manager-restart: bound from the standalone cluster's creation until it is "+
			"Ready, and from the kill until it is Ready again")
	flags.BoolVar(&cfg.BackupOverlapping, "backup-overlapping", false,
		"scenario after S11 complete: S11 overlapping, two backups of a standalone cluster whose upload is "+
			"slowed by a network fault in its member's Pod, requested back to back, must both end Completed, the "+
			"second held until the first ended, each with its own operation and one verified artifact under its "+
			"own prefix; makes the run namespace enforce Pod Security privileged; needs -backup-bucket, not with "+
			"-restore, -backup-missing-destination, -backup-denied-credentials, "+
			"-backup-signature-mismatch, -backup-interrupted-upload, -backup-operator-restart, "+
			"-backup-instance-manager-restart, -backup-operation-store-loss or -backup-graceful-stop")
	flags.DurationVar(&cfg.BackupOverlappingReadyLimit, "backup-overlapping-ready-limit", 15*time.Minute,
		"S11 overlapping: bound from the standalone cluster's creation until it is Ready")
	flags.BoolVar(&cfg.BackupOperationStoreLoss, "backup-operation-store-loss", false,
		"scenario after S11 complete: S11 operation-store-loss, a backup of a standalone cluster whose upload is "+
			"slowed by a network fault in its member's Pod and whose operation record is removed from the member's "+
			"operation store as its Instance Manager is killed must show RecordedOperationMissing and end Failed "+
			"with RecordedOperationLost after 30 minutes; makes the run namespace enforce Pod Security privileged; "+
			"needs -backup-bucket and -backup-limit of at least 35m, not with -restore, -backup-missing-destination, "+
			"-backup-denied-credentials, -backup-signature-mismatch, -backup-interrupted-upload, "+
			"-backup-operator-restart, -backup-instance-manager-restart, -backup-overlapping or -backup-graceful-stop")
	flags.DurationVar(&cfg.BackupOperationStoreLossReadyLimit, "backup-operation-store-loss-ready-limit",
		15*time.Minute, "S11 operation-store-loss: bound from the standalone cluster's creation until it is Ready, "+
			"and from the kill until it is Ready again")
	flags.BoolVar(&cfg.BackupGracefulStop, "backup-graceful-stop", false,
		"scenario after S11 complete: S11 graceful-stop, a backup of a standalone cluster whose member's Pod is "+
			"deleted with its grace period as soon as backupdb is seen running must end Failed for the stop, with "+
			"no process holding a staging file once the staging is gone and the staging settled before CUBRID "+
			"stops; needs -backup-bucket, not with -restore, -backup-missing-destination, "+
			"-backup-denied-credentials, -backup-signature-mismatch, -backup-interrupted-upload, "+
			"-backup-operator-restart, -backup-instance-manager-restart, -backup-overlapping or "+
			"-backup-operation-store-loss")
	flags.DurationVar(&cfg.BackupGracefulStopReadyLimit, "backup-graceful-stop-ready-limit", 15*time.Minute,
		"S11 graceful-stop: bound from the standalone cluster's creation until it is Ready, and from the deletion "+
			"until its replacement is ready and the cluster Ready again")
	flags.IntVar(&cfg.BackupGracefulStopFillerMB, "backup-graceful-stop-filler-mb", 1024,
		"S11 graceful-stop: MiB of filler rows grown in the standalone cluster's database before the backup, so "+
			"that backupdb runs for seconds; 0 grows none; the cluster's data volume is 2Gi and four times this")
	flags.StringVar(&cfg.ObjectStoreService, "object-store-service", "",
		"S11: <namespace>/<service>:<port> of the object store, port-forwarded for the run's own download")
	flags.BoolVar(&cfg.Restore, "restore", false,
		"scenario after S11: S12 exact, a new cluster restored from S11's artifact; needs -backup-bucket")
	flags.DurationVar(&cfg.RestoreLimit, "restore-limit", 20*time.Minute,
		"S12: bound from the restored cluster's creation until it is Ready (restore_limit)")
	flags.BoolVar(&cfg.RestoreTampered, "restore-tampered", false,
		"scenario after S12 exact: S12 tampered, a copy of S11's artifact with one byte changed must be "+
			"refused by a new cluster; needs -restore")
	flags.BoolVar(&cfg.RestoreWrongTarget, "restore-wrong-target", false,
		"scenario after S12 exact: S12 wrong-target, S11's artifact must be refused by a new cluster over the "+
			"retained volumes of another that hold a database; needs -restore, not with -restore-tampered")
	flags.BoolVar(&cfg.RestoreOperatorRestart, "restore-operator-restart", false,
		"scenario after S12 exact: S12 operator-restart, S11's artifact restored into another new cluster while "+
			"the manager Pod is deleted during the restore; needs -restore, not with -restore-tampered or "+
			"-restore-wrong-target")
	flags.BoolVar(&cfg.RestoreInstanceManagerRestart, "restore-instance-manager-restart", false,
		"scenario after S12 exact: S12 instance-manager-restart, S11's artifact restored into another new cluster "+
			"while the Instance Manager of the restore's target member is killed during the restore; needs "+
			"-restore, not with -restore-tampered, -restore-wrong-target or -restore-operator-restart")
	flags.StringVar(&cfg.RestoreInstanceManagerRestartAt, "restore-instance-manager-restart-at",
		installed.IMRestartAtRestoring,
		"S12 instance-manager-restart: where the kill is placed, each a lane of its own: "+
			installed.IMRestartAtRestoring+" (a reading of Restoring with an operation), "+
			installed.IMRestartAtPreparing+" (a reading of Preparing with an operation, read no further than "+
			"Downloading), "+installed.IMRestartAtSeeding+" (a reading of SeedingReplicas with a seed restore "+
			"recorded; the member being seeded is killed), "+installed.IMRestartAtStarting+" (the first "+
			"reading of the target's record of the operation Starting: restoredb succeeded and the restored "+
			"database is being started) or "+installed.IMRestartAtSeedBackup+" (a reading of SeedingReplicas "+
			"with a seed backup and no seed restore recorded, and the source's record of that backup Uploading "+
			"with 512 KiB through a rate limit on its traffic to the object store; the source, the restored "+
			"member, is killed; the run namespace enforces Pod Security privileged); a value other than "+
			installed.IMRestartAtRestoring+
			" needs -restore-instance-manager-restart")
	flags.BoolVar(&cfg.RestoreGracefulStop, "restore-graceful-stop", false,
		"scenario after S12 exact: S12 graceful-stop, S11's artifact restored into another new cluster whose "+
			"restore target's Pod is deleted with its grace period as soon as restoredb is seen running; the "+
			"attempt must end for the stop with no CUBRID process holding a file of the restore once its cleanup "+
			"began, and one retry must then complete as S12 exact; needs -restore, not with -restore-tampered, "+
			"-restore-wrong-target, -restore-operator-restart or -restore-instance-manager-restart")
	flags.StringVar(&cfg.RestoreGracefulStopAt, "restore-graceful-stop-at", installed.GracefulStopAtRestoring,
		"S12 graceful-stop: where the Pod is deleted, each a lane of its own: "+installed.GracefulStopAtRestoring+
			" (the restore's target, once restoredb is seen) or "+installed.GracefulStopAtSeeding+" (the first "+
			"member being seeded, once restoreslave is seen); a value other than "+installed.GracefulStopAtRestoring+
			" needs -restore-graceful-stop")
	flags.DurationVar(&cfg.SoakDuration, "soak-duration", 0,
		"scenario after LAB01: a soak of this length on the same cluster with no fault, two clients writing "+
			"and reading through the read-write Service while the data rules are applied to every member and "+
			"both Services every -soak-check-every and once more after the clients stopped; no default, it must "+
			"be positive and fit -timeout with the soak's own steps; not with -fault or -backup-bucket")
	flags.DurationVar(&cfg.SoakCheckEvery, "soak-check-every", 30*time.Minute,
		"soak: the time between two checks of the data rules, at most -soak-duration; needs -soak-duration")
	flags.StringVar(&check, "check", "",
		"VM-lab check to run, by its key in the scenario registry (for example installed-backup-denied-credentials), "+
			"instead of the options -fault, -backup-<variant>, -restore, -restore-<variant> and the placements "+
			"-restore-instance-manager-restart-at and -restore-graceful-stop-at; a backup or restore check still "+
			"needs -backup-bucket, and a check without a backup refuses it")
	flags.StringVar(&cfg.EvidenceDir, "evidence-dir", "", "empty directory for summary, JUnit and LAB01 evidence")
	flags.StringVar(&cfg.Level, "level", "", "evidence environment: kind or vm-lab")
	flags.DurationVar(&cfg.Timeout, "timeout", 30*time.Minute, "whole run deadline")
	flags.DurationVar(&cfg.CleanupTimeout, "cleanup-timeout", 5*time.Minute, "independent cleanup deadline")
	flags.DurationVar(&cfg.Poll, "poll", 3*time.Second, "polling interval")
	flags.Var(installed.MemberSpreadFlag(&cfg.MemberSpread, databasev1alpha1.MemberSpreadRequired), "member-spread",
		"spec.placement.memberSpread of every cluster the run creates: Required, which refuses the run as blocked "+
			"before anything is created unless each member has a schedulable node of its own, or Preferred")
	flags.Var(installed.FreeSpaceFlag(&cfg.MinNodeFreeSpace, "8Gi"), "min-node-free-space",
		"free space every schedulable node must have before the run creates anything: one three-member cluster "+
			"on one node above kubelet's eviction threshold; 0 reads none")
	flags.Var(installed.FreeSpaceFlag(&cfg.MinNodeFreeMemory, "2Gi"), "min-node-free-memory",
		"memory kubelet must report available on every schedulable node before the run creates anything: one "+
			"three-member cluster, at about 640Mi a member, on one node; 0 reads none")
	installed.MemberRequestFlags(flags, &cfg.Config)
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	set := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { set[f.Name] = true })
	// An empty -check is refused as an unknown key rather than read as no
	// selection, and a key names a VM-lab check, which a Kind-level run is not.
	if set["check"] {
		if cfg.Level == "kind" {
			return fmt.Errorf("-check %s names a VM-lab check; run it with -level vm-lab", check)
		}
		if err := cfg.SelectCheck(check); err != nil {
			return err
		}
	}
	s15FailoverLimit(&cfg, set)
	if err := soakFlags(cfg, set); err != nil {
		return err
	}
	if set["rebuild-limit"] && cfg.Fault != installed.FaultPVCLossRebuild {
		return errors.New("-rebuild-limit needs -fault " + installed.FaultPVCLossRebuild)
	}
	if set["backup-denied-ready-limit"] && !cfg.BackupDeniedCredentials {
		return errors.New("-backup-denied-ready-limit needs -backup-denied-credentials")
	}
	if set["backup-signature-mismatch-ready-limit"] && !cfg.BackupSignatureMismatch {
		return errors.New("-backup-signature-mismatch-ready-limit needs -backup-signature-mismatch")
	}
	if set["backup-interrupted-ready-limit"] && !cfg.BackupInterruptedUpload {
		return errors.New("-backup-interrupted-ready-limit needs -backup-interrupted-upload")
	}
	if set["backup-instance-manager-restart-ready-limit"] && !cfg.BackupInstanceManagerRestart {
		return errors.New("-backup-instance-manager-restart-ready-limit needs -backup-instance-manager-restart")
	}
	if set["backup-overlapping-ready-limit"] && !cfg.BackupOverlapping {
		return errors.New("-backup-overlapping-ready-limit needs -backup-overlapping")
	}
	if set["backup-operation-store-loss-ready-limit"] && !cfg.BackupOperationStoreLoss {
		return errors.New("-backup-operation-store-loss-ready-limit needs -backup-operation-store-loss")
	}
	if set["backup-graceful-stop-ready-limit"] && !cfg.BackupGracefulStop {
		return errors.New("-backup-graceful-stop-ready-limit needs -backup-graceful-stop")
	}
	if set["backup-graceful-stop-filler-mb"] && !cfg.BackupGracefulStop {
		return errors.New("-backup-graceful-stop-filler-mb needs -backup-graceful-stop")
	}
	if flags.NArg() != 0 || (cfg.Level != "kind" && cfg.Level != "vm-lab") {
		return errors.New("choose kind or vm-lab explicitly and provide no positional command")
	}
	cfg.NamespaceMode = installed.FreshNamespace
	target, err := installed.OpenTarget(path, targetContext)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, target.Close()) }()
	runner, err := target.Runner()
	if err != nil {
		return err
	}
	return runner.RunHA(ctx, cfg)
}

// s15FailoverLimit leaves the node drain's failover_limit unset unless
// -failover-limit was given: the flag's default is the Kind value, and the
// contract records none for the VM lab, so the default must not judge a lab
// drain. set holds the flags given.
func s15FailoverLimit(cfg *installed.HAConfig, set map[string]bool) {
	if (cfg.Fault == installed.FaultDrainSlaveNode || cfg.Fault == installed.FaultDrainMasterNode) &&
		!set["failover-limit"] {
		cfg.FailoverLimit = 0
	}
}

// soakFlags refuses a soak given a length of zero or less, which is never read
// as no soak, and a check interval given without a soak. set holds the flags
// given.
func soakFlags(cfg installed.HAConfig, set map[string]bool) error {
	if set["soak-duration"] && cfg.SoakDuration <= 0 {
		return errors.New("-soak-duration must be positive")
	}
	if set["soak-check-every"] && !set["soak-duration"] {
		return errors.New("-soak-check-every needs -soak-duration")
	}
	return nil
}
