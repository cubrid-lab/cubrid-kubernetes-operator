# ADR-0007: Backup execution model

## Status

Accepted (POC-gated) — tracked in issue #7

The execution model, division of labor, artifact model, and CR shape are
accepted; the CUBRID backup mechanics, large-artifact/upload behavior,
and restart recovery are confirmed by the POC checklist below.

## Context

How a CUBRID backup is executed and where the artifact lands shapes the
`CubridBackup` CR, the reconcile flow, and how ADR-0006 rebuild seeds a
slave. The project explicitly does **not** presume that a Kubernetes Job
+ RWO PVC is impossible; the model is decided by design + POC.

## Constraints

Grounded in CUBRID 11.4 + prior ADRs:

- `cubrid backupdb database[@host] -D <dest> [-C|-S] [-l level]`. `-D` sets
  the output directory; `database@host` can target a host in a multi-host
  `databases.txt`; output lands on the host running (or targeted by) the
  backup process. In HA, backups are typically taken on the master, but a
  **slave backup is possible** to reduce load. The official image ships
  `backupdb.sh`.
- DB PVC is **ReadWriteOnce** — a Job pod cannot co-mount it while the DB
  pod holds it.
- ADR-0003 already provides an in-pod Instance Manager with local CLI
  access, `/v1/backup`, idempotent operations (`Idempotency-Key`), and
  PVC-durable operation records reconstructed from durable facts.
- ADR-0005: master is runtime-decided; prefer not to add load to it.
- ADR-0010: backup is per-database (exactly one DB in v1alpha1).
- ADR-0006: rebuild reuses backup+restore to seed a slave — the artifact
  must be restore-trustworthy and consumable without the source pod.

## Options

- **A — Kubernetes Job runs `backupdb`.** Weaker locality; RWO
  ambiguity; the Job would need CUBRID binaries/config/auth/credentials/
  retry/status/cleanup/durability — duplicating ADR-0003.
- **B — Instance Manager runs `backupdb` locally** in the selected DB
  pod (data/config/HA context already present), stages, uploads.
- **C — Hybrid Job + Instance Manager.** Two control planes for one
  safety-critical operation.

## Decision

```mermaid
sequenceDiagram
    participant C as Backup controller
    participant M as Selected manager
    participant S as Object storage
    C->>M: Request full backup
    M->>M: Stage database backup
    M->>S: Upload artifacts and write manifest last
    C->>M: Poll operation
```

Selected: **Option B.** CUBRID backups in v1alpha1 are **Instance
Manager-executed, object-storage-backed, single-shot full backups.**

Time limit. The Instance Manager ends a backup, `backupdb` and the upload
together, after two hours and reports it `Failed`. The limit can be changed
for all clusters of an operator with its flag
`--instance-manager-backup-timeout` (a duration such as `6h`), which the
operator passes to the DB Pods as `IM_BACKUP_TIMEOUT` (#341). It is part of
the Pod template, and the StatefulSet replaces no Pod by itself: a member
uses a changed limit once its Pod was replaced. How long a backup of a given
size takes on the reference environment has not been measured.

Single-shot also means that the spec of a `CubridBackup` cannot be changed
once it exists (#283): the operator addresses the backup by one idempotency
key, so a changed database, cluster, target or destination would be a
different request under the same key. Another backup is another
`CubridBackup`. Labels, annotations and the status stay writable.

The operator creates/reconciles a `CubridBackup`, **selects a target DB
pod** (preferring a healthy caught-up standby), and invokes that pod's
Instance Manager `POST /v1/backup` via the ADR-0003 idempotent operation
contract. The operator **never** shells into pods or runs `backupdb`
itself. A Kubernetes Job is **not** in the v1alpha1 critical path
(reserved for future retention/verification/copy/offline-restore work).

### Division of labor

- **Operator:** watch/validate `CubridBackup`; resolve target via
  ADR-0005 role/health; call `/v1/backup` with
  `Idempotency-Key = cubridbackup:<ns>:<name>:<uid>` (as implemented, no
  attempt part; `idempotencyKey` in `internal/controller/cubridbackup_controller.go`); poll
  `/v1/operations/{id}`; update CR + cluster-level backup summary.
- **Instance Manager:** create a durable operation record; run
  `backupdb.sh` / `cubrid backupdb` locally; capture command/db/role-at-
  start/timestamps/exit/logs/path/size/checksum; upload artifact +
  manifest; mark terminal **only after upload + manifest validation**;
  clean attempt-scoped staging.
- **Object storage:** canonical artifact source of truth.

### Target selection

`target.preference: PreferStandby | StandbyOnly | PrimaryOnly` (default
`PreferStandby`). Filter to Ready pods with a reachable manager, healthy
CUBRID, and known ADR-0005 role; prefer the **most caught-up slave**
(ordinal tiebreak). `PreferStandby` falls back to master **only on fresh,
unambiguous HA evidence** — `PrimaryResolved=True`, no `FencingRequired`,
no ambiguous/incomplete primary observation (ADR-0005) — so backup load
never lands on a suspected master during unsafe failover evidence; it
records `fallbackUsed: true`, `targetRole: master`, reason
`MasterFallbackSelected`. `StandbyOnly`
waits if no slave is eligible. As implemented (#291,
`internal/controller/backuptarget.go`), a slave is eligible for a new
selection only on fresh evidence that it follows the master: it is
authoritatively observed as a slave in this reconcile's observation, its
log applier was read in the same observation, it applies the log of the
resolved primary, it has failed no change (`failCount` 0), and neither
the stall series that reading continues nor the series of its copy of the
primary's log not growing (`notReceivingSince`, POC-41; both from the
cluster status' replication history, the copy read against the master's log
end in the same observation) has reached the 60 s stall window of
`ReplicationHealthy`. A copy that receives nothing leaves no page waiting to
be applied, so the apply stall alone would keep such a slave. A slave is
therefore eligible only with evidence that its copy receives the master's
log: the end of its copy must have been read in the same observation, as it
is read with the applier's counters, and when the master's own log end was
not read, the copy's end must lie past the one in a stored reading of the
same source taken no longer than the 60 s stall window ago. A slave without
that evidence is not eligible. The status keeps a copy's end only while pages
of the master's log wait to be copied, so a caught-up slave has no stored
reading to have grown from: in an observation that did not read the master's
log end, it is not eligible. The master's log end is missing when
`applyinfo -r` on the master fails or does not answer within its budget,
when the master's server is not active, and always with an Instance Manager
that does not report it (older than #624). So that one missed reading does
not put a whole backup on the master, `PreferStandby` waits
(`PrimaryLogEndNotRead`, asked again every 10 s) while a slave is excluded
only because the master's log end was not read, and falls back to the master
(`MasterFallbackPrimaryLogEndNotRead`, `fallbackUsed: true`) once 30 s have
passed since the first reconcile that waited for this reason. That time is
recorded in `status.primaryLogEndNotReadSince`, so a requeue or an Operator
restart neither restarts nor loses the wait, and a backup that first waited
for something else, such as a primary that was not resolved, still gets the
whole 30 s. A selection that ends for any other reason clears the time, and
a later wait for the master's log end starts again with the whole bound;
each such wait is bounded, and between two of them the backup either waits
for that other reason or proceeds. With an Instance Manager that never
reports the log end, a `PreferStandby` backup therefore runs on the master
after that delay. A slave excluded for another reason as well does not hold
the selection. Eligible slaves are ordered by the log pages waiting to be
applied (`delayedPages`), then by ordinal.
Standbys are not also ranked by the log pages still to be copied
(`copyDelayedPages`, the copy gap), as decided on
[#291 on 2026-11-17](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/291#issuecomment-6935713406).
Whether `delayedPages` overlaps the copy gap has not been observed on an
engine, so a ranking built on the gap would choose standbys by an unqualified
signal. A standby whose copier receives nothing is already left out by the 60 s
`notReceivingSince` rule. To revisit this, add a POC under `docs/poc/` that
shows what a comparative signal measures. Missing evidence never counts as
caught up: a slave whose applier or copy's end could not be read is not
eligible, and no slave is eligible while the primary is not resolved, so
`StandbyOnly` waits (`NoHealthyStandby`) and `PreferStandby` falls back to
the master only under the rule above. That also holds when the applier cannot be read at all,
because the Instance Manager is older and reports no replication or because
`applyinfo` timed out under load: that slave is not eligible, so
`PreferStandby` then falls back to the master. A `failCount` greater than 0
excludes a slave for as long as the applier's counter keeps it. A long transaction on the master can keep pages waiting
with nothing applied and so exclude a slave that is not behind (#249); that
only moves the backup to another slave or to the master fallback. A member
the HA bootstrap has not recorded as holding the database
(`status.databases[].seededMembers`, ADR-0010) is never eligible as a slave
(#768), and when the resolved master is such a member, neither `PrimaryOnly`
nor the fallback of `PreferStandby` takes it: it may lack what an earlier
master committed, so the backup waits with `MasterNotSeeded` and no other
member is taken in its place (#770). This refusal is part of the selection,
so it comes before the hold on the master's Instance Manager checks
(ADR-0013), which is asked only of a selected master; after the wait for the
master's log end the backup stays on it rather than waiting again. Once the
bootstrap completed
(`status.databases[].haConfigured`) every member counts as recorded: the
bootstrap records that only after it seeded every member, also for a cluster
whose status predates `seededMembers`. A target
already recorded is not judged again on its replication (an earlier dispatch
to it may run); it must still be authoritatively a slave. Pod readiness is
not evaluated, and the `FencingRequired` check has no input because no step
sets that Condition.
**Backup on master is allowed** (fallback,
health-checked) but not preferred. If all roles are `unknown`: single
instance → allow with reason `RoleUnknownSingleInstanceFallback`; HA
cluster → fail for `PreferStandby` (avoid accidentally loading the true
master when role discovery is broken).

As implemented, the operator writes the selected `targetInstance`,
`targetRole` and `fallbackUsed` to status before it calls `/v1/backup`, and
does not call it when that write fails. A call whose response is lost may
still have started the backup, so a recorded target is never replaced by a
new selection. `target.preference` is read only for the first selection; a
later change to it does not move a backup whose target is already recorded.
The call is retried only on that target, with the same idempotency key, and
only while the target is still eligible for its recorded `targetRole`:
`slave` must still be an authoritatively observed standby, `master` the
resolved primary, and `unknown` the only member of a single-instance cluster.
Otherwise the backup stays `Pending` with reason `RecordedTargetNotEligible`
and no other member is started (#288).

The wait on a recorded target is bounded (#365). With the target the
operator records `status.targetRecordedAt`, in the same status write and
before the call; a target recorded by an earlier operator without it is
given the time it is first seen, so the wait is never cut short. While the
recorded target is not eligible, or the cluster no longer has
`spec.objectStorage` (reason `ObjectStorageNotConfigured`), the operator does
not send the start to it; it asks it, with `GET /v1/operations?idempotencyKey=<key>` (ADR-0003), which
only reads the operation store, whether it holds the backup's operation. An
operation it holds is recorded in `status.operationRef` and polled to its
end like any other. A start the target answers 409 (its store holds the
key for another request body, or another operation runs on the database)
is followed by the same lookup at once. Thirty minutes after `targetRecordedAt` without a known
operation, whatever kept the start from being taken (an ineligible target,
an unreachable manager, a 412 or a 409), the start is not sent again and the
target is asked once more. An operation it holds is followed; when it holds
none, the backup ends `Failed` with reason `RecordedTargetNotStarted`, and
nothing runs. When it cannot be asked (no answer, a refused token, a manager
without the lookup or without a store), the backup ends `Failed` with reason
`RecordedTargetUnverified`: a backup may still run on that member and upload
under this backup's prefix, and the message names the member to check. In
neither case is another member started, then or later. The bound is not the
time a backup takes: an adopted operation is polled until it ends. While its
member is reachable the Instance Manager's backup time limit
(`IM_BACKUP_TIMEOUT`, default 2h) ends it; while the member does not answer,
the operator keeps polling until it does. A member that answers that it
holds no record of the recorded operation (`404` on
`GET /v1/operations/{id}`, for example after its operation store was lost or
replaced) is told apart from one that does not answer (#457): the backup
reports `RecordedOperationMissing` and waits 30 minutes from
`status.operationMissingSince`, which only a read of the operation clears,
so an operator restart or a failure to ask in between does not reset it.
Then the backup ends `Failed` with reason `RecordedOperationLost`, naming the
member and the operation. A missing record does not show that the work
ended, so the reason says that a backup may still run there and upload under
the backup's prefix; the backup is not started again, on that member or
another, and no artifact is recorded. It covers a
member restart or a failover and its settling, and an operator who restarts
a Pod to apply `spec.objectStorage`. Limit: a start delayed in the network
beyond the bound and the lookup could still be taken after the backup ended
`RecordedTargetNotStarted`; it writes only under this backup's own prefix,
which no other backup uses (#337 covers a second writer of one prefix).
The times of both bounds are taken from the operator's clock, stored in
status and compared with the operator's clock later; operator processes
whose clocks differ move the bound by that difference.

The cluster a backup names (#289). A backup whose cluster is not found is not
failed at once: the cluster may be created a moment after the backup, or the
operator may read from a cache that does not hold it yet. The backup stays
`Pending` with reason `ClusterNotFound` for at most ten minutes from its
creation, and starts when the cluster is there; after that it is refused
with the same reason. With the target the operator records the cluster's UID
in `status.clusterUID`, before anything is started. From then on a cluster
that is gone ends the backup as `Failed` with reason `ClusterDeleted`, and a
cluster of the same name with another UID ends it with `ClusterReplaced`: no
member of the new cluster is asked about the old backup. Every backup that
ends, also one that was refused, has `status.completedAt`.

### Artifact and upload model

- `backupdb` writes to a **dedicated backup-staging directory**
  (`/var/lib/cubrid/backup-staging/<backup-uid>/<attempt>/`), logically
  separate from DB data, on the PVC in v1alpha1 (optional dedicated
  staging volume later).
  As implemented, the Instance Manager accepts a destination only when it is
  one directory directly below its staging root (`IM_BACKUP_STAGING_ROOT`,
  default `/var/lib/cubrid/backup-staging`), which is what the operator
  sends (`<root>/<backup-uid>`, or `<root>/seed-<cluster-uid>[-<member>]`
  for a seed backup). The operation stages in a directory of its own below
  that destination, named after its operation ID
  (`<root>/<destination>/<operation-id>/`), which plays the per-attempt
  role above: every retry is a new operation. The manager creates it empty,
  together with the destination and the staging root when the volume does
  not have them yet, before `backupdb` runs: the command does not create
  its destination (POC-12). `backupdb -D` names that directory, the
  operation record carries it as `stagingDir`, and the manifest carries the
  `operationID`. Only regular files in that directory are uploaded; a
  symbolic link, named pipe or device fails the backup (#203). Nothing else
  in the destination is uploaded, so a file that an interrupted attempt
  left never enters a later manifest. The operation removes its directory,
  and the destination once it is empty, when it fails or completes.
  The file of `backupdb -C` is written by `cub_server`, outside the
  utility's process group that a cancellation ends: after the group was
  killed, `cub_server` kept the file open for about 0.3 to 2 s, then removed
  it or left it at its full size (POC-27). A failed backup therefore removes
  its directory only once no process holds a file below it, read from
  `/proc/<pid>/fd` (the manager runs in the CUBRID container as the same
  user as `cub_server`), and looks again every 200 ms for up to 30 s,
  15 times the longest hold seen, and inside the stop's wait for the
  operations. A directory still held after that is kept as it is, never
  uploaded or reused, and the operation's failure reason says so (#469). A
  CUBRID process (`cub*`) whose open files cannot be read, or a process list
  that cannot be read, counts as a holder (fail closed); a process of
  another user, or one of the same user that does not let its files be
  read, is not one CUBRID started for the backup and is skipped. The
  manager never signals `cub_server` for this.
  Ownership of the staging (#275): an entry of a destination belongs to a
  live operation when it is named after an operation that the store records
  as not ended, or whose record cannot be read, or when a process holds a
  file in it, or its holders cannot be told (#469); an entry that is a link
  is not followed and never counts as held. A request whose destination
  holds an entry of a live operation of another request is answered 409
  with "the backup staging destination is owned by another operation that
  is still running" (`ErrBackupStagingInUse`), before anything is recorded,
  run or removed; the operator treats it like any other start conflict and
  tries again. Before an operation creates its directory it removes the
  other entries of the destination: directories of operations that have
  ended or that the store does not know, and files an earlier manager
  staged directly in the destination. When the manager starts it removes
  the same from every destination directly below the staging root and
  then the destinations left empty; a destination with an entry of a live
  operation, or of one whose record cannot be read, is left untouched. A
  destination kept because a record or the destination itself cannot be
  read stays blocked until it is repaired, so it is logged as a warning
  naming the destination (and the operation ID). A destination that cannot
  be read fails a request with the read error, never as a 409.
  Neither removal follows a link, and neither reaches outside the root.
- **Stage then upload** (not pure streaming) is the safe baseline;
  preflight free-space check, per-attempt directory, refuse concurrent
  backups per pod, delete staging only after upload+checksum+manifest
  succeed, GC stale failed attempts by age/status.
- **Object storage** (S3-compatible) is canonical:

  ```text
  s3://<bucket>/<prefix>/<cluster-uid>/<database>/<backup-uid>/
    attempt-<fresh-upload-id>/
      manifest.json      # written LAST = atomic completion marker
      backup/<cubrid files>
  ```

Each ordinary upload generates a fresh cryptographically random 128-bit ID,
including a retry after its operation store was lost or an operation ID was
reused. Its whole artifact is below `attempt-<32-hex-id>/`. The returned
manifest URI is recorded in the operation and `CubridBackup.status.artifact`;
consumers use that exact URI, never infer one from the requested parent prefix.
There is no manifest pointer at the parent and no last-writer selection. Two
concurrent attempts may both complete at distinct URIs without modifying each
other. An incomplete attempt has no completed manifest; failed, cancelled or
ambiguous uploads leave their remote attempt objects in place and never remove
another attempt. Remote attempt retention/garbage collection requires an
explicit separate policy. Legacy manifest-v1 URIs and the relative
`backup/<original filename>` layout remain readable without a schema change.
The manager, not a caller-supplied operation ID, generates the upload ID.
A new Operator with an older Instance Manager does not acquire this protection:
the updated Instance Manager must be deployed before claiming immutable ordinary
artifacts. Deploy the updated Operator before updating Instance Managers: an
older Operator omits `seed: true`, so a new manager would isolate its seed
upload while the old controller tried to restore the obsolete stable location.
Use the matching controller for HA seeding; for a rollback, revert the Instance
Managers before reverting the Operator. The ordinary-artifact protection is
absent again on the old manager. There is no version-negotiation guarantee for
mixed controller/manager versions. Existing artifact URIs do not move.

The HA seed exception below uses explicit `upload.seed: true`, supplied by the
bootstrap controller. A seed upload is accepted only with master source
metadata and the clean suffix `<cluster-uid>/seed[-<artifact>]/<database>`;
ordinary `CubridBackup` destinations end in their backup UID and cannot use
that mode. The seed backup of an accepted member rebuild (`upload.rebuild`)
goes only to `<cluster-uid>/rebuild-<operationID>/<database>`, never to the
bootstrap's seed location (ADR-0003). This is authenticated request metadata, not independent proof of
the caller's identity as a controller or the engine's actual role. The stable
seed prefix and restore request body remain unchanged, preserving restore
takeover/idempotency. An older recorded seed backup request without the field
can conflict by hash; the existing 409 lookup adopts its recorded operation
instead of dispatching another one. The earlier manager/seed artifact behavior
remains a compatibility consideration, separate from ordinary artifact safety.

- **ADR-0006 rebuild consumes the object-storage manifest** (download +
  verify checksum/manifest before restore), **not** a direct
  master-PVC→slave-pod transfer — durable, auditable handoff independent
  of source pod availability. Consistency with ADR-0006 (seed only from
  the resolved master): rebuild must consume a manifest **whose recorded
  source role is the resolved master** — it does **not** silently reuse an
  arbitrary standby-created `CubridBackup` manifest. Reusing a
  standby-created manifest for rebuild is deferred until a POC proves
  equivalence and ADR-0006 is updated.
- **Artifact trust:** restore/rebuild must **reject** any manifest whose
  `database`, `clusterUID`, `cubridVersion`, `level`, or expected
  source-role policy does not match the intended operation, in addition to
  per-file checksum validation. As implemented (#276), the Instance
  Manager checks this at the restore boundary, before anything is
  downloaded into staging, registered in `databases.txt` or run: every
  restore takes only a full backup (`level` 0) of the request's database
  and engine version; a seed restore (`seedFromMaster`) takes only a
  backup whose manifest declares that master as `sourceInstance` and
  `master` as `sourceRole`, and, when the request carries
  `expectedClusterUID` (the operator always sends it for a seed), whose
  `clusterUID` is that cluster's. A restore for an accepted member rebuild
  (`rebuild`) also takes only a backup whose manifest carries the same
  rebuild operation ID and token (ADR-0003). A restore into a new cluster takes
  another cluster's full backup from a standby or the master. The engine
  version is compared by series (ADR-0011): the manifest's `cubridVersion`
  is the full version the backup's member read from `cubrid_rel`, a backup
  is refused when that version is unknown or not of the declared series,
  and a restore is refused when the restoring member's own engine is
  unknown, or when it, the declared version and the manifest's version are
  not of one series. A `PVC` destination (reserved; not run, see below) is
  **not eligible** for ADR-0006 rebuild or disaster recovery.
- **Source role (#755):** the manifest's `sourceRole` is the role the
  source member reports from `cubrid heartbeat status` when the backup
  starts, the same reading as `/v1/role`, not the role in the request. A
  request naming `master`, `slave` or `replica` is compared with it, for up
  to 30 s, since a failed read or a state that passes in seconds shows no
  change of role and a refused seed backup uses up a bootstrap attempt. A
  reading that does not match by then fails the operation before `backupdb`,
  with a reason naming both roles, so no manifest is written and nothing is
  uploaded; a role that cannot be read fails it the same way and never
  passes as the requested one. A request naming `unknown` or nothing claims
  no role: it takes one reading, which a standalone member, having no HA
  role, gives as `unknown`. A master whose server is not active yet is
  `master`, which is the member a new cluster's first peer is copied from
  (POC-13). The role is read again after `backupdb`. For a backup that
  started as `master`, and for every seed backup, a role that differs then,
  or cannot be read within the same 30 s, stops the upload: a master demoted
  while `backupdb` ran may hold acknowledged writes the cluster no longer has
  (POC-52), and a seed is followed as the master's log. A backup that
  started as `slave` or `replica` and is not a seed is uploaded with the role
  observed at the start even when the second reading differs, and the change
  is only logged (`backup_role_changed`); neither the operation nor the
  manifest has a field for it. That is the trade: a standby that CUBRID
  promotes near the end of a long `PreferStandby` backup still leaves a
  consistent backup of a standby, and discarding it would lose the backup
  for good, since a `CubridBackup` is never started again; in exchange the
  manifest does not show that the role changed during the backup. The second
  reading only narrows the window: a role that changes and returns between
  the readings, or changes after the second, is not seen, so a manifest
  states the role at the start and does not state that it held for the
  whole backup. A `CubridBackup` that fails this way ends `Failed`
  (`BackupFailed`, with the member's reason) and is not moved to another
  member; a new `CubridBackup` selects again from the roles of that moment. A
  seed backup that fails this way ends the bootstrap attempt. For a member
  after the first peer, the next attempt selects its source again from the
  observed roles. The first peer is always copied from the member that holds
  the database, so its next attempt asks that member again, and after the
  third failed attempt the database is `Failed` and needs a person. A
  manifest written by an older Instance Manager,
  and every backup taken by one, still carries the requested role; the
  request and the operation's answer did not change, so the two sides
  interoperate as before (ADR-0013).

### `CubridBackup` CR (v1alpha1)

```yaml
apiVersion: database.cubrid.io/v1alpha1
kind: CubridBackup
spec:
  clusterRef: { name: example }
  database: demodb            # explicit even though v1alpha1 has one DB
  target: { preference: PreferStandby }
  level: Full                 # enum; maps to CUBRID level 0. No 1/2 in v1alpha1
  destination:
    type: ObjectStorage       # S3-compatible; only durable production dest
    objectStorage:
      provider: S3Compatible
      bucket: cubrid-backups
      prefix: prod/example
```

- **Object storage is set per cluster, not per backup** (#99):
  `CubridCluster.spec.objectStorage` carries the endpoint, optional region,
  an `insecure` switch for development stores, and `credentialsSecretRef`, a
  Secret in the cluster's namespace with the keys `accessKey` and
  `secretKey`. The operator passes them to the DB Pods as environment
  (`IM_S3_*`), the credentials as Secret references it never reads, so the
  rule that credentials come only from the manager's environment holds. A
  backup names only bucket and prefix; `spec.objectStorage.bucket` and
  `prefix` are for the artifacts the operator creates for itself, the backup
  an HA cluster's members are seeded from (ADR-0010). Changing the endpoint or the
  credentials takes effect when the Pods restart. A backup to object storage
  on a cluster without the setting is not started
  (`ObjectStorageNotConfigured`).
- **The target Pod must run with those settings** (#290). The manager reads
  them from its environment when it starts, and under the `OnDelete` update
  strategy a Pod started before `spec.objectStorage` was set or changed keeps
  the old environment until it is deleted. Before dispatching, the controller
  compares the `IM_S3_*` environment of the selected Pod with the cluster's
  `spec.objectStorage`; on a difference it starts nothing, records no target,
  and waits with `Ready=False`, reason `ObjectStorageNotApplied`. After 30
  minutes of this wait without interruption, counted from the first
  reconcile that found it (`status.objectStorageNotAppliedSince`), the
  backup ends `Failed` with reason `ObjectStorageWaitExpired`, with nothing
  started on any member (#365). A backup that waited for another reason
  before gets the whole 30 minutes. A reconcile that finds no safe target,
  or a cluster without `spec.objectStorage`, clears the time, and the bound
  starts again the next time a Pod without the settings is selected. So
  this bound is not a limit on how long a backup stays `Pending`: a backup
  that goes back and forth between this wait and the wait for a safe target
  faster than every 30 minutes stays `Pending`. Nothing is dispatched
  meanwhile. The wait for a safe target and `ObjectStorageNotConfigured`
  (with no target recorded) are not bounded; that is outside #365. The HA seed backup's wait on its source
  (`BootstrapReady`, ADR-0010) is not bounded by this: it is a step of the
  cluster's bootstrap, not a `CubridBackup`. To let the backup go on, restart the Pod (one at a
  time, standbys first, while no backup or restore runs on it) so that it is
  recreated with the cluster's settings. A target that is already recorded is
  not compared: the earlier dispatch to it may have been accepted with its
  answer lost, so the request is sent to it again and returns the operation
  that runs; only the manager's 412 below holds it. The limit of this: when
  a target is recorded but the first dispatch never reached the manager (a
  network error or a 503) and `spec.objectStorage` changed before the retry,
  the retried request runs `backupdb` with the Pod's old settings, so the
  backup fails at the upload or lands in the previous store, and the
  artifact URI does not name the endpoint. The value of the credentials Secret
  is not compared, because the operator does not read it: a Secret whose keys
  changed also needs the Pods restarted, and that is not detected. The
  manager checks again before `backupdb` runs: a request without an upload
  bucket is answered 400 and a manager started without an endpoint 412, with
  no `backupdb` run and no operation recorded; the controller reports the
  412 as `ObjectStorageNotApplied` as well, bounded like any wait on a
  recorded target.
- **Full backups only** (`level: Full` → CUBRID level 0); no incremental
  chains in v1alpha1.
- **Single-shot only**; scheduling is a future separate API
  (`CubridBackupSchedule` / external CronJob creating `CubridBackup`), so
  the execution API stays stable.
- `destination.type: ObjectStorage` is the only destination a backup is run
  for. `PVC` is reserved: it has no execution path, so a backup to it is
  ended before any member is called (`Failed`, `Accepted=False` and
  `Ready=False` with reason `UnsupportedDestination`), also when its cluster
  is not found. It would not be durable enough for HA rebuild / DR either.
  Upgrade note: a PVC backup whose operation an earlier operator started
  (`status.operationRef` set) is polled to its end. One whose target was
  recorded but whose operation was not (a lost dispatch answer) is ended as
  `UnsupportedDestination` although `backupdb` may still run on the target;
  that backup would have failed at the upload either way, and the manager
  removes its staging directory when it fails.
- The destination bucket and prefix follow the `manifestUri` rules of
  ADR-0008 (#437), so the artifact URI a backup reports is one a recovery
  accepts; the API server refuses others. A backup an earlier release stored
  with another one, and that was not sent to a member yet, is ended before
  any member is called (`Failed`, `Accepted=False` and `Ready=False` with
  reason `InvalidBackupDestination`). One already sent to a member is
  followed to its end.

### Idempotency & resumability

Durable operation states on the DB PVC: `Pending → RunningBackup →
Uploading → Completed | Failed | CleaningUp`. Operator restart → re-poll
by operation ref / idempotency key. Manager restart → reconstruct from
records + filesystem facts. **Successful `backupdb` ≠ successful backup**
— success requires upload + checksum + `manifest.json`. Never overwrite a
completed ordinary artifact; retries have distinct artifact URIs. A seed backup
of an HA member (ADR-0010) is the exception: its place names the source and the round, not
the attempt, so a retry's seed backup replaces the earlier attempt's at the
same place, and a seed restore retry that takes over the data the earlier
attempt already restored takes no new seed backup at all (ADR-0008, #463).
Restore/rebuild trust an
artifact **only** if `manifest.json` exists and validates all listed
objects (per-file hashes + metadata: CUBRID version, db, level, source
cluster UID/instance/role, timestamps).

### Status & conditions

`CubridBackup.status`: `phase` (Pending|Running|Uploading|Completed|
Failed), `operationRef`, `targetInstance`, `targetRole`, `fallbackUsed`,
`targetRecordedAt`, `objectStorageNotAppliedSince`, `primaryLogEndNotReadSince`, `startedAt`/`completedAt`, `artifact{uri(→manifest), manifestDigest,
sizeBytes, cubridVersion, database, level}`, `conditions`
(`Accepted`/`Ready` with open-ended reasons: `StandbySelected`,
`MasterFallbackSelected`, `NoHealthyStandby`, `MasterNotSeeded`, `BackupRunning`,
`UploadRunning`, `BackupCompleted`, `BackupFailed`, `ChecksumMismatch`,
`InsufficientStagingSpace`, `InstanceManagerUnavailable`,
`InstanceManagerTokenRefused`, `InstanceManagerOperationInProgress`,
`InstanceManagerStagingInUse`, `InstanceManagerRequestConflict`,
`InstanceManagerConflict` (a 409 by the cause its code names, ADR-0003; each
waits on the recorded target like any refused start),
`InstanceManagerOperationRecordUnreadable` (a 500 `OperationRecordUnreadable`:
the member holds an operation record it cannot read; waits like an
unavailable member, #481),
`InstanceManagerRequestRefused` (a start refused as a request, 400, 413 or
422, ADR-0003: the backup ends `Failed` unless the target holds an
operation of it, and waits within the bound while that cannot be asked),
`ObjectStorageNotConfigured`,
`ObjectStorageNotApplied`, `UnsupportedDestination`, `InvalidBackupDestination`,
`RecordedTargetNotEligible`,
`RecordedTargetNotStarted`, `RecordedTargetUnverified`, `ObjectStorageWaitExpired`,
`RecordedOperationMissing`, `RecordedOperationLost`,
`ArtifactUnverified` (the target answered `Completed`, but the operation is
not the recorded backup operation, or its artifact lacks a manifest URI of
the form a recovery accepts, the manifest digest or the backup's database:
the backup ends `Failed` with no artifact and is not started again, #841),
`ObjectStorageUnavailable`). Cluster-level: `BackupReady`
(True/False/Unknown) + `lastSuccessfulBackupRef`/artifact summary. As
implemented, `ChecksumMismatch`, `InsufficientStagingSpace` and
`ObjectStorageUnavailable` are not produced (a backup operation that fails on
the member ends `Failed` with `BackupFailed` and the operation's reason in
the message), and the cluster has no
`BackupReady` Condition and no backup summary in its status.
**Backup state must not be conflated with cluster/HA readiness.**

## Consequences

### Positive

- Reuses ADR-0003's durable in-pod executor; no new control plane.
- Standby-preferred, master-fallback keeps all cluster shapes
  backup-capable without destabilizing the master.
- Object-storage manifest gives a durable, auditable, pod-independent
  artifact reusable by ADR-0006 rebuild.

### Negative

- DB pods need object-storage credentials (mitigated by scoped Secret +
  NetworkPolicy).
- Stage-then-upload needs backup-staging space on the PVC (preflight +
  GC).
- Full-only / single-shot defers incremental and scheduling.

## Validation (POC checklist)

1. Local in-pod `backupdb`/`backupdb.sh` — env, paths, permissions,
   output layout.
2. Slave backup — load impact, correctness, restore viability, no
   replication destabilization.
3. Master fallback — impact under load; artifact valid.
4. `database@host -C` semantics — where files land (documents why Job is
   not primary).
5. RWO / Job feasibility — validate the rejected model, not the default.
6. Staging space — artifact size vs DB size; insufficient-space failure;
   partial cleanup.
7. Object-storage upload — S3 multipart for large files; creds/TLS/retry.
8. Manifest + checksum — corrupt/delete an object → restore refuses.
9. Operator restart mid-backup — resumes by operation ID; status correct.
10. Manager restart mid-backup — reconstruct → safe Failed/Unknown, never
    false success.
11. Upload interruption — no final manifest; deterministic retry/cleanup.
12. End-to-end restore — artifact restores into a fresh pod/cluster.
13. **ADR-0006 rebuild end-to-end** — slave rebuild from an
    object-storage backup rejoins HA.
14. Concurrent op exclusion — backup vs restore/rebuild/backup rejected or
    queued (ADR-0003 policy).
15. Role change during backup — source role recorded at start; outcome
    conservative.

The focused storage-publication regression is opt-in:

```sh
CUBRID_TEST_S3_ENDPOINT=127.0.0.1:<port> \
CUBRID_TEST_S3_ACCESS_KEY="$TEST_ACCESS_KEY" \
CUBRID_TEST_S3_SECRET_KEY="$TEST_SECRET_KEY" \
go test ./internal/instancemanager -run '^TestUploadBackup_RealS3$' -count=1 -v
```

Use a dedicated loopback S3 service; the test refuses non-loopback targets,
creates a uniquely named bucket and removes only that bucket and its objects.
It interleaves two uploads before either manifest, verifies both artifacts and
original restore filenames, and injects a lost result after the backend stored
a manifest. This establishes the object-store publication boundary. It does
not execute `backupdb`, replace a PVC or certify the integrated #88 scenarios.
The ordinary unit suite covers data/verification/manifest failures, a reset
operation store, legacy artifacts and the explicit seed exception.

## Revisit When

- Full backup/restore/rebuild proven → add incremental (`level` 1/2 with
  chain validation/retention).
- Recurring policy needed → separate `CubridBackupSchedule` API.
- POC shows in-pod upload is unacceptable → optional Job upload helper.
