# ADR-0006: Node join, rejoin, and rebuild

## Status

Accepted (POC-gated) — tracked in issue #6

The per-instance lifecycle state machines and operator posture are
accepted; CUBRID reload/seed/catch-up mechanics are confirmed by the
POC/E2E checklist below.

## Context

Adding a slave, recreating a pod with its PVC intact, and rebuilding
after PVC loss are distinct lifecycle operations with different state
machines. Treating them as ordinary StatefulSet replica changes would
corrupt HA semantics, destabilize the current master, or start divergent
data as authoritative.

## Constraints

Grounded in CUBRID 11.4 + prior ADRs:

- Slaves are seeded from the master (`ha_make_slavedb.sh` or
  backup+restore). A new member needs matching `cubrid.conf` /
  `cubrid_ha.conf` (identical `ha_node_list` / `ha_db_list`) before
  starting HA processes.
- **Failback is not automatic**; a returning former master may hold
  divergent data (ADR-0005).
- All HA nodes must share an identical `ha_node_list`; CUBRID 11.4
  documents it as dynamically modifiable via **`cubrid heartbeat
  reload`** (to be POC-confirmed) — so membership changes must use live
  reload, **not** a StatefulSet rolling restart (restarting the master
  can trigger failover, violating ADR-0005).
- ADR-0001 (roles), ADR-0010 (operator owns createdb/seed; never
  auto-drop), ADR-0004 (stable per-ordinal identity/PVC), ADR-0003
  (Instance Manager idempotent, PVC-durable ops), ADR-0005 (never
  promote/failback; write quarantine on ambiguity), ADR-0007/0008
  (backup/restore execution, referenced not re-decided here).

## Decision

```mermaid
flowchart TD
    A["Inspect member identity and volume"] --> B{"Approved replacement and verified seed source?"}
    B -->|Yes| C["Restore replacement and check HA catch-up"]
    B -->|No| D["Hold suspicious storage for review"]
```

> Manage every member through an **explicit, durable, resumable
> lifecycle**. A pod being `Running`, a PVC existing, or a replica-count
> increase is **not** sufficient to mark a member usable. Seed/rebuild
> only from the currently resolved master in v1alpha1; keep all
> bootstrap/rebuild targets **quarantined** until restored, HA-configured,
> started, and caught up; treat ambiguous PVC data or former-primary
> rejoin as **blocked/manual**, never automatic recovery; never
> destabilize the current master.

A member is usable only when the operator and Instance Manager agree: PVC
data identity is valid for this cluster/DB/member; the member has the
desired config; **all existing members share the desired `ha_node_list`**;
HA processes run; and `/v1/ha/status` reports the expected standby/slave
state with replication lag within threshold for a stable window.

All operations are resumable: the operator persists intent/phase in CR
status; the Instance Manager persists local operation facts on the PVC.

### v1alpha1 scope vs future

ADR-0001 fixes the HA topology at **exactly 3 promotable members**
(`maximum: 3`) in v1alpha1. Therefore:

- **In v1alpha1 scope:** *pod recreation with PVC intact* (machine 2) and
  *PVC-loss rebuild* (machine 3) — both operate **within the fixed
  3-member topology** (rebuilding an existing ordinal, not adding one).
- **Future (out of v1alpha1):** *new slave join / scale-out* (machine 1,
  `promotableMembers: 3 → 4`) applies only once ADR-0001's
  `promotableMembers` bound is relaxed. It is specified here so the
  membership-change design is settled, but the operator does **not**
  perform it while the topology is pinned to 3.

The membership-change reload sequence below is likewise a **future**
scale-out concern; v1alpha1 rebuild/recreate keep the member's existing
`ha_node_list` entry and do not expand membership.

### State machines

**1. New slave join / scale-out** (`promotableMembers: 3 → 4`) — **future,
not v1alpha1** (see scope note above):

```text
Requested → PVCProvisioned(quarantined) → InstanceBootstrapping(inspect PVC)
→ ReplicationSourceSelected(=master) → BackupCreated(/v1/backup on master)
→ BackupTransferred → DatabaseRestored(/v1/restore/prepare)
→ HAMembershipConfigured(append to ha_node_list, reload existing)
→ ReplicationStarted(only after all report desired config hash)
→ CatchUp → Ready
```

New pods start **quarantined**: no broker/read endpoint, no heartbeat
start. If a joining member ever reports `master`/active → immediate
shutdown + `FencingRequired`/`SplitBrainSuspected`.

**2. Pod recreation, PVC intact** (no backup/restore):

```text
PodRecreated → PVCInspected(reconstruct from durable facts)
→ DataClassified → ConfigSynced(reload, not master restart)
→ HARecovered → CatchUp → Ready
```

The operator must **not** re-seed/restore over a valid existing PVC just
because the pod restarted.

**3. PVC-loss rebuild** (PVC missing/empty/operator-owned-incomplete):

```text
PVCMissingOrEmptyDetected → RebuildRequested → PVCProvisioned
→ ReplicationSourceSelected(=master) → BackupCreated → BackupTransferred
→ DatabaseRestored → HAConfigEnsured(identity already in ha_node_list)
→ ReplicationStarted → CatchUp → Ready
```

**4. Failed bootstrap** — classify failures:

- *Retryable* (source backup busy, target unreachable, transfer
  interrupted, HA status unknown, lag high): keep phase,
  `Progressing=True/RetryBackoff`, exponential backoff.
- *Blocking* (no resolved master; ambiguous/foreign PVC data;
  former-primary + another primary exists; restore integrity failure;
  HA reload cannot converge; target starts as master; retry budget
  exceeded): quarantine (`/v1/shutdown`), `Progressing=False`,
  `Degraded=True`, per-instance `Blocked`.

Never roll a half-joined member into service; never auto-drop/overwrite
PVC data unless the manager proves it owns an incomplete op by
`operationID`; if `ha_node_list` was already expanded, leave it stable and
the failed member `Blocked` (no automatic shrink).

### HA membership change (scale-out) sequence

```text
1. verify stable: PrimaryResolved=True, master known, no FencingRequired,
   no other membership op active
2. provision new ordinal quarantined (no heartbeat, excluded from endpoints)
3. seed from current master (ADR-0007 backup + ADR-0008 restore)
4. render expanded config: APPEND new member to ha_node_list (lowest initial
   failover priority); ha_db_list unchanged; write to new + existing members
5. reload existing members via `cubrid heartbeat reload` — SLAVES FIRST,
   MASTER LAST; verify /v1/ha/status + config hash after each. A partial
   reload leaves a **temporary mixed `ha_node_list`**; if a reload fails
   before the master changes, roll back the reloaded slaves to the old
   config ONLY if reload-rollback is itself POC-proven safe — otherwise
   stop and surface `HAConfigReloadFailed` with the cluster left on an
   explicitly-flagged mixed/blocked config for manual resolution. Never
   proceed to start the new member.
6. start HA on the new member only after all report desired config hash;
   verify it joins as slave/standby; then CatchUp
```

This requires Instance Manager capability to **apply rendered config
idempotently, run `cubrid heartbeat reload`, start HA idempotently, and
report the active config hash + HA process status**. These are **required
additions to the ADR-0003 `/v1/` API** (whose concrete schemas were left
POC-gated); ADR-0006 marks them required. Mounting HA config via a
StatefulSet pod-template hash that forces rolling restarts is a **breaking
trap** (restarting the master causes failover).

### Replication source selection

v1alpha1: **seed only from the currently resolved master.** Slave-as-source
is deferred until `/v1/ha/status` exposes a strong freshness/consistency
proof (`CanSeed=true`) — it adds proof obligations that conflict with the
safety bias.

### Catch-up completion criteria

A member is Ready only when ALL hold: `/v1/ha/status` role is
`slave`/`replica` (not master); local mode is standby; `copylogdb` +
`applylogdb` running/registered; replication lag < `spec.highAvailability.catchUp.maxLag`;
holds for a stable window (e.g. 2–3 consecutive polls); no pending
restore/bootstrap op; `appliedConfigHash == desiredConfigHash`. A
catching-up member may have `role=slave` but stays per-instance
`Ready=False` and is excluded from read endpoints; cluster
`PrimaryResolved` (about the master) is independent.

As implemented, there is no `spec.highAvailability.catchUp` field and no
per-member catch-up gate: a member's readiness is its Pod readiness, which
follows the Instance Manager's `/readyz` (a confirmed heartbeat role), and
the `-ro` Service selects Broker Pods, not members. A slave whose applier
applies nothing is reported by the `ReplicationHealthy` Condition, which
`HAReady` follows: `HAReady` is `False` with the replication's reason while a
slave does not apply the master's log. In a cluster of more than one member
`HAReady` is `True` only when every member other than the primary is
observed as a slave and applies; a member not observed as a slave makes it
`Unknown` (`ReplicasNotObserved`), and only a single-member cluster is ready
on its resolved primary alone. A slave whose applier could not be read, or a
member whose role was not observed, keeps `HAReady` as it was for up to 60
seconds after its last reading or answer, then makes it `Unknown` (#249;
docs/observability.md). Readiness of the
members and the endpoints do not depend on it.
The stall is judged by the applier's position in the copied log (`Final
LSA`, which the Instance Manager reads with `cubrid applyinfo -a -v`), not
by its counters, which move only when a transaction commits (#249,
docs/poc/RESULTS.md, POC-48): for the same source and applier process, a
stall starts when the position did not move while the copy grew and pages
waited at both readings, continues while the position stays and pages wait,
and ends when the position moves or no page waits; another applier process
restarts a reported stall at now, which then continues while its position
stays and pages wait, without the copy having to grow again. Readings less
than half the resync interval apart are not compared. The previous reading is
kept in the Operator's memory and `stalledSince` in the status, so after an
Operator restart the first reading keeps a reported stall and starts none.
A reading without the position is judged by the counters. Backup target
selection reads the same readings (#291).

### PVC-intact vs rebuild decision signal

Decided from **durable identity markers, not pod lifecycle**:

- **Intact** — manager proves: operator identity marker for this cluster
  UID; member name/ordinal matches; DB name matches immutable spec; DB
  files + `databases.txt` present/consistent; last op marker is
  `Created`/`Restored`/`HAStarted`; config reconcilable; no former-primary
  divergence block.
- **Rebuild** — PVC missing/recreated, empty, or only an incomplete
  operation marker owned by this rebuild op.
- **Blocked** — marker missing but data exists; marker belongs to another
  cluster/member/DB; data unvalidatable; former primary + another primary
  resolved, with the former primary's data retained. A former primary whose
  storage was replaced is rebuilt only under the rule in the next section.

Ambiguity default: **quarantine + manual decision.** Never start ambiguous
stale data as authoritative; never restore over unknown existing data.

### Rebuilding a former primary whose storage was replaced (#117)

*Accepted by the maintainer on 2026-11-20 UTC (#1015).* It amends the
rebuild request that #963 added (`status.memberRebuildOffers` and the
annotation `database.cubrid.io/rebuild-member`, described in
docs/observability.md).

**The gap.** The rebuild request refuses the member that
`status.lastResolvedPrimary` names. That field moves only in a pass in which
every member answers and exactly one is the master (ADR-0005, section 3). A
member that lost its storage has no database and gives no role, so when the
lost member was the primary, the field keeps naming it for as long as it is
lost, and the member can never be rebuilt. Storage loss on the primary is the
main case of the PVC-loss rebuild (scenario S10).

**What must never happen.**

- The Operator chooses whose data survives, or promotes a member (ADR-0005,
  section 6).
- Data that may hold the newest acknowledged writes is overwritten or
  deleted without a person's explicit choice.
- A rebuild request ends or bypasses a write quarantine or its manual
  release.
- `PrimaryResolved` or `lastResolvedPrimary` is derived from anything but a
  complete, fresh observation of every member (ADR-0005, section 3).

**Rule.** The member that `status.lastResolvedPrimary` names is offered a
rebuild, and its request is accepted, only when all of these hold:

1. **Every condition of an ordinary rebuild holds.** The HA bootstrap has
   copied the database to every member, the member is recorded as holding
   it, no rebuild is in progress, the member does not report itself master,
   and its data claim is a replacement: a claim of the member is recorded
   running the database (`status.memberDataClaims`), the current claim has
   another UID, it was created before the member's Pod, and it is bound to a
   PersistentVolume name that no member was recorded running the database
   on. A record that a later claim of the same member replaced is kept
   (`status.formerDataClaims`, at most 64 records; once full, no rebuild is
   offered), so a volume a rebuilt member lost is never taken for a
   replacement either. The comparison is by claim UID and PersistentVolume
   name: the same disk under a new PersistentVolume name is not recognised,
   and the restore's own refusal of a target that holds a database is the
   guard for it. The former
   primary's old claim and PersistentVolume are therefore never the restore
   target,
   and the Operator never deletes a claim or a volume.
2. **Exactly one other member is the active master, by fresh,
   identity-matched observations.** In the same observation, one other member
   answers as an active master (the master role, an active server and its
   own line of the node list saying master), every remaining member answers
   as a slave, every answer is fresh and consistent, and no member's Pod UID
   changed between the reads before and after the probes. That member is the
   source. It is the primary that `PrimaryResolved` would name if the lost
   member answered as a slave; it is not recorded as resolved, and
   `lastResolvedPrimary` does not move. The offer is bound to the source and
   its Pod, and a request is accepted only while the stored offer still binds
   them, so the same source Pod is seen as the only active master in at least
   two passes: the one that published the token and the one that accepts it.
3. **No write quarantine is in force.** While the lost former primary is
   unverified beside one active master, ADR-0005, section 8, rule 2 closes
   the managed write path. That quarantine ends only through its own release:
   in this case the manual release, in which the administrator accepts that
   writes only the lost member acknowledged may be lost, or the
   out-of-service fence of option (b). The rebuild request never releases it,
   is refused while it is in force, and an accepted rebuild is withdrawn when
   one starts.
4. **The administrator states which data the member gets.** The offer is
   published with `formerPrimary: true`, and the request must name the source
   as a third field: `"<member>:<token>:<source>"`. The value states that the
   member's former data is gone and that the source's data becomes the
   member's data, although the source may lack writes the former primary
   acknowledged before it lost its storage. A request for such an offer
   without the third field is refused, and one naming another member is
   ignored. Every other member's request keeps the form `"<member>:<token>"`,
   and a third field on it is ignored. The accepted rebuild records
   `formerPrimary: true` in `status.memberRebuild`, and its Event names the
   data that was accepted.

An accepted rebuild that was requested without the acknowledgement is
withdrawn when its member becomes the last resolved primary.

**Why this picks no winner.** CUBRID chose the source by its own failover;
the Operator only checks that exactly one member claims the active-master
role, as it does for any rebuild source, and changes no role. The data
decision is made by a person, twice and separately: the release of the write
quarantine accepts that writes go to the source while the former primary is
unverified, and the acknowledgement accepts the source's data as the former
primary's. Without both, nothing is accepted for restore. The former primary's
old storage is never written or deleted by the Operator, so if it is found
again, writes only it held can still be recovered by hand.

**Considered and not chosen.**

- *Waiting until `lastResolvedPrimary` moves.* It never moves while the lost
  member gives no role, and moving it on a partial observation would weaken
  `PrimaryResolved`, which section 3 of ADR-0005 forbids.
- *Allowing the rebuild after the source has been the only active master for
  a fixed time, without an acknowledgement.* A time without an answer from
  the former primary proves nothing about the writes it held, and the choice
  to give up those writes would be made by the Operator.
- *Letting the acknowledgement release the write quarantine.* The release
  already has its own one-time token bound to the affected members; a second
  path to it would make the rebuild a way around the release.

**Not covered.** A former primary whose data is retained (its Pod recreated
on the same claim, or a retained volume bound to a new claim) stays blocked
as above. No rebuild is offered without exactly one other active master,
including when no member is master. The restore itself must still refuse a
target that holds a database and check the claim, the volume and the cluster
UID again before writing (#117). The rule is checked by unit and envtest
tests only; a storage loss on the primary on the VM lab is part of #118.

### Scale-down / member removal

**Out of scope for v1alpha1.** Reject `promotableMembers` decrease in
validation if possible (as implemented, the CRD refuses any change of
`promotableMembers`); else `Degraded=True/ScaleDownUnsupported` and do
not mutate HA config, delete PVCs, shrink `ha_node_list`, or stop a member
implicitly. Safe removal is a separate future workflow.

### Conditions / status

Cluster: `PrimaryResolved` (ADR-0005); `Progressing`
(`NewMemberJoining`/`InstanceRebuilding`/`HAConfigReloading`/`CatchUp`/
`RetryBackoff`); `Ready` (False while any required member is
joining/rebuilding/catching-up/blocked); `Degraded`
(`JoinFailed`/`RebuildFailed`/`BootstrapBlocked`/`DataAmbiguous`/
`HAConfigMismatch`/`HAConfigReloadFailed`/`ScaleDownUnsupported`);
`FencingRequired` (former-primary/split-brain).

This is the target set. As implemented, the Operator sets no `Degraded`
or `FencingRequired` Condition, and `Progressing` carries none of
`NewMemberJoining`, `InstanceRebuilding`, `HAConfigReloading`, `CatchUp` or
`RetryBackoff`; the reasons it sets are listed in
[docs/observability.md](../observability.md#conditions). The per-instance
fields below are not in the API either: `status.instances[]` carries the
name, ordinal, role, readiness, observation time, engine version and
replication reading (`api/v1alpha1/cubridcluster_types.go`).

Per-instance: `phase` (`Pending`→…→`CatchingUp`→`Ready`, plus
`Quarantined`/`Blocked`), `reason`, `operationID`, `sourceMember`,
`backupID`, `desiredConfigHash`, `appliedConfigHash`, `lastKnownRole`,
`lag`, `lastTransitionTime`, `message`. Bootstrap/rebuild/quarantined/
blocked/catching-up members are excluded from read endpoints.

## Consequences

### Positive

- Membership changes never destabilize the current master (live reload,
  slaves-first).
- Ambiguous/foreign/former-primary data is quarantined, not started.
- Fully resumable after operator/manager restart.

### Negative

- Requires new Instance Manager config-apply/reload/hash capabilities
  (beyond ADR-0003's initial set).
- Scale-down unsupported in v1alpha1.
- Conservative master-only seeding adds master load during join/rebuild.

## Validation (POC/E2E checklist)

**v1alpha1 gate** (rebuild/recreate within the fixed 3-member topology):

1. **Delete pod, keep PVC** — manager reconstructs state; no
   backup/restore; rejoin + catch-up.
2. **Delete PVC / rebuild** — operator selects rebuild, seeds from master,
   catches up; no stray `createdb`.
3. **Former primary rejoin** — old master returns → not auto-started;
   `FencingRequired`/`Blocked/FormerPrimaryBlocked`.
   A former primary that lost its storage is rebuilt only after a released
   write quarantine and a request that names the new master as its source
   (rule above); without the source named it is refused.
4. **Operator restart mid-rebuild** — resumes from status + PVC
   checkpoints; no duplicated unsafe actions.
5. **Manager restart mid-restore** — resumes or blocks safely; no valid DB
   deleted.
6. **Kill during catch-up** — recreate same PVC → resumes as catch-up, not
   rebuild.
7. **Ambiguous PVC** — preloaded data without valid marker → block +
   quarantine; no restore-over, no HA start.
8. **Lag readiness** — under write load, `role=slave` before Ready; Ready
   only after lag threshold holds for the window.

**Future POC** (only once ADR-0001's `promotableMembers` bound is relaxed
— not a v1alpha1 gate):

9. **`ha_node_list` live expansion** — reload slaves then master; no
   failover; roles unchanged.
10. **Scale-out 3→4** — quarantined new pod, seed, reload, HA start, reach
    catch-up; excluded from read endpoints until Ready.
11. **Config reload failure** — new member not started; cluster on old or
    clearly blocked config; `HAConfigReloadFailed`.
12. **Scale-down unsupported** — `4→3` rejected or
    `Degraded/ScaleDownUnsupported`; no PVC deletion / `ha_node_list`
    shrink.

## As implemented: what a slave's applier reports

The check that "replication lag is within threshold for a stable window" is
implemented as a report, not yet as a gate.

- **Instance Manager.** For a slave, `GET /v1/role` carries `replication`:
  the applier's counters and the number of copied log pages that are not
  applied yet, read with `cubrid applyinfo` for the log of the master the
  member's node list names. A master's answer has none.
- **Status.** `status.instances[].replication` holds the last report of each
  slave: `source`, `appliedChanges`, `failCount`, `delayedPages`,
  `applier`, an opaque identity of the applier process that is only compared
  for equality, and `stalledSince`, which the operator sets when log pages
  wait in two observations in a row and the applier applied nothing in
  between. It is cleared as soon as the applier applies something or no page
  waits, and starts again at the current observation when the applier
  process changes while pages still wait.
  `observedAt` is when the counters were read.
- **Missed readings.** A reconcile that read a slave's role but could not
  read its applier (`applyinfo` timed out or failed) keeps the last reading
  as it is: a missed reading is neither progress nor a stall. The next
  reading is compared with the one kept, so a stall interrupted by missed
  readings still reaches the 60-second window. A reading older than 120
  seconds, or stamped more than 15 seconds in the future (the clock went
  back, or another Operator instance took over), is dropped, and the next one
  starts a new series. A member whose role could not be read, which may be a
  Pod replaced or restarting, or one observed in a role other than slave,
  keeps none.
- **Condition.** `ReplicationHealthy` is `False` with reason `ApplyFailures`
  when a slave's fail count is above zero, and with reason
  `ReplicationStalled` when a slave has been stalled for 60 seconds, then
  with reason `LogCopyStalled` when a slave's copy of the master's log has
  not grown for 60 seconds while the master's own log ended pages past it
  (#623, POC-41 and POC-42; see docs/observability.md). It is
  `Unknown` when no slave was observed or a slave's applier could not be
  read in this reconcile, also while its last reading is kept: a kept reading
  is history and says nothing about now (ADR-0005). Under intermittent read
  timeouts the condition therefore alternates between `Unknown` and `True` or
  `False`.

Why two observations and not the number of waiting pages alone: a healthy
slave under load has pages waiting too, but its counters rise (POC-20).

Which applier the counters belong to (#360): the counters are kept across a
restart of the applier and of the member (POC-30), so a restarted applier
comes back with the values it had. The Instance Manager reports the applier
process with each reading (`replication.applier`: its process ID and the
kernel's start time of the process), and a reading beside another process
starts a new series, so the restarted applier does not inherit the age of a
stall. A stall that was reported when the applier changed and pages still
wait is not reported as over: `stalledSince` starts again at that reading,
so no resumption is reported, and an applier that keeps crashing faster than
the readings stays reported stalled. Its 60-second window starts again with
each new process, so such a crash loop does not turn `ReplicationHealthy`
`False`, and a condition that was already `False` for that slave turns `True`
again for at least one window. A stall in which the applier retries inside the same process, as
in #357 (POC-28), keeps the identity and is reported as before. An identity
that is missing on one side, as from a manager that does not report it yet
or one that could not read the process's start time, decides nothing; the
counters alone are compared then.

What it does not do. `HAReady` follows the condition (#249), but `Ready`
and the endpoints do not depend on it. The stall is judged by the applier's
position, which moves through a transaction that stays open on the master
(POC-48), so such a transaction does not make its slaves look stalled; a
slave whose Instance Manager does not report the position is judged by the
counters and can still be. A slave is not judged while the master writes
nothing, because then nothing waits.

## Revisit When

- CUBRID exposes a reliable slave-as-source freshness proof → allow
  slave seeding.
- Member removal is scheduled → dedicated scale-down ADR/workflow.
- Instance Manager `/v1/` schemas are frozen → lock the config-apply/
  reload/hash contract.
