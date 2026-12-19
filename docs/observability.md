# Observability contract

This document fixes what the signals of this project mean: the status and
Conditions of a `CubridCluster`, Kubernetes Events, Prometheus metrics and
logs. Every signal has one documented meaning, the same change has the same
name everywhere, and an observation that is unavailable or stale is never
presented as healthy.

It is a contract, not a status report. Which parts are implemented is kept in
[ROADMAP.md](../ROADMAP.md) and in the issues named below. It does not
depend on Prometheus, Grafana or any log store.

## Why

The validation runs kept meeting the same difficulty: the feature worked or
failed, and it was hard to say what had happened inside.

- A slave looked healthy by role and server state while its log applier
  applied nothing (POC-17 and POC-21 in [poc/RESULTS.md](poc/RESULTS.md)).
- While the Operator was absent the status kept naming the old primary, with
  nothing to say how old that observation was (scenario S06).
- The time of a failover had to be estimated from the test's own samples,
  because the Operator did not record the change of role.
- The Instance Manager refused 84 requests without a token and left no trace
  of them (scenario S14).
- CUBRID's own logs were files inside the container, gone with the Pod.

## Rules

1. **A Kubernetes object existing is not database health.** The states below
   are separate observations, and a later one is not concluded from an
   earlier one.
2. **Observe once, publish many.** Status, Conditions, Events, metrics and
   logs are produced from the same observation of a reconcile, so that they
   cannot disagree.
3. **Unknown is not healthy, and not zero.** A value that could not be
   measured is published as unknown or left out. `0` means "measured, and it
   was zero".
4. **Freshness is data.** The time of an observation is published, because a
   stopped Operator cannot mark its own status as stale.
5. **One name per change.** A Condition reason, an Event and a log line about
   the same change use the names of this document.
6. **Nothing is said twice.** A reconcile that changes nothing produces no
   Event and no transition log line. A change of state is a change of the
   status, so its Event and its transition log line are produced only by the
   reconcile that wrote that status: when the write is rejected, nothing is
   reported, and the next reconcile finds the same change and reports it. An
   Event about something the Operator did to another object, such as
   replacing a member's Pod or writing a new token into the Secret, is
   recorded when that was done.

## Health model

Each state is observed by itself. The column "Source" says where the
observation comes from; "Published as" says where a reader finds it.

| State | Meaning | Source | Published as |
|---|---|---|---|
| Pod running | Kubernetes started the container | kubelet | Pod status |
| Process alive | The Instance Manager answers | `/livez` | liveness probe |
| Instance ready | The member's database server is registered and has a role (HA), or is running (standalone) | `/readyz` | Pod readiness, `status.instances[].ready` |
| Role known | The member reports one role that does not contradict itself | `/v1/role` | `status.instances[].role`; always `unknown` for a standalone member, which has no HA role |
| Engine version known | The member reports the version of its engine, whatever its role | `engineVersion` in `/v1/role` | `status.instances[].observedEngineVersion`, `status.observedEngineVersion` (HA and standalone) |
| Database unfinished | The member's database carries the marker of a `createdb` or `restoredb` that did not finish, so it is neither created over nor started; whatever role the member reports is kept | `unfinished` in `/v1/role` | `status.instances[].unfinishedDatabase`, the `UnfinishedDatabaseWaiting` and `UnfinishedDatabaseRefused` Events (see [Unfinished databases](#unfinished-databases)) |
| Primary resolved | Every member was observed freshly and exactly one is master | all members' roles in one reconcile | `PrimaryResolved`, `status.currentPrimary` |
| Replication healthy | Every observed slave applies the master's log | `replication` in a slave's `/v1/role` | `ReplicationHealthy`, `status.instances[].replication` |
| Routing ready | HA: the primary is resolved and a read-write Broker is available. Standalone: the member is ready and a read-write Broker is available. Each access mode has its own endpoint condition | Broker Deployments; `PrimaryResolved` (HA) or the member's readiness (standalone) | `BrokerReady`, `WriteEndpointReady`, `ReadEndpointReady`, `RoutingReady` |
| Client ready | A client can run SQL through the Services | only a client can observe it | not published by the Operator; checked by the scenarios |

"Client ready" is listed on purpose: nothing the Operator publishes proves it.
A reader who needs it has to run SQL, as the scenarios do.

## Conditions

Conditions are the source of truth for the current state. `reason` is one of
the fixed names below; free text belongs in `message`.

| Condition | `True` means | `False` or `Unknown` reasons |
|---|---|---|
| `Ready` | The expected members are ready, no recovery bootstrap is in progress, the HA bootstrap is not `Failed` and has recorded every member as holding the database, no more than one master is observed, and `PrimaryResolved` (HA) is not `False` after 60 seconds or more without being `True` (`ClusterReady`) | the reason of a write quarantine in force (`WriteQuarantinedMultipleMasters`, `WriteQuarantinedMemberUnverified`, `WriteQuarantinedMasterChanged`, `WriteQuarantinedMemberReturning`; see [The write quarantine](#the-write-quarantine)), at once and before every other reason of a reconcile that wrote its objects; `ReadWriteBrokersHeld` (the read-write Brokers are kept at zero in this pass without a quarantine in the status: the pass that released one, before the release is written), which comes next; `InvalidClusterName`: the cluster's name is not a DNS-1035 label of at most 53 characters, so the Operator writes no object for it and does not retry (recreate it under a name of at most 52 characters; ADR-0004); `InstancesNotReady`, `BootstrapRecoveryInProgress`, `RecoverySeedingReplicas`, `BootstrapRecoveryFailed`, `MultiplePrimariesObserved`, the failure reason of an HA bootstrap that is `Failed` (`BootstrapReady`'s reason, such as `DatabaseCreationFailed`, `SeedRestoreFailed`, `SeedSourceChangedDuringSeed` or `RecordedOperationLost`, whose message the message carries; `HABootstrapFailed` when `BootstrapReady` names none; #770), `MemberNotSeeded` (every instance is ready, but the HA bootstrap created or restored the database and has not yet recorded every other member in `status.databases[].seededMembers`, as while the last member catches up after its seed restore; the message names those members, as `HAReady`'s does; #770), `PrimaryUnresolved` (HA: `PrimaryResolved` is `False` and has not been `True` for 60 seconds or more, whatever its reason, which the message names; #716), the reason of `DBAPasswordSecretResolved` while the StatefulSet waits for the DBA password Secret (#805), or the reason of a step that could not write an object of the cluster, such as `StatefulSetReconcileFailed` or `DisruptionBudgetReconcileFailed` (see below). After a reconcile that wrote its objects, the first that holds of these comes first: a write quarantine, `MultiplePrimariesObserved` (on ready instances), the failed HA bootstrap (whether or not every instance is ready), `InstancesNotReady`, then, on ready instances, `MemberNotSeeded` and `PrimaryUnresolved`. So an HA bootstrap in progress keeps `Ready` `False` from start to end: with `InstancesNotReady` while a member's server does not run yet, and with `MemberNotSeeded` once every member runs and one is still not recorded as seeded |
| `Progressing` | The Operator is still working towards the spec: members are starting (`InstancesStarting`), a recovery bootstrap runs (`BootstrapRecoveryInProgress`, `RecoverySeedingReplicas`), the HA bootstrap has not recorded every member as seeded while every instance is ready (`MemberNotSeeded`; the message carries `BootstrapReady`'s status, reason and message, which say whether a copy runs, waits, or is held by the configuration), or a step failed and is retried (that step's reason) | `Reconciled` once the cluster is reconciled, also while more than one master is observed; `BootstrapRecoveryFailed`; the failure reason of an HA bootstrap that is `Failed`, which waits for a person (#770); `InvalidClusterName` |
| `PrimaryResolved` | All members observed freshly, exactly one master (`SinglePrimaryObserved`) | `NoPrimaryObserved`, `MultiplePrimariesObserved`, `PrimaryObservationIncomplete`, `AmbiguousPrimaryObservation`, `InstanceManagerTokenRefused` (a member refused the cluster's token; it is no evidence, as an unreachable member); `Unknown` with `RolesNotObserved` |
| `HAReady` | `PrimaryResolved` is `True`, every member other than the primary is observed as a slave, `ReplicationHealthy` is `True` (a single-member cluster: `PrimaryResolved` alone), and the HA bootstrap neither failed nor left a member unrecorded | `MemberNotSeeded`: the HA bootstrap created or restored the database and has not completed (`status.databases[].haConfigured`), and a member other than the one it was created or restored on is not in `status.databases[].seededMembers`; the message names those members. Such a member may apply the master's log with nothing waiting while it lacks what the master committed (POC-57, #768), so the roles and the replication do not make `HAReady` `True` for it (#770). During a normal bootstrap this is the reason from the database's creation until the last member is recorded as seeded. The failure reason of an HA bootstrap or recovery that is `Failed` (`BootstrapReady`'s reason). Either comes before the reasons below; once the roles were observed, the message carries what they showed after `roles:`. The reason of `PrimaryResolved`; the reason of `ReplicationHealthy` (`ReplicationStalled`, `ApplyFailures`, `LogCopyStalled`); `HADisabled`; `Unknown` with `ReplicasNotObserved`, `ReplicationNotObserved`, `RoleDiscoveryDisabled` or `RolesNotObserved` (also while a recovery bootstrap runs). These report only: the Operator starts, deletes or chooses nothing because of them (ADR-0005) |
| `ReplicationHealthy` | Every observed slave applies (`AppliersProgressing`) | `ReplicationStalled`, `ApplyFailures`, `LogCopyStalled` (see [the runbook](#runbook-a-slave-whose-copy-of-the-masters-log-does-not-grow)); `Unknown` with `ReplicationNotObserved` or `RolesNotObserved` |
| `BrokerReady` | A Broker of each access mode is available | `BrokersNotAvailable`, `BrokerReconcileFailed` |
| `WriteEndpointReady`, `ReadEndpointReady` | A Broker of that mode is available. This does not say that a write through `-rw` succeeds: a Broker is available while no single primary is resolved, which `RoutingReady` and, after 60 seconds, `Ready` report | `NoBrokerAvailable`; `Unknown` with `BrokerReconcileFailed` |
| `RoutingReady` | HA: the primary is resolved and a read-write Broker is available (`PrimaryResolved`). Standalone: the member is ready, which means its server runs, and a read-write Broker is available (`StandaloneServerReady`); no primary is resolved for it | HA: the reason of a write quarantine in force, which comes first, also in a reconcile that did not observe the roles or the Brokers; the reason of `PrimaryResolved`; `NoBrokerAvailable`; `Unknown` with `RolesNotObserved` or `BrokerReconcileFailed`. Standalone: `InstancesNotReady`, which comes first; `NoBrokerAvailable`; `Unknown` with `BrokerReconcileFailed` |
| `BootstrapReady` | The database exists on every member | the phase in progress, or why it stopped; `ObjectStorageNotApplied` while the seed source's Instance Manager runs without object storage (waits, uses up no attempt). A start a member refused keeps the cause it named (ADR-0003, error answers): `InstanceManagerTokenRefused`; `InstanceManagerOperationInProgress` or `InstanceManagerStagingInUse` while another operation holds the database or the staging destination (waits, uses up no attempt); `InstanceManagerRequestConflict` when the member holds an operation under the step's key for another request and that operation could not be found (a found one is followed instead); `InstanceManagerNotAnHAMember` while the member runs as a standalone server (waits, uses up no attempt); `InstanceManagerWrongMember` while a seed restore reaches a member other than the one it names, or one whose Instance Manager could not read its own member name, which refuses it before it records or restores anything (waits, uses up no attempt); `EngineVersionMismatch` while the member that would run the seed backup, a seed restore or the recovery restore was last observed running an engine of another series than `spec.version`, whose Instance Manager would refuse the step (ADR-0011; waits, uses up no attempt, and goes on once `spec.version` names the engine's series); `InstanceManagerCapabilityMissing` while the member that would run the seed backup or a seed restore answers `GET /v1/role` without one of the checks the step relies on (`seed-upload` and `backup-source-role` for the seed backup, `seed-from-master`, `expected-cluster-uid` and `expected-member` for a seed restore, which are also needed before the seed backup for that member is taken), as an Instance Manager of another build does: a replaced Pod starts the image the cluster already runs until another one is accepted (ADR-0009), so point `spec.image` at an image with the Instance Manager of the Operator's build if it names an older one, set `database.cubrid.io/accept-image` on the cluster to exactly that image (`spec.image`, or the Operator's default image when `spec.image` is unset), then replace the Pod of the member; after an Operator upgrade this holds a cluster whose HA bootstrap has not seeded every member; `InstanceManagerCapabilityUnverified` while that member's answer is older than 15 seconds or cannot be decoded, so it shows nothing; a member that cannot be asked keeps `InstanceManagerUnavailable` or `InstanceManagerTokenRefused`. The message names the member and the checks; the step waits, uses up no attempt and nothing is deleted (ADR-0013); `InstanceManagerConflict` for a conflict of no named cause; `InstanceManagerOperationRecordUnreadable` while the member holds an operation record it cannot read (waits, uses up no attempt; the message points at the runbook below); `InstanceManagerUnavailable` for any other failed call, or `RestoreStartFailed` at the start of a recovery restore. A start the member refuses as a request (400, 413 or 422, ADR-0003) is a failed attempt, reported by the step's failure reason (`RestoreFailed`, `DatabaseCreationFailed`, `SeedBackupFailed`, `SeedRestoreFailed`, with `Retrying` while attempts remain). `SeedRestoreSourceMismatch`: a followed or polled seed restore completed with another backup than the step's; the member is not recorded as seeded and is left for a person. `SeedSourceContradicted`: the copy to the first peer is recorded with another source than the member that holds the database. `RecordedOperationMismatch`: the operation read by the ID recorded for an HA bootstrap or seeding step is of another kind or on another database. Either ends the database `Failed` at once (ADR-0010, #534): no attempt is used and the step is not started again; check the member named in the message before relying on its data, then delete and create the cluster again. Do not clear the recorded operation or the seeding record in the status by hand: the step would be started again under the same key. `SeedCatchUpInProgress`: the seed restore of a member completed after a member that holds the database answered as an active master (`status.databases[].seeding.activeMasterSince`), and the member is not yet seen as a slave that applies its source's log with no failed change, no page waiting, and both its copy of that log and its applier's position in it at or past `status.databases[].seeding.catchUpTarget`, the source's log end read after the restore completed. It waits and uses up no attempt; the message says since when (`seeding.catchUpSince`) and which reading is missing (pages waiting, failed changes, the end of the copy, the applier position, or the source the member applies). 10 minutes after `seeding.catchUpSince` a Warning event `SeedCatchUpOverdue` is emitted once and the wait goes on, for a person to decide; that these readings show every change up to the target applied is not verified on the engine. `SeedSourceChangedDuringSeed`: once a member that holds the database was observed as an active master, another member that holds the database or the member being seeded during its restore reported itself master, or the source reported itself a slave, before the member was recorded as seeded (`status.databases[].seeding.masterChange`): for a member after the first peer only once its restore was started, since before that the copy begins again with a backup of its own; a member seeded across a change of master can lack what the new master committed without showing it (docs/poc/RESULTS.md, POC-57, #768). `SeedSourceUnverified`: no reading in which every member that holds the database answered and the source was the only master was taken for more than 30 seconds, counted from `seeding.lastVerifiedAt`, or from `seeding.activeMasterSince` when no reading was verified, with the same qualification; an Operator restart, a slow reconcile or an Operator that reaches the cluster less often than every 30 seconds counts too. Either of the last two ends the database `Failed` at once: the member is not recorded as seeded, the seeding record is kept, no attempt is used and nothing is started or deleted; the message names the masters and the time in UTC. Check the member's data before relying on it, then delete and create the cluster again. A copy in which no holder was ever observed as an active master, as in the bootstrap of a new group, is recorded as seeded when its restore completes (ADR-0010). `InvalidManifestURI`: `spec.bootstrap.recovery.manifestUri` is not of the form ADR-0008 accepts (a cluster stored by a release that admitted it), and either no restore was started for it, so none is, or the restore started for it reads another object than the one it names; the recovery is `Failed` and that restore is no longer polled, though a running one goes on to its end on the member. A started restore that reads the object the URI names is followed. `RecordedOperationMissing`: the member answers that it holds no record of a recorded operation: the recovery restore, the HA bootstrap, or a seed backup or seed restore. The step uses up no attempt and is never started again; it waits 30 minutes from `status.bootstrap.operationMissingSince`, `status.databases[].bootstrapOperationMissingSince` or `status.databases[].seeding.operationMissingSince`, which a read of the operation clears, and then ends `Failed` with `RecordedOperationLost` (ADR-0008, ADR-0010, #457, #534): the step may still run on that member or have left data there, and a seeded peer is not recorded as seeded. The way out is to check the member, then delete and create the cluster again; do not clear the recorded operation in the status by hand, which would start the step again under the same key. Once a recovery is `Failed` its reason stays: the member is not asked again |
| `Degraded` | Set only while held: the member of a member rebuild that ended `Failed` after its restore was started still runs on the claim the rebuild restored into, and is stopped and kept out of service (`RebuildFailed`); see [rebuilding a member](#rebuilding-a-member). Removed once the member's claim is replaced, which does not mean the member was rebuilt (see `lastMemberRebuild`) | — |
| `MemberPlacement` | HA only: each member runs on a node of its own (`MembersOnSeparateNodes`). A report only; the Operator moves, deletes or replaces no Pod or PVC because of it (#596) | `MembersShareNode`: two observed members have the same `spec.nodeName`; `SpreadBlockedByVolume`: under `memberSpread: Required`, the data PVCs of two members carry the same `volume.kubernetes.io/selected-node`, so only one of those members can run there (the data has to move by a backup and a restore into a new cluster, see [Member placement](operations/member-placement.md)); `MemberUnschedulable`: a `Pending` member has `PodScheduled=False` with reason `Unschedulable`, and the message carries the scheduler's. When several hold, the reason is the first of these and the message names each. `Unknown` with `MembersNotScheduled` while a member has no Pod or no node yet without being reported unschedulable, or `PlacementNotObserved` when a Pod or PVC could not be read. A standalone cluster has no such Condition |
| `DBAPasswordSecretResolved` | Only on a cluster that sets `spec.dbaPasswordSecretRef`: the key it names exists in the Secret of that name in the cluster's namespace and holds a value the Instance Manager accepts (`DBAPasswordSecretResolved`). The DB container sets the password on a new database before its server first starts, and does not start the server when it cannot, so a ready member already has it; on an HA cluster the member that creates the database sets it before the others are seeded from it, and they only check it. Afterwards the Operator asks the ready member of a standalone cluster, or every member of an HA cluster (the resolved primary and each ready slave) once the HA bootstrap admitted every member, whether the value is still that member's DBA password ([DBA password](operations/dba-password.md)) | `DBAPasswordSecretNotFound`, `DBAPasswordKeyNotFound`, `DBAPasswordKeyEmpty` (empty, or a single line feed), `DBAPasswordValueInvalid` (longer than 31 bytes, CUBRID's own bound, or holds NUL, a carriage return, a non-trailing line feed, another ASCII C0 control byte or DEL), `DBAPasswordSecretReadFailed` (the Operator could not read the Secret, for example for lack of permission; retried with backoff), `DBAPasswordRotationUnsupported` (the value is usable, but a member's Instance Manager answered that a `dba` login with it through the running server was refused, so it is not that member's current DBA password: the Secret's value or a member's password was changed after the password was set. The message names the members that refused it and, when the members disagree, those that accepted it. Nothing is changed or restarted; put the database's current password back in the Secret, or finish a manual change on every member. The members are asked once every 5 minutes per cluster while the member is ready (on an HA cluster, while a primary is resolved), at once after an Operator restart, and again after 30 seconds when a check could not tell: after every such check when the member of a standalone cluster or the primary could not tell or could not be asked, and for at most three checks in a row when only a slave could not tell or was not asked, also when another member refused the value, after which they wait for the 5 minutes again; an answer that cannot tell leaves the Condition as it is and is never counted as a match, and a login accepted on every member sets it back to `True`). The message names the Secret and the key, never the value. While the StatefulSet does not exist, `Ready` and `Progressing` are `False` with the same reason and the StatefulSet is not created; an existing StatefulSet is left as it is |
| `Updating` | A member is being replaced for a new image (`RollingUpdateInProgress`, or `MemberUpdateInProgress` when its Pod could not be deleted), or the rolling update waits: `WaitingForPrimaryResolved`, `WaitingForHealthyCluster`, `WaitingForCatchUp`, `UpdatePausedFencingRequired`, `WaitingForPDB` | why nothing is being replaced, among them `UpdateBlockedEngineVersionNotObserved`, `UpdateBlockedEngineVersionUnknown`, `UpdateBlockedMixedEngineVersions`, `UpdateBlockedEngineUpgrade`, `UpdateBlockedUnverifiableEngineVersion`, `AutomaticReplacementDisabled`, `MasterUpdatePending`, `UpToDate`, `ImageChangeNotAccepted`; `Unknown` with `UpdateStateUnavailable`. The engine-version reasons apply to a standalone cluster as well. `ImageChangeNotAccepted` is removed once the Pod template carries the image the spec asks for, unless another reason replaces it. The manager is built with automatic replacement off (`AutomaticReplacement` is never set in `cmd/main.go`), so an outdated slave is reported as `AutomaticReplacementDisabled` and no Pod is deleted: `RollingUpdateInProgress` and `MemberUpdateInProgress` are not produced by the manager as built from `cmd/main.go`. No step of the Operator sets a `FencingRequired` Condition, and no PodDisruptionBudget is read, so `UpdatePausedFencingRequired` and `WaitingForPDB` are not produced either. `WaitingForCatchUp` is not produced: a member counts as caught up when it is ready (`internal/controller/update.go`), and any member that is not ready gives `WaitingForHealthyCluster` first (`internal/controller/rollingplan.go`) |

When the Operator cannot write one of the cluster's objects, `Ready` turns
`False` with the reason of that step, such as `StatefulSetReconcileFailed`,
and a Warning Event is recorded, once for a failure that stays the same
however often the step is retried. A write rejected as a conflict, because the
object changed after the Operator read it, is not such a failure: it is
retried, changes no Condition, records no Event and is not logged as an
error. Only when such writes have kept conflicting for more than 30 seconds,
without one that succeeded, is the conflict reported like any other failed
write, because another writer then keeps the Operator's change from arriving.
The same holds for `BrokerReconcileFailed`. In a reconcile that could not reconcile the Brokers
they were not observed, so what an earlier reconcile saw is not kept:
`WriteEndpointReady` and `ReadEndpointReady` are `Unknown`, and so is
`RoutingReady` unless the primary of an HA cluster is unresolved, which is
reported either way. A failed Broker write, like a failed delete of an
outdated slave's Pod (`MemberUpdateInProgress`), does not stop the other steps
of the reconcile: the status is written with its Condition, and the failure is
then returned to controller-runtime, which retries it with backoff that never exceeds 10 seconds (`clusterRateLimiter`), so a write that keeps failing does not delay the next observation of the members' roles. A
conflicting Broker write is retried after a second.

An object that has a name the cluster needs, but that the cluster does not
control, is refused before anything is written (#657): its spec, data, labels
and owner references stay as they are, and it is never adopted. Only a
controller owner reference with this cluster's UID makes an object the
cluster's, so an object with no owner, one controlled by something else, and
one left by a deleted cluster of the same name are all refused. The message
names the kind and the object, and its controller when it has one. A refused
object of the cluster's own step fails that step as above, with that step's
reason: `ServiceReconcileFailed`, `MemberServiceReconcileFailed`,
`SecretReconcileFailed`, `HAConfigReconcileFailed`,
`NetworkPolicyReconcileFailed` or `StatefulSetReconcileFailed`, and the steps
after it do not run in that reconcile. A refused Broker object gives
`BrokerReady=False` with `BrokerReconcileFailed` as above, leaves `Ready` to the
members, and records a Warning Event of that reason. Either way the refusal is
retried, so the cluster continues once the name is free. A cluster deleted and
created again under the same name waits in this way until Kubernetes has
removed the children of the deleted one; a child orphaned on purpose stays
refused until it is removed.

A write the API server refuses because the cluster's namespace is being
deleted is no failure (#526). When it is one of the cluster's own objects,
the reconcile ends there: no Condition is changed, no Event is recorded, no
error is logged and nothing is retried, so the status is not refreshed while
the namespace is being deleted. When it is a Broker object, the Broker
conditions are left as they were and the rest of the status is written as
usual. A status write that finds the cluster deleted is logged only at
verbosity 1.

A reconcile of an HA cluster that ends before the roles are observed, after
such a failure or while a recovery bootstrap runs, does not keep what an
earlier reconcile observed: `status.currentPrimary` is cleared, and
`PrimaryResolved`, `HAReady`, `RoutingReady` and `ReplicationHealthy` are
`Unknown` with reason `RolesNotObserved` until the roles are observed again;
every member's role in `status.instances` is `unknown` and the `Primary`
column of `kubectl get` is empty. An observation from an earlier reconcile
may have expired meanwhile (ADR-0005). When `PrimaryResolved` was `True`,
this records the `PrimaryUnresolved` transition with the reason
`RolesNotObserved`, next to the Warning Event of the failure itself. A
cluster without a role prober is not changed.

`ReplicationHealthy` and `HAReady` say that the slaves apply the master's
log, not that they hold the same rows. CUBRID HA does not replicate the rows of
a table without a primary key, and the slaves report nothing for them: no
failure and no delay (POC-62,
[#855](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/855)).
Every table of an HA cluster needs a primary key; see
[Compatibility](compatibility.md).

`HAReady` follows `ReplicationHealthy` once the primary is resolved
([#249](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/249)):
it is `False` with the replication's reason while a slave does not apply the
master's log, so an alert on `cubrid_cluster_ha_ready` now also fires for a
stalled slave. In a cluster of more than one member, `HAReady` is `True`
only when every member other than the primary is observed as a slave and
applies; a member whose role is unknown or was not observed makes it
`Unknown` with `ReplicasNotObserved`, because nothing then shows that the
cluster has a working copy of the master. A primary with no observed slave
is therefore not reported as HA-ready; only a single-member cluster is ready
on its resolved primary alone. Missing evidence is held for a bounded time:
a slave whose applier could not be read, or a member whose role was not
observed, leaves `HAReady` as it was while that slave's last reading or that
member's last answer is younger than 60 seconds, and makes it `Unknown`
(`ReplicationNotObserved` or `ReplicasNotObserved`) after that or for a
member never observed. One read that times out does not move `HAReady` or
its `lastTransitionTime`, and missing evidence never makes it `True`.
Healthy roles and replication do not make it `True` either while the HA
bootstrap has not recorded a member as holding the database
(`MemberNotSeeded`) or has failed (its failure reason), because a member
seeded across a change of master can apply the master's log with nothing
waiting while it lacks rows the master committed (#768, #770).
`ReplicationHealthy` itself is `Unknown` for such an observation.
`cubrid_cluster_ha_ready` is 0 while `HAReady` is `False` or `Unknown`, so an
alert on it fires for a stalled slave and for a member not observed as a
slave past that bound. Nothing that routes
clients reads `HAReady`: `RoutingReady` and the read-write Service follow the
primary resolution only, so a stalled slave does not stop writes.
`Ready` and the Conditions of the Brokers say that Pods and Deployments are
available; they do not say that a client can run SQL. For an HA cluster,
`Ready` is also `False` (`MultiplePrimariesObserved`) while more than one
authoritative master is observed, since two masters are never a healthy
cluster (ADR-0001). In addition, more than one member's local active-master
claim keeps `Ready` false even when its role is untrusted for primary
resolution. Each additional claim must be fresh, name the member that was
asked, have an active server, and have exactly one matching local entry in
its node list.
A master that also lists another master is still untrusted for primary
resolution: `PrimaryResolved` remains `False/AmbiguousPrimaryObservation`,
and its instance role stays `unknown`. Its local active-master claim still
counts for `Ready`; two such members give `Ready=False` and
`cubrid_cluster_ready=0`. A stale response, wrong or missing identity,
inactive server, or contradictory local entry does not count as that claim.
Members that are not ready still give `InstancesNotReady` first.
A primary that is unresolved for any other reason leaves `Ready` to the
members for 60 seconds, measured from when `PrimaryResolved` was last
`True`: a failover leaves it unresolved for a few seconds (5 to
13 s in docs/poc/RESULTS.md), and `Ready` does not follow that. Past 60
seconds `Ready` is `False` with `PrimaryUnresolved` (#716), from the first
reconcile after that; an HA cluster is reconciled again 10 s after each pass,
so it follows up to one pass later (63 to 73 s after `lastTransitionTime` on
Kind, where a pass came about every 14 s). In POC-51 the
primary stayed unresolved for more than 8 minutes while every client of
`-rw` was refused. This reports only: the Operator still chooses no primary
and blocks no write (ADR-0005), and `WriteEndpointReady` still says only
that a read-write Broker Pod is available. A cluster whose writes go
through while a member cannot be observed, such as one whose Instance
Manager refuses the token or whose `cubrid heartbeat status` times out on a
loaded node, also reads `Ready=False` after 60 seconds, because no single
primary can be confirmed. A reconcile that ends before the roles are
observed, such as one whose write of an object fails, makes `PrimaryResolved`
`Unknown` (`RolesNotObserved`) and `Ready` `False` with the reason of that
step. The next observation makes `PrimaryResolved` `False` with a new
`lastTransitionTime`, and the 60 seconds still count from the earlier start,
so failures more frequent than 60 seconds do not keep `Ready` `True`. Only a
resolved primary ends the span. The start is kept in the Operator's memory:
after a restart of the Operator it is the `lastTransitionTime` of
`PrimaryResolved` again. Within the 60 seconds, as during a failover or
while a member is unreachable, `PrimaryResolved`, `HAReady` and
`RoutingReady` report the unresolved primary, and `Ready` does not.

A slave is stalled (`stalledSince` set in `status.instances[].replication`)
when log pages wait to be applied and its applier did not advance between
two readings of the same applier process. When the Instance Manager reports
the applier's position in the copied log (`Final LSA` of `cubrid applyinfo
-a -v`, #593), the position decides
([#249](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/249)):
a stall starts when the position did not move while the copy of the log grew
and pages waited at both readings, continues while the position stays and
pages wait, and ends when it moves or no page waits. When another applier
process takes over while a stall is reported and pages wait, the stall
starts again at that reading and continues while the new applier's position
stays, without the copy having to grow again; with no stall reported,
another applier starts none. Readings less than 5 seconds apart, as from
reconciles that events trigger, are not compared, and a slave that misses
one probe keeps its last reading as the base. The position moves
through the records of a transaction that is still open on the master,
while the counters (`appliedChanges`) move only at its commit, so a long
transaction does not make a healthy slave look stalled (docs/poc/RESULTS.md,
POC-48). An idle slave a few bytes behind the end of its copy, with no page
waiting, is not stalled. The positions themselves change every few seconds
on any healthy cluster, so the Operator keeps the last reading in memory and
not in the status, which therefore is not written more often; the reading
is kept only once the status it fed was written. After an Operator restart
or a change of leader there is no reading to compare with: the first reading
keeps a `stalledSince` already reported and starts none, so a stall that had
not been reported yet is reported one reading later. An Instance Manager
that does not report the position is judged by its counters as before, and
a long transaction can still make its slave look stalled, and with it
`HAReady`.

`ReplicationHealthy` judges only the slaves whose applier was read in the
current observation. When a read times out
([#278](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/278)),
the Condition is `Unknown` for that observation, while
`status.instances[].replication` keeps the last reading so that the stall
window goes on counting. Under intermittent read timeouts the Condition
therefore alternates between `Unknown` and `True` or `False`, and its
`lastTransitionTime` moves with it: an alert must not rely on a continuous
`False` duration. `stalledSince` carries the start of a stall across such
gaps. When the slave's applier process changes while pages still wait,
`stalledSince` starts again at that observation: the member stays reported
stalled (`cubrid_instance_replication_stalled` stays 1 and no
`member_replication_resumed` is logged), but the 60-second window starts
over, so a Condition that was `False` with `ReplicationStalled` for that
slave turns `True` again (`ReplicationRecovered`) for at least one window.

`ReplicationStalled` needs pages waiting to be applied, so it cannot see a
slave whose log copier receives nothing: that slave has nothing to apply
(docs/poc/RESULTS.md, POC-41). A second rule compares each slave's copy of
the master's log (`copiedEOF`, read with `applyinfo` on the slave) with the
end of the master's own log, which the master's Instance Manager reads with
`cubrid applyinfo -r localhost <db>` in the same pass (POC-42).
`status.instances[].replication.copyDelayedPages` is how many log pages the
master's log ends past the copy. When pages wait to be copied at two
readings in a row and the copy did not grow in between, `notReceivingSince`
is set; after 60 seconds `ReplicationHealthy` is `False` with
`LogCopyStalled`, which comes after `ApplyFailures` and `ReplicationStalled`.
Pages are compared, not offsets: an idle master's log still grows slowly,
and a healthy copy follows it within the page. So on an idle master the
stall is seen only once the master's log reaches the next page, which at
the idle rate of the local pair of POC-42 (about 150 bytes a second) takes
up to about 110 seconds, before the 60-second window. A reading without the
master's log end, because the master was not authoritatively observed or
its Instance Manager reports none, decides nothing: a copy that did not grow
keeps `notReceivingSince`, and one that grew ends it. An Instance Manager
that does not report the end of a copied log or of the master's log leaves
the rule out, and the slave is judged by the apply rules alone.

### What `RoutingReady=False` does not do

`RoutingReady=False` by itself reports that the Operator does not claim the
write endpoint is safe; with the reason of `PrimaryResolved` or
`NoBrokerAvailable` it changes nothing else: the `-rw` Service and the
read-write Brokers stay as they are, and the Brokers keep following the master
that CUBRID reports. Only a write quarantine, which `RoutingReady` reports
with its own reason, stops the read-write Brokers (see
[The write quarantine](#the-write-quarantine)). Its limits:

- **Only the managed write path.** A client that reaches a member's database
  server without a Broker of the `-rw` Service, for example `csql` run inside
  a database Pod, is outside that path, and nothing done to the path stops
  its writes.
- **Open sessions are not known to end.** A quarantine scales the read-write
  Broker Deployment to zero, which removes every `-rw` endpoint and is
  expected to end the sessions those Brokers hold. Whether every open session
  ends, and how soon, is not measured (#115); do not claim it.
- **Outside a quarantine nothing is blocked.** While `PrimaryResolved` is
  only unresolved, with no second active master and no unverified member
  beside the one active master (or no active master at all), new and
  open connections through `-rw` may go on accepting writes.
- **Nothing while the Operator is away.** A stopped Operator, or one that
  cannot reach the API server, changes nothing: the Brokers
  keep their configuration and CUBRID keeps failing over by itself
  (ADR-0005 section 7). The Conditions keep their last value, and
  `status.lastObservedTime` stops advancing, which is how a reader tells
  that they are stale (see [Freshness](#freshness)).

### The write quarantine

ADR-0005 section 8 sets the policy; this is what the Operator does. In each
pass of an HA cluster with a role prober it reads every member's answer and
Pod:

- An **active master** is a fresh answer claiming the master role with a
  `registered_and_active` server and its own node-list line saying master.
- A member is **verified** when it answered as a slave or replica, freshly,
  readably, with its own name and without contradiction, in this pass and in
  every pass since one at least 2 seconds earlier, from the same Pod UID and
  database container restart count, with no two consecutive answers more
  than 30 seconds apart. The bound follows the cadence of a healthy cluster:
  10 seconds between passes, up to 5 seconds for a pass that waits on an
  unreachable member, up to 5 seconds for the next answer, and a 10-second
  margin, so one slow member does not unverify a healthy slave. The member's Pod is read from the API server before
  and after the probes; a Pod that differs between the two reads verifies
  nothing in that pass. `status.memberVerifications` keeps since when
  (`nonMasterSince`, rounded up to the second) and the latest answer
  (`lastNonMasterAt`, written at most every 30 seconds when nothing else
  changes; the running Operator keeps it exactly in memory). Any other
  answer, a refused token, a new Pod or a restart removes or renews the
  entry, and so does a gap of more than 30 seconds, as across a longer
  restart of the Operator, after which any member other than the active
  master is unverified for a few seconds and the path is quarantined, unless
  it is pending (below). When the Pods cannot be read, only two active masters start a
  quarantine, nothing is verified or released, and the read-write Brokers
  are not scaled up in that pass; running ones keep running.
- A member whose last Pod's termination the kubelet confirmed is not
  unverified while its next Pod starts (ADR-0005, section 8, as amended by
  #870, accepted by the maintainer on 2026-11-14 UTC). Confirmed means that the Operator saw
  that Pod being deleted with its database container reported `terminated`
  no earlier than the deletion was requested (5 s allowed for clock skew;
  `ContainerStatusUnknown` does not count), through a Pod watch or its own
  reads, before the Pod was gone. It records the member's last Pod UID in
  `status.memberPods` and the confirmed Pod in `status.memberTerminations`,
  and records a termination only for the last Pod it saw of that member.
  The record (`confirmedAt` is the kubelet's report of the container's end,
  or the Operator's observation of it if earlier; an end more than 5 s after
  the observation is not trusted and not recorded)
  covers that Pod and the first next Pod the Operator sees, created no
  earlier than the confirmed Pod's deletion was requested (`nextPodUID`);
  another Pod of the member, the next Pod gone, a Pod of the member created
  after the confirmed one and deleted without a confirmation, or 90 seconds
  after `confirmedAt` end it, and an ended or expired record is not
  recorded again for the same Pod. The 90 seconds come from the Kind rejoin
  baselines and are not measured with this behavior yet. A Pod deleted with `--force`, a termination the
  Operator did not see (for example while it was stopped) and a lost VM
  leave the member unverified. The next Pod's first non-master answer
  starts its ordinary verification; from then on any other answer, or none,
  ends the exception, and so does a master role or an answer that
  contradicts itself. Once the next Pod has answered as a non-master, such
  a member counts as verified for the automatic release.
- Once the kubelet confirmed the termination of the Pod the quarantine
  recorded for the master of a `WriteQuarantinedMemberUnverified`
  quarantine (`writeQuarantine.observedMasterLeavingPodUID` and
  `observedMasterLeavingConfirmed`), that master ceasing to claim an active
  master does not escalate the quarantine. When exactly one other member is
  then the only active master, the quarantine is rebased on it (revision and
  release token change) and the former master becomes an affected member;
  with no active master it stays. While the master's Pod is only marked for
  deletion, which a Pod evicted from a node cut off from the API server also
  is, the quarantine is held, neither rebased nor escalated, until
  `observedMasterHoldUntil` (the Pod's grace period, at most 10 minutes of
  it, plus 90 seconds from when the Operator first saw the mark); after that,
  or when the Pod is gone without a confirmed termination, it becomes
  `WriteQuarantinedMasterChanged`. So does the master's recorded Pod gone or
  replaced while the Operator saw neither a mark nor a confirmed end of it. A second active master, or the master
  ceasing to claim while its Pod is not seen being deleted, still makes it
  `WriteQuarantinedMasterChanged`. No rebase is made in a pass that could
  not read the members' Pods.
- When the master's Pod is replaced during the role probes of the pass
  that starts a `WriteQuarantinedMemberUnverified` quarantine or rebases
  one, either Pod can have answered as the master (#938; ADR-0005,
  section 8). The quarantine records the master in its Pod read after the
  probes (`observedMasterPodUID`) and the departure of the Pod read before
  them (`observedMasterLeavingPodUID`).
  - That departure is confirmed (`observedMasterLeavingConfirmed`) only by
    the kubelet's confirmed termination of that very Pod, read or recorded
    in the same pass. It cannot be recorded in a later pass, because the
    member's last Pod seen is then its next one.
  - Without that confirmation, the next pass makes the quarantine
    `WriteQuarantinedMasterChanged`. That includes a graceful deletion whose
    end the Operator's watch and reads see only after the pass that read the
    replacement; the kubelet itself reports the end before the Pod object
    is removed.
- **The wait for the recorded Pod.** A confirmed end of an earlier Pod
  does not stand in for the recorded Pod: the Pod read after the probes, or
  the next Pod the quarantine followed the master to after that end.
  Another active master rebases the quarantine only once the recorded Pod
  has answered as a non-master during the wait, or its own end is
  confirmed. Until then the quarantine is held, neither rebased nor
  escalated. Two active masters still make it
  `WriteQuarantinedMasterChanged`.
  - **What counts as an answer.** A non-master answer in the pass or the
    pass before it, from the recorded Pod's current container start. An
    answer in a pass in which the recorded Pod changed between the reads
    before and after the probes does not count, and nor does an answer
    while no Pod of the master is recorded, also one that reaches the
    master's Service.
  - **The answer is kept** in `observedMasterAnsweredPodUID`, and the wait
    is over for good: later silence of that Pod does not escalate the
    quarantine, and one other active master rebases it. A new Pod never
    matches an earlier answer.
  - **A container restart** in the recorded Pod forgets that Pod's own
    answer. The restarted process then has until the later of the deadline
    and 90 seconds after the restart to answer. A restart of a Pod that
    never answered keeps the deadline, so a new 90 seconds always needs a
    real non-master answer first.
  - **A claim by the recorded Pod.** If the recorded Pod claims the active
    master again, the departure and the answer are cleared, and the
    quarantine stays beside it. A claim beside another active master makes
    it `WriteQuarantinedMasterChanged`.
  - **The deadline** is `observedMasterHoldUntil`: 90 seconds after the pass
    that recorded the earlier end or followed the master to another Pod, in
    place of any deletion-mark hold. A container restart does not set it
    again, except as above. A waiting quarantine stored without a deadline,
    as by an earlier version of the Operator, gets one 90 seconds after its
    first waiting pass. After the deadline, a recorded Pod that stayed
    silent or refused the token makes the quarantine
    `WriteQuarantinedMasterChanged`, even with no other active master.
  - **The recorded Pod's own end.** A recorded Pod marked for deletion is
    held by its own mark, as above. One read terminated, or with its own
    termination record, has its end confirmed, and the next active master
    rebases the quarantine. If the master is found in neither Pod, the
    recorded Pod needs its own confirmed end, or the quarantine becomes
    `WriteQuarantinedMasterChanged`.
  - **No Pod.** A pass that reads the master with no Pod keeps the last Pod
    recorded (`observedMasterPodUID` is not cleared). A master with no Pod
    after the probes of the starting pass is recorded with none
    (`observedMasterPodUID` empty). The first Pod of it read later is not
    judged a replacement lost without a confirmed end: that pass holds the
    quarantine, also after the deadline set at the start, and follows the
    master to the Pod with a fresh 90-second deadline. Without any Pod read
    by the deadline set at the start, the quarantine becomes
    `WriteQuarantinedMasterChanged`.
  - **The description** in `RoutingReady`, `Ready` and Events says, while
    the quarantine waits, the earlier Pod whose end was confirmed, the
    recorded Pod whose answer or end it needs ("no Pod read yet" when none
    is recorded), and the deadline. Once the wait is over, or with the
    master's own end confirmed, it says that one other active master
    rebases the quarantine. It does not call the old master the only active
    master in either case.
  - **Failed status writes.** A quarantine revision held in memory whose
    status write failed is kept over the earlier revision the status read
    still holds. The passes that record the earlier end, follow the master
    to another Pod, or see a container restart in it raise the revision, so
    a failed write does not lose their deadline. The first waiting pass of a
    quarantine stored without a deadline, and the pass that records the
    answer, may not raise the revision. A failed write there only restarts
    the 90 seconds or keeps the wait going, which can escalate the
    quarantine but never release it.
- A member that gives no answer is not unverified while the node its Pod was
  last seen scheduled on carries the taint
  `node.kubernetes.io/out-of-service` with the effect `NoExecute` (ADR-0005,
  section 8, "Unverified", item 2): see
  [Release on an out-of-service taint](#release-on-an-out-of-service-taint).
- `status.lastResolvedPrimary` is the primary of the last pass that resolved
  one, with `lastResolvedPrimaryTime`; it is never cleared.

A quarantine starts when two or more members are active masters
(`WriteQuarantinedMultipleMasters`), or when exactly one is and any other
member, whatever its rank, is not verified
(`WriteQuarantinedMemberUnverified`). Since the maintainer's decision of
2026-12-08 UTC (ADR-0005, section 8, rule 2) this includes a member ranked
below the master: a slave cut off from its peers, a member awaiting a
rebuild on an empty claim, a member whose Pod was deleted with `--force`, or
one whose probe was missed. Only the cover after a kubelet-confirmed Pod end,
the out-of-service taint, the exemption after a manual release and the
deferral for a pending answer hold it back. It is recorded in
`status.writeQuarantine`: a random 128-bit `generationID`, the `reason`,
`startTime`, the `members` with their Pod UID, observed role and the node
their Pod was last seen on (`nodeName`, the node to fence), the
`observedMaster` beside which it started, a `revision` and a random
`releaseToken`. A new member, a member removed or found in another Pod, or a
change of reason increments the revision and replaces the token; the
generation stays. A `WriteQuarantinedMemberUnverified` quarantine becomes
`WriteQuarantinedMasterChanged` when another active master is seen or the
recorded master answers as no active master in two passes 2 seconds apart.

While a quarantine is in force, the Operator keeps the read-write Broker
Deployment at zero replicas, first in every pass and from the stored status
alone, so also in the first pass after its own restart, and sets it back if
anything changes it. Before it asks for read-write Brokers it reads the
cluster from the API server, past its cache, and keeps them at zero when the
stored status holds a quarantine. When the read fails or the stored cluster
has another UID, no quarantine is known either way: the Deployment is not
scaled up in that pass, and running read-write Brokers are not stopped. A quarantine it decided is also kept in its memory until the
status that records its release is written, so a status write that failed or
a cache that is behind does not open the path; such a quarantine is put back
into the status and written again with a Warning Event. A stored quarantine
recorded for another cluster UID is enforced, reported once with
`WriteQuarantineClusterUIDMismatch`, and never released automatically. `enforcedTime` is set only once no read-write Broker Pod
exists and the `-rw` Service's EndpointSlices hold no endpoint, and unset
again if either is seen. `Ready` and `RoutingReady` are `False` with the
quarantine's reason, and the message says whether stopping the Brokers is
verified. The read-only Brokers, the `-ro` Service and the database members
are not touched. While a quarantine is in force, or a member is unverified in
a cluster whose primary was resolved once, the roles are observed every 3
seconds instead of 10.

Only `WriteQuarantinedMemberUnverified`, and `WriteQuarantinedMemberReturning`
(see [Return to service](#return-to-service)), are released by the Operator.
`WriteQuarantinedMemberUnverified` is released when two
passes at least 10 seconds apart each see the recorded master, in the same
Pod and container start, as the only active master and every other member
verified (or fenced, see
[Release on an out-of-service taint](#release-on-an-out-of-service-taint))
since before the first of them (`releaseCheckSince`), with no two
releasable passes more than 30 seconds apart (`releaseCheckLastTime`). A
restart of the recorded master revises the quarantine. `Ready` stays `False`
with `ReadWriteBrokersHeld` on the pass that releases it. The release is written to
`status.lastWriteQuarantineRelease` with the time and the method `Automatic`
before the read-write Brokers are scaled back: once that status write
succeeds, the same pass scales them back (#1003); if it fails, they stay at
zero and the next pass decides again. Any other
quarantine, and a `WriteQuarantinedMemberUnverified` or
`WriteQuarantinedMemberReturning` one that does not clear, ends only by the
manual release below.

#### Release on an out-of-service taint

ADR-0005 section 8 lets a `WriteQuarantinedMemberUnverified` quarantine be
released while a member cannot answer, as after its VM was powered off, on an
administrator's fence assertion: the taint
`node.kubernetes.io/out-of-service:NoExecute` on the member's Node. The
administrator adds it **only after** verifying out of band that the VM is
powered off or otherwise fenced, and records that proof; the taint itself
proves nothing about the database process, and a wrong taint on a live,
partitioned node can let a second database process run.

- **The member's node.** `status.memberPods[].nodeName` records the node the
  member's Pod was last seen scheduled on. It is kept while the member has no
  Pod, or one that is not scheduled yet, as after Kubernetes force-deleted the
  Pod from the tainted node and the StatefulSet recreated it `Pending`. A Pod
  of the member scheduled on another node replaces it. The Pod the node was
  read from is recorded with it (`nodePodUID`, `nodePodCreated`). The
  deletion of that Pod, as when Kubernetes force-deletes it from the tainted
  node, keeps the mapping. When the Operator's Pod watch saw a Pod of the
  member created no earlier than it (or at a time not known) deleted without
  a confirmed termination, that Pod may have run on another node: the
  recorded node is cleared from `status.memberPods` and the member is not
  fenced. Only a Pod of the member read scheduled on a node maps it again, so
  neither the watch forgetting the deletion (after 10 minutes) nor an
  Operator restart brings the old node back.
- **Limit.** A later Pod of the member scheduled on another node and deleted
  with `--force` entirely while the Operator was stopped, or while its Pod
  watch was disconnected, is not seen: the member stays mapped to the node of
  the Pod the Operator last read, and a taint on that node fences it although
  the later Pod may still run elsewhere.
- **Reading the taint.** In each pass, for every member that gave neither an
  active-master nor a trusted non-master answer, and every member with a fence
  record, the Operator reads that node's Node object from the API server, past
  its cache (RBAC: `get` on `nodes`, nothing more). Only the key
  `node.kubernetes.io/out-of-service` with the effect `NoExecute` counts; its
  value does not. A Node that does not exist fences nothing.
- **Only a silent member is fenced.** The taint fences a member only when it
  gave no answer at all in the pass: it could not be reached, or its last
  answer is older than 15 seconds. Any answer, including one without a
  trusted role (a master not yet active, no role, an unreadable answer) or an
  HTTP error such as a refused token, shows that the node the administrator
  asserted powered off is up. The taint then does not fence that member, its
  fence record ends, and a Warning Event `OutOfServiceTaintRefused` names the
  member, the node and the answer (once per member and message).
- **A taint without `timeAdded` is refused** the same way: without it a taint
  removed and added again between two passes cannot be told apart.
  `kubectl taint` sets `timeAdded` on a `NoExecute` taint.
- **A Node that cannot be read** (Forbidden, because the Operator may not read
  Nodes, or a timeout) is no evidence of a fence: no member is fenced in that
  pass and the fence records end. The members' Pods were read, so every rule
  still applies, and the decision is never less restrictive than with the
  taint. A silent member ranked above the only active master stays unverified:
  it starts a new quarantine, also right after a release on the taint, or
  revises the quarantine in force, which replaces its release token. A release
  check on the taint starts over. The read is retried, and the read-write
  Brokers follow the decision as in any other pass. A Node that does not exist
  fences nothing and is not an error. Only Pods that cannot be read limit the
  pass to the rule of two active masters and keep the read-write Brokers from
  scaling up.
- **The fence record.** `status.memberFences` keeps, for each member counted as
  fenced, the `nodeName`, since when the taint has been seen without a break
  (`since`, rounded up to the second) and the taint's `timeAdded`
  (`taintTimeAdded`) and the Node's UID (`nodeUID`). A pass that does not see
  the taint removes the entry; a taint seen on another node, with another
  `timeAdded` (removed and added again), or on a Node object with another UID
  (deleted and created again) starts it over.
- **What the taint does.** A fenced member is not unverified: from the first
  pass that sees the taint, before any release check, it keeps rule 2 from
  starting a quarantine about it, and it counts for the automatic release as a
  verified member does. It is still an active master when it claims to be one, so two
  active masters still start a `WriteQuarantinedMultipleMasters` quarantine.
- **The release.** The automatic release of a `WriteQuarantinedMemberUnverified`
  quarantine needs the same two passes at least 10 seconds apart as above;
  each other member must be verified by its answers or fenced by the taint in
  both, and a fence that started after the first of them starts the release
  check over. When a member counted as fenced, the release is recorded in
  `status.lastWriteQuarantineRelease` with the method `OutOfServiceTaint` and
  `fencedMembers` (member, node, `since`, `taintTimeAdded`), and reported with
  the Warning Event `WriteQuarantineReleasedOnOutOfServiceTaint`.
- **Not primary resolution.** The taint never makes `PrimaryResolved`,
  `HAReady` or `RoutingReady` `True`: they keep reporting what was observed,
  so `PrimaryResolved` stays not `True` while the fenced member cannot be
  observed. The release only lets the read-write Brokers start.
- **The Operator never adds, removes or infers the taint.** It does not treat
  a Node's Lease, its `Ready` condition or a Pod that disappeared as a fence.
- **Removing the taint** is part of the return to service below. A taint
  removed without it leaves the member unverified, and rule 2 quarantines the
  path again on the next pass; writes the returning database acknowledges
  before that pass are not protected.

#### Return to service

Before the taint is removed, the administrator closes the read-write path
with a barrier the Operator keeps across its own restarts (ADR-0005,
section 8, "Return to service"):

1. **Request.** Set the annotation to the returning member's name:

   ```sh
   NS="<namespace>"
   kubectl -n "$NS" annotate cubridcluster <name> database.cubrid.io/return-to-service=<name>-0
   ```

2. **Enforcing.** With no other quarantine in force, the members' Pods read
   and exactly one active master M that is not the returning member, the
   Operator starts a quarantine with the reason
   `WriteQuarantinedMemberReturning`, recording the member
   (`writeQuarantine.returningMember`, `members` with its `nodeName`) and M
   (`observedMaster`), and stops the read-write Brokers as for any quarantine.
   Until then the request waits, with one Warning Event
   `ReturnToServiceWaiting` per value and reason; an annotation that names no
   promotable member is reported the same way.
3. **Enforced.** Once no read-write Broker Pod and no `-rw` endpoint remains,
   `writeQuarantine.enforcedTime` is set and the Warning Event
   `WriteQuarantineEnforced` says that the taint of the member's node may now
   be removed. The only signal to untaint is `enforcedTime` set on a
   `WriteQuarantinedMemberReturning` quarantine whose `returningMember` is the
   member and whose `generationID` is the one the request started; an
   `enforcedTime` of another quarantine, or one read before the request, is
   not.
4. **Untaint.** The administrator removes the taint, only after step 3. The
   member's Pod is scheduled and starts.
5. **Verified.** The Operator needs the returning member verified by its own
   answers (non-master answers from one Pod and container start, at least 2
   seconds apart) in two passes at least 10 seconds apart, with M, in the same
   Pod and container start, the only active master and every other member
   verified, fenced by its own taint, or covered by a confirmed termination.
   The taint and a confirmed termination never count for the returning
   member, so this quarantine is never released by the taint.
6. **Released.** The release is recorded with the method `ReturnedToService`
   and `returningMember`, reported with the Normal Event
   `WriteQuarantineReleased`, and the read-write Brokers start in the next
   pass. The administrator then removes the annotation.

- **The barrier holds by itself.** Steps 2 to 5 are an ordinary persisted
  quarantine: it is enforced first in every pass, including the first after an
  Operator restart, and only step 5 or a manual release ends it. Removing the
  annotation does not end it.
- **Escalation.** If the returning member claims an active master, or another
  member does, the quarantine becomes `WriteQuarantinedMasterChanged`, which
  only a manual release ends; `returningMember` is kept.
- **One use.** After a release of a quarantine with a returning member,
  automatic or manual, `status.returnedToService` holds the member, and an
  annotation with that value is ignored: it does not close the path again or
  authorize a later return; it is reported once with `ReturnToServiceWaiting`,
  saying that the return was already released. The Operator clears the field
  once it sees the annotation removed or changed, so a later request for the
  same member needs the annotation removed first.
- **Taint removed before step 3.** The procedure forbids it, and the Operator
  cannot prevent it: the database may start and acknowledge writes before the
  barrier is enforced. A barrier already started still holds until step 5.

#### Manual release

Grant `patch` and `update` on `cubridclusters` only to identities
trusted to authorize release and return to service. The example
[`cubridcluster-editor-role`](../config/rbac/cubridcluster_editor_role.yaml)
grants both verbs for the entire resource, including the
`database.cubrid.io/release-write-quarantine` and
`database.cubrid.io/return-to-service` annotations. The controller checks
the release token and HA evidence. Kubernetes authorizes the write against
the resource and verb. Use the API audit log to identify the actor.
See [Kubernetes RBAC](https://kubernetes.io/docs/reference/access-authn-authz/rbac/).

For installations that delegate ordinary spec changes, evaluate a separate
admission policy that authorizes changes to those annotation keys. Before
enabling it, verify that ordinary edits and the controller's annotation
cleanup still work, and that the check covers create, patch and update
flows including server-side apply. Exercise the authorized emergency release
path with the policy enabled. See
[Kubernetes ValidatingAdmissionPolicy](https://kubernetes.io/docs/reference/access-authn-authz/validating-admission-policy/).

A manual release is a risk acceptance, not a fence the Operator verifies
(ADR-0005, section 8). Before it, the administrator obtains independent
evidence that the recorded members (`status.writeQuarantine.members`) other
than the master CUBRID reports were actually fenced, reviews possible
divergent data, and accepts that writes acknowledged by a member that was not
fenced may be lost.

The recorded members can include the member that CUBRID now reports as the
only active master: a quarantine for several active masters records every one
of them, and a quarantine whose master changed records the new master. That
member is not fenced. The controller accepts a release only while exactly one
member is an active master, so a release with that member powered off is
refused, and a release with every write path to it isolated restores no
writes. The administrator does not choose that member: CUBRID's heartbeat
does, and the administrator only verifies and reviews it.

First remove any release annotation already on the cluster, and confirm
that the quarantine is still in force. A release that the controller refused
leaves its annotation in place, and the controller accepts it on a later
observation that sees exactly one active master while its token is still
current, even after you stop at an item below. An empty annotation releases
nothing:

```sh
NS="<namespace>"
kubectl -n "$NS" annotate cubridcluster <name> database.cubrid.io/release-write-quarantine-
kubectl -n "$NS" get cubridcluster <name> -o jsonpath='[{.metadata.annotations.database\.cubrid\.io/release-write-quarantine}] {.status.writeQuarantine.generationID} {.status.writeQuarantine.revision}{"\n"}'
```

The output must start with `[]` (no annotation) and name the generation and
revision of a quarantine in force. If no quarantine is in force, the earlier
annotation may have been accepted before you removed it: read
`status.lastWriteQuarantineRelease`, record it, and do not continue with
this checklist.

Then check and record each item in your change record. Stop at the first
item you cannot confirm; with no annotation set, the quarantine stays in
force while you investigate.

- [ ] The quarantine you are reviewing: its reason, `startTime`,
      `generationID`, `revision` and recorded members, read together from
      `status.writeQuarantine` before you start the checks below. The
      review covers this generation and revision only.
- [ ] CUBRID reports exactly one active master: `cubrid heartbeat status`,
      run on every member that can be reached, names the same member as
      master, and the cluster's status agrees: in `status.instances`, that
      member is the only one whose `role` is `master`, and its
      `lastObservedTime` equals `status.lastObservedTime`.
      `status.currentPrimary` stays empty while any member cannot be reached,
      for example a member powered off below, so it is not the check here.
      Record which member it is.
      If it is not the master recorded before the quarantine, follow the
      change-of-master check below. Its data is reviewed in the data check
      below like every other member's.
- [ ] Each recorded member other than that active master is fenced, shown by
      evidence from outside the Operator, not only by the cluster's status:
      the member's node is confirmed powered off, or an enforced isolation
      blocks every write
      path to that member's server, including clients, Brokers and open
      sessions on its side of a partition, and also keeps CUBRID from making
      that member its active master. Failed connection attempts from
      your side are not such evidence: they cannot rule out clients or
      sessions that still reach the member. Isolation that blocks clients
      but leaves the member able to become master is not enough, because
      the release token does not name the master you reviewed (see below);
      if you cannot confirm that, power the node off.
- [ ] Every member's volume and logs are kept: no PersistentVolumeClaim is
      deleted and no member is rebuilt before the data check below.
- [ ] The data on every member was compared as described below for a change
      of master, and a member that could not be read is recorded as unknown.
- [ ] The person who authorizes the release has accepted in writing that
      writes acknowledged by a member that was not fenced, or missing from
      the master that remains, may be lost (ADR-0005, section 8).
- [ ] The release token is read after the members were reviewed, immediately
      before the annotation is set, in the same read as the quarantine's
      `generationID` and `revision`, and both still equal the values
      recorded in the first item. A new member, a member removed or found
      in another Pod, or a change of reason raises the revision and
      replaces the token, so a token of a later revision can cover a member
      you did not review. If either value changed, repeat the review
      for the new revision.

**Before releasing after a change of master** (`WriteQuarantinedMasterChanged`,
or `WriteQuarantinedMultipleMasters` where the master that remains is not the
one recorded before the quarantine), check whether the new master holds the
writes acknowledged before the quarantine. CUBRID chooses the master, and the
master it chooses can lack writes that the former master acknowledged. On the
VM lab on 2026-11-17 UTC, a member ranked above the active master was cut off
and then healed; CUBRID demoted the active master and left the higher-ranked
member as heartbeat master (its server `registered_and_to_be_active`), and
that member lacked 50 acknowledged writes that the other two members held.
The Operator kept the write path closed with `WriteQuarantinedMasterChanged`
([#115](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/115),
[#702](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/702)).

- Compare the data on every member before setting the annotation: for the
  tables your application writes, the row count, and a recent row you know
  was acknowledged before `status.writeQuarantine` started (a known key or
  marker), read on each member directly, not through `-rw`. The per-member
  `SELECT COUNT(*)` loop in
  [retained-volume recovery, step 5](operations/retained-volume-recovery.md#5-check-the-data-on-every-member)
  shows the form; use your cluster's Pod names. A member that cannot be read
  is recorded as unknown, not as holding or lacking those writes.
- If the new master lacks writes that another member holds, a release makes
  those writes unavailable through the managed write path, and new writes
  are accepted on top of the master's data. The missing writes may still
  exist on the other members, which are now slaves. Preserve every member's
  volume and logs.
- The Operator does not pick a winner between members holding different data
  (ADR-0005), and releases nothing on its own in this state. A verified
  procedure to recover such writes onto the new master, or to return
  mastership to the member that holds them, is not yet established
  ([#702](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/702)).
  Releasing in this state is a decision to accept that loss.

The release token is not bound to the master you reviewed. The controller
releases against whichever member is the only active master in the
observation that accepts the annotation, and exempts every other recorded
member. When CUBRID moves the active master from one recorded member to
another without a Pod or member change, as in a quarantine for several
active masters, the revision and the token stay the same
(`reviseQuarantine`, `internal/controller/quarantine.go`), so a release can
exempt the member you reviewed as master while another member you fenced
becomes master. Powering off the other recorded members rules this out;
the steps below only narrow the window and record the outcome.

Then set the quarantine's current `status.writeQuarantine.releaseToken` as an
annotation, only while its generation and revision are the ones you reviewed
and the cluster's status still shows the master you reviewed as the only
master. The check reads the per-member roles in `status.instances`, not
`status.currentPrimary`: while a recorded member is powered off, its role
cannot be observed, and the controller leaves `status.currentPrimary` empty
(`resolvePrimary`, `internal/controller/haresolve.go`), although it still
accepts a release with one active master. A member counts as the master only
when its `lastObservedTime` equals `status.lastObservedTime`, that is, when
it answered in the latest observation:

```sh
NS="<namespace>"
REVIEWED="<generationID> <revision>"   # the values recorded in the first checklist item
REVIEWED_MASTER="<member>"             # the active master recorded in the second checklist item
OUT=$(kubectl -n "$NS" get cubridcluster <name> -o jsonpath='{.status.writeQuarantine.generationID} {.status.writeQuarantine.revision} {.status.writeQuarantine.releaseToken} {.status.lastObservedTime}{"\n"}{range .status.instances[*]}{.name} {.role} {.lastObservedTime}{"\n"}{end}')
set -- $(printf '%s\n' "$OUT" | head -n 1)
MASTERS=$(printf '%s\n' "$OUT" | awk -v now="$4" 'NR > 1 && $2 == "master" { print $1, ($3 == now ? "current" : "earlier") }')
TOKEN=""   # set only once the annotation below was written
if [ "$#" -eq 4 ] && [ "$1 $2" = "$REVIEWED" ] && [ "$MASTERS" = "$REVIEWED_MASTER current" ]; then
  if kubectl -n "$NS" annotate cubridcluster <name> database.cubrid.io/release-write-quarantine="$3" --overwrite; then
    TOKEN="$3"
  else
    echo "The annotation was not set; nothing was submitted" >&2
  fi
else
  echo "The quarantine is not the reviewed generation and revision ($REVIEWED), or $REVIEWED_MASTER is not the only master in the latest observation; review again" >&2
fi
```

If the members change between that read and the annotation, the controller
ignores the annotation, because its token is no longer the current one. A
change of master between recorded members is not caught that way, so after
the release check that `status.lastWriteQuarantineRelease.observedMaster`
is the member you reviewed. The controller acts on the annotation in a later
observation, so a record read straight away can be an earlier release's.
Wait until the record's `releaseToken` is the token you set; until then the
release has not happened, and a different or missing token is not its
outcome. Wait only when the step above set the annotation (`TOKEN` is not
empty); an empty token would match a cluster with no release record:

```sh
if [ -z "$TOKEN" ]; then
  echo "No release annotation was set by the step above; there is no release to wait for" >&2
else
  for attempt in $(seq 1 60); do
    set -- $(kubectl -n "$NS" get cubridcluster <name> -o jsonpath='{.status.lastWriteQuarantineRelease.releaseToken} {.status.lastWriteQuarantineRelease.observedMaster} {.status.lastWriteQuarantineRelease.exemptMembers}')
    if [ "${1:-}" = "$TOKEN" ]; then
      echo "Released against master $2; exempt members: ${3:-none}"
      break
    fi
    sleep 5
  done
  if [ "${1:-}" != "$TOKEN" ]; then
    echo "No release with this token is recorded; read the quarantine and the latest release record:" >&2
    kubectl -n "$NS" get cubridcluster <name> -o jsonpath='quarantine: {.status.writeQuarantine.generationID} {.status.writeQuarantine.revision} {.status.writeQuarantine.releaseRefusal}{"\n"}latest release: {.status.lastWriteQuarantineRelease.generationID} {.status.lastWriteQuarantineRelease.method} {.status.lastWriteQuarantineRelease.releaseTime}{"\n"}'
  fi
fi
```

A missing record with your token does not by itself mean that the
quarantine is still in force. Read the last two lines the step printed:

- The quarantine line shows the generation and revision you reviewed: the
  release has not happened. A refusal, if any, is in its `releaseRefusal`,
  and the annotation stays in place and can still be accepted later, as described
  below.
- The quarantine line shows your generation with another revision: the
  members were revised, the token was replaced and the annotation is
  ignored. Review the new revision before setting a new token.
- The latest release line shows the generation you reviewed with a method
  other than `Manual`: the quarantine was released another way while you
  worked (a `WriteQuarantinedMemberUnverified` quarantine can be released
  automatically, and such a record has no `releaseToken`). Your annotation
  was not used; remove it.
- Anything else, such as no quarantine and a latest release of another
  generation, or a quarantine of another generation: a later release or
  quarantine may have replaced the record, so the outcome of your
  annotation is unknown. Do not record it as released or as not released;
  read the cluster's Events (`WriteQuarantineReleasedManually` names the
  first 8 characters of an accepted token) and record what you found.

If the record with your token names another member as `observedMaster`,
the release was accepted against a master you did not review, and the member you reviewed as master
is exempt without having been fenced. Record it in the change record, keep
every member's volume and logs, and report it in the issue tracker; this
procedure has no step that puts the released quarantine back.

A member whose former Pod's end the kubelet confirmed (a record in
`status.memberTerminations`) is spared a quarantine for 90 seconds, and a
release accepted inside that time gives it no exemption: the quarantine
starts again for it when the 90 seconds end, and needs a second release.
After replacing a member's storage, release once its record has left
`status.memberTerminations`.

The Operator acts on it in the next observation of the roles:

- It reads the cluster from the API server, past its cache, and compares the
  annotation with the **stored** quarantine's token. A token of an earlier
  revision, of another quarantine, or a quarantine recorded for another
  cluster UID is ignored, with one Warning Event
  `WriteQuarantineReleaseIgnored` per value. When the observation itself
  revises the members (which replaces the token), the annotation set before
  is ignored too: the new token has to be read and set after the revised
  members were reviewed. When the stored cluster cannot be read, or holds a
  later revision than the one the observation decided from, nothing is
  accepted and the pass is retried after a second, backing off to 30
  seconds while that repeats, but no later than the 3-second observation of a
  quarantine in force or of an unverified member.
- It refuses the release unless exactly one member is a fresh active master
  in that observation and the members' Pods were read. No active master, or
  two or more, is refused: a manual release does not restore a writable
  primary, and this build has no zero-master override. The refusal is in
  `status.writeQuarantine.releaseRefusal` and in the `Ready` and
  `RoutingReady` messages, with one Warning Event
  `WriteQuarantineReleaseRefused` per value and reason. The annotation is
  left in place, and is accepted on a later observation that sees exactly
  one active master while the token is still current.
- On acceptance it writes, in one status write,
  `status.lastWriteQuarantineRelease` with the method `Manual`, the consumed
  `releaseToken`, the accepted `members` with their Pod UIDs and restart
  counts, the `exemptMembers`, the `revision`, the one active master
  (`observedMaster`, `observedMasterPodUID`), the UTC `releaseTime` and a
  `warning` that acknowledged writes may be lost, and clears
  `status.writeQuarantine`. The read-write Brokers stay at zero until that
  status write succeeds (the status it writes has `Ready` `False` with
  `ReadWriteBrokersHeld`), and are then scaled back in the same pass, as
  after an automatic release. A Warning Event
  `WriteQuarantineReleasedManually` names the first 8 characters of the
  token, the members, the master and the warning.
- After that status write, it removes the annotation with a patch that
  applies only while the annotation still names the consumed token. If the
  removal fails, an annotation naming the token that
  `status.lastWriteQuarantineRelease.releaseToken` records is ignored and
  removed again in a later pass; it never releases another quarantine.

The release covers the members it accepted, and no others. It records them
in `status.lastWriteQuarantineRelease.members` with the Pod UID and database
container restart count the administrator reviewed, which the release
requires to be unchanged: a member found in another Pod or container start
revises the quarantine and replaces its token, and an annotation naming the
old token is ignored. It also records the active master's Pod UID and restart
count (`observedMasterPodUID`, `observedMasterRestartCount`), and every
accepted member but that master in `exemptMembers`, except a member whose old
Pod's termination the kubelet confirmed: it is not unverified, and its next
Pod is a new identity. A recorded member whose Pod is being deleted is still
the Pod that was reviewed, so it does not make the annotation inert.

While the release's master, in the same Pod and container start, is the only
active master, an exempt member that stays unverified, whatever its rank,
does not start a new quarantine by itself. Only the Operator process that accepted the release
and wrote it relies on the exemption (see below). It ends for good, and the
usual rules apply again:

- for a member, once it is verified (non-master answers at least 2 seconds
  apart), when its Pod UID or restart count differs from the recorded one, or
  when it is no longer a member: it leaves `exemptMembers`;
- for every member at once, when any member other than the release's master
  (an exempt member included) is seen as an active master, the release's
  master is seen as an active master in another Pod or container start, or
  the release's master gives a fresh, readable answer that does not claim an
  active master (it gave up the role): `exemptMembers` is cleared. An
  observation with no active master and no such answer, as when the master
  cannot be reached, changes nothing;
- for every member at once, in the first observation of an Operator process
  that did not accept the release: after a restart of the Operator or a
  change of leader;
- with the next release, automatic or manual: it replaces
  `lastWriteQuarantineRelease`, so a second manual release replaces the
  first one's exemptions with its own.

The exemption is granted only by the persisted status, and only to the
Operator process that accepted the release. An end is also kept in that
process's memory, which can only end an exemption: if the status write of the
pass that ended it fails, the next pass still treats it as ended and writes it
again. A new Operator process cannot know of an end that was never written,
and the evidence for it may be gone (an exempt member that was seen as master
and can no longer be reached), so it ends the exemption in its first
observation and persists that. The cost: after an Operator restart, an
accepted member that is still unverified, whatever its rank, starts a new
quarantine, which needs a new release token. A member awaiting a rebuild is
such a member: an Operator restart or a change of leader quarantines it
again, which withdraws an accepted rebuild whose restore has not started and
fails one whose restore has. No time window remains in which a stale exemption is used.

Each end is logged (`write_quarantine_exemption_ended`) and reported once
with a Normal Event `WriteQuarantineExemptionEnded` naming the members and
why. A member the release did not accept that becomes unverified starts a
quarantine as usual, about that member alone. Two or more active masters
always start one, including when an exempt member claims to be master.

The Operator cannot tell who set the annotation. The actor's identity comes
from the Kubernetes API audit log. Any principal that may `update` or `patch`
a `CubridCluster` can set it, so restrict that permission to administrators.
The Operator itself needs `patch` on `cubridclusters` to remove the
annotation, which it already held.

Editing `status.writeQuarantine` by hand is not a release: the Operator keeps
the quarantine it decided in its memory and writes it back to the status.
The annotation is the supported way to release a quarantine.

The guarantee rests on the status: an object restored without its status,
or an Operator build that does not know the field, does not keep it.

**When a healthy slave missed one role probe during a member rebuild.**
While a member whose storage was replaced rejoins the cluster
([Rebuilding a member](#rebuilding-a-member)), another slave can miss one
role probe, for example when its `cubrid heartbeat status` takes longer than
the Instance Manager's 4-second limit and is stopped. Whatever that slave's
rank, the single missed answer is enough to record it in a
`WriteQuarantinedMemberUnverified` quarantine (rule 2 of
[the write quarantine](#the-write-quarantine)) beside the emptied member. The Operator does not remove the slave when it
answers again, and the automatic release needs every member other than the
active master verified, which the emptied member cannot be while it has no
database. So the quarantine does not end, and no rebuild is offered while it
is in force. The release below is the procedure for this case only; release
nothing unless all three conditions hold at the moment of the release.

1. Before replacing the member's storage, record the Pod UID and database
   container restart count of every other member:

   ```sh
   NS="<namespace>"
   kubectl -n "$NS" get pods -l app.kubernetes.io/instance=<name>,app.kubernetes.io/component=database -o \
     jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.uid}{" "}{.status.containerStatuses[?(@.name=="cubrid")].restartCount}{"\n"}{end}'
   ```
2. Read what the quarantine records: its reason, the members with the Pod
   UID and restart count of each, and the master it was started beside.

   ```sh
   kubectl -n "$NS" get cubridcluster <name> -o \
     jsonpath='{.status.writeQuarantine.reason}{"\n"}{range .status.writeQuarantine.members[*]}{.name}{" "}{.podUID}{" "}{.restartCount}{" "}{.observedRole}{"\n"}{end}'
   ```

   Go on only if the reason is `WriteQuarantinedMemberUnverified`, and the
   members are the emptied member (in its new Pod) and slaves that missed a
   probe. This procedure does not cover a quarantine that records such a
   slave without the emptied member, for example one started after the
   emptied member's quarantine was released; investigate that slave instead.
3. **Condition 1: one active master is resolved, and the quarantine does not
   record it.** `PrimaryResolved` is `True`, `currentPrimary` names the only
   member whose role is `master`, it is not among the recorded members, and
   `status.lastObservedTime` is less than 60 seconds old (see
   [Freshness](#freshness)):

   ```sh
   kubectl -n "$NS" get cubridcluster <name> -o \
     jsonpath='{.status.conditions[?(@.type=="PrimaryResolved")].status}{" "}{.status.currentPrimary}{" "}{.status.lastObservedTime}{"\n"}{range .status.instances[*]}{.name}{" "}{.role}{" "}{.lastObservedTime}{"\n"}{end}'
   ```

4. **Condition 2: every recorded member other than the emptied one answers
   `slave` from the same Pod as before.** In the output of step 3, its role
   is `slave` and its `lastObservedTime` equals `status.lastObservedTime`,
   which means it answered in the latest observation. Its Pod UID and restart
   count, read again as in step 1, are the ones recorded before the storage
   was replaced, and the quarantine (step 2) records the same values. A
   member that restarted or was replaced in between does not qualify, because
   its data can no longer be assumed unchanged.
5. **Condition 3: release through the annotation with the current token**,
   as shown above. Read the token right after the checks; if the quarantine
   was revised in the meantime its token changed, and the checks are made
   again for the new revision. The Operator's own checks still apply: it
   refuses the release without exactly one active master, and ignores it if a
   recorded member's Pod or restart count changed.
6. After the Operator accepted the release (`status.lastWriteQuarantineRelease`
   names the quarantine's generation with the method `Manual`), request the
   rebuild when it is offered, and once the rebuilt member answers as a slave,
   check on every member, read directly and not through `-rw`, that every row
   your application knows was acknowledged is present, as in
   [retained-volume recovery, step 5](operations/retained-volume-recovery.md#5-check-the-data-on-every-member).
   A release does not show that no write was lost; only this check does.

If any condition does not hold, do not release: wait for it to hold, or
investigate the member that does not meet it. If the quarantine started
while the rebuild's restore was running, the rebuild ends `Failed`, and its
claim is not offered for a rebuild again; releasing the quarantine does not
change that. The Kind E2E member rebuild step applies these conditions before
it releases such a quarantine
([#1139](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/1139)).

## Freshness

A standalone cluster's member is asked for its engine version in every
reconcile, but it is not observed periodically: a reconcile runs on a change
of the cluster or of its objects, such as its Pod's readiness, not every 10
seconds. Only while the member's engine version is not known is it asked
again every 30 seconds (`standaloneVersionRetryInterval`), so that an idle
cluster does not stay blocked until an unrelated event. Each such reconcile
waits up to 5 seconds for the member's answer. `status.lastObservedTime`
stays unset for it, and `status.instances[].lastObservedTime` is the time of
the reconcile in which the member last answered, so its age tells how old
the standalone observation is. The 60-second rule below is for an HA cluster
only, and the member's time is not exported as a metric.

An HA cluster with role discovery publishes when its HA status was observed:

| Field | Meaning |
|---|---|
| `status.lastObservedTime` | When the Operator last asked every member for its role: the observation that `currentPrimary`, `instances[]` and `PrimaryResolved`, `HAReady` and `ReplicationHealthy` were derived from |
| `status.instances[].lastObservedTime` | The time of the observation in which that member last gave a reachable answer to the role query, whatever role it reported, that did not contradict itself or name another member; the same value as `status.lastObservedTime` for a member that answered in that observation |
| `status.instances[].replication.observedAt` | When the slave's applier counters were last read; the applier's position read with them is kept in the Operator's memory, not in the status |

- **The times only move forward, and are not written on every pass.** The
  Operator observes the roles every 10 seconds (`haResyncInterval`). A
  reconcile whose only change would be a newer time keeps the stored time
  while it is younger than 30 seconds (`observationWriteInterval`), so that an
  unchanged cluster is not written every 10 seconds. When the status is
  written for any other reason, it carries the newest times. A stored time
  can therefore be up to 30 seconds older than the observation it stands
  for: a member's time understates its last answer by up to that much.
- **A changing value is written on every pass.** Only the times are held.
  When anything else in the status changes, for example a slave's applier
  counters (`appliedChanges`, `delayedPages`) under load, the status is
  written on every pass, as it was before these fields existed.
- **A reconcile that does not observe the roles keeps the times.** After a
  failed step or during a recovery bootstrap the HA Conditions are `Unknown`
  with `RolesNotObserved`, and the times are neither advanced nor cleared:
  they still say when the roles were last observed. A member that does not
  answer keeps the time of its last answer while the others advance.
- **Reader rule: the HA status is stale when `status.lastObservedTime` is
  more than 60 seconds old.** While the Operator runs, the stored time can be
  up to 30 seconds old before a reconcile advances it, the next reconcile
  comes up to 10 seconds later, and asking the members takes up to 5
  seconds; 60 seconds leaves a margin over these 45 seconds. A reader
  compares against its own clock, so clock skew between the reader and the
  Operator adds to the age. A stale status must not be read as the current
  state of CUBRID: the Operator may be stopped, unable to reach the API
  server, or unable to observe the roles.
- **Passes that take longer.** The 45 seconds assume a pass whose members
  answer within the role query's timeout. Some passes do more before the
  roles are asked, and the time of the observation is taken when the
  answers are in, so while they run the age can pass 60 seconds although the
  Operator works: the HA bootstrap and the seeding of members (each call to
  an Instance Manager may take up to 30 seconds), the end of an Instance
  Manager token overlap (each member is asked about the token one after
  another, up to 5 seconds each), and a member that refuses the first of two
  tokens (the role query is sent twice). A standalone cluster's reconcile
  also asks its member, up to 5 seconds, but it publishes no cluster time
  this rule applies to. A reader that sees a stale status
  during these phases sees it correctly as "not observed recently", not as
  a stopped Operator; the Operator's log and Events tell which it is.
- A member whose `lastObservedTime` is older than the cluster's did not answer
  in the observation the cluster's time comes from; its role is then
  `unknown`.
- `status.lastObservedTime` is not set for a cluster without HA or without
  role discovery, whose roles are never observed. Without role discovery
  `status.instances[].lastObservedTime` is not set either; a standalone
  cluster with role discovery sets it for its member, as described above.
  The metrics `cubrid_cluster_last_observation_timestamp_seconds` and
  `cubrid_instance_last_observation_timestamp_seconds` export these times,
  the latter for the members of an HA cluster only.
- A Condition's `lastTransitionTime` is when its status last changed, not when
  it was last confirmed.
- No Condition says "stale", because nobody would be there to set it; the age
  of `status.lastObservedTime` says it instead.

## Transitions

A transition is a change of an observed state. It is logged once, by the
Operator, with the old and the new value; the ones marked with an Event also
produce one. The log's `event` is the Event's name in lower case with
underscores.

| Change | Event | Type | Log `event` |
|---|---|---|---|
| `status.currentPrimary` changes from one member to another | `PrimaryChanged` | Normal | `primary_changed` |
| `PrimaryResolved` becomes `False` | `PrimaryUnresolved`, with the Condition's reason in the message | Warning | `primary_unresolved` |
| `PrimaryResolved` takes the reason `InstanceManagerTokenRefused` (when it was `True`, also `PrimaryUnresolved`) | `InstanceManagerTokenRefused`, naming the members, never the token | Warning | `instance_manager_token_refused` |
| `PrimaryResolved` becomes `True` again | `PrimaryResolved` | Normal | `primary_resolved` |
| A write quarantine starts, or its reason, members or their Pods change | the quarantine's reason, naming the members, their observed roles and the active masters | Warning | `write_quarantine_started`, `write_quarantine_revised` |
| A write quarantine is verified as enforced: no read-write Broker Pod or `-rw` endpoint remains | `WriteQuarantineEnforced` | Warning | none |
| A write quarantine is released | `WriteQuarantineReleased` | Normal | `write_quarantine_released` |
| A write quarantine is released on the administrator's annotation | `WriteQuarantineReleasedManually` | Warning | `write_quarantine_released` |
| A write quarantine is released with at least one member counted as fenced by an out-of-service taint | `WriteQuarantineReleasedOnOutOfServiceTaint` | Warning | `write_quarantine_released` |
| The return-to-service annotation is not taken up: it names no promotable member, a return already released, another quarantine is in force, or there is not exactly one active master; once per value and reason | `ReturnToServiceWaiting` | Warning | none |
| An out-of-service taint is not counted as a fence: the member still answers, or the taint has no `timeAdded`; once per member and message | `OutOfServiceTaintRefused` | Warning | none |
| The release annotation does not name the stored quarantine's current token, or the members were revised in the same observation; once per value | `WriteQuarantineReleaseIgnored` | Warning | none |
| A manual release's exemption ends for a member, or for all of them | `WriteQuarantineExemptionEnded` | Normal | `write_quarantine_exemption_ended` |
| The release annotation names the current token, but the observation does not see exactly one active master or could not read the members' Pods; once per value and reason | `WriteQuarantineReleaseRefused` | Warning | none |
| `ReplicationHealthy` becomes `False` | `ReplicationStalled`, `ApplyFailures` or `LogCopyStalled` | Warning | `replication_stalled`, `apply_failures`, `log_copy_stalled` |
| `ReplicationHealthy` becomes `True` again | `ReplicationRecovered` | Normal | `replication_recovered` |
| A slave's `notReceivingSince` is set, or cleared | none | | `member_log_copy_stalled` (warn, with `copyDelayedPages` and `source`), `member_log_copy_resumed` |
| A member's role changes; a member first listed with the role `unknown`, as a standalone member always is, is no change | none | | `member_role_changed` |
| A member whose role was known gives no answer that counts: its role becomes `unknown` | none | | `member_role_unobserved`, with `oldRole`, the `reason` and the `requestID` of the role query when one was sent (see below) |
| A member begins to report an unfinished database, or reports it for another database, operation or state (see [Unfinished databases](#unfinished-databases)) | `UnfinishedDatabaseWaiting`, or `UnfinishedDatabaseRefused` when no operation of the Instance Manager takes it up now; the message names the member, the database and the operation | Normal; `UnfinishedDatabaseRefused` is a Warning | `member_database_unfinished`, with `member`, `database`, `operationID` and `state` |
| A member answers without reporting its database as unfinished (a member that gave no answer that counts keeps its last report and makes no Event) | none | | `member_database_unfinished_cleared` |
| The Operator refuses a cluster whose name it cannot manage (`Ready` and `Progressing` take `InvalidClusterName`) | `InvalidClusterName`, once while the reason and message stay the same | Warning | `condition_changed` |
| `MemberPlacement` takes the reason `MembersShareNode`, `SpreadBlockedByVolume` or `MemberUnschedulable`, or returns from one of them to `MembersOnSeparateNodes`, compared with the last `True` or `False` reason: an `Unknown` in between, as while a member's Pod is recreated, records no Event and is not compared with. The last reason is kept in the manager's memory; after a restart of the manager the stored Condition is compared with, so a problem that is `Unknown` at that moment can be reported once more | that reason, with the Condition's message | Warning; `MembersOnSeparateNodes` is Normal | `condition_changed` |
| Any other Condition changes its status or reason | none | | `condition_changed` |
| `Ready` becomes `True` | `ClusterReady` | Normal | `condition_changed` (`Ready`) |
| A Broker object is refused because the cluster does not control it (see [Conditions](#conditions)) | `BrokerReconcileFailed`, once for a refusal that stays the same; a Broker write that fails for another reason makes no Event | Warning | `condition_changed` (`BrokerReady`) |
| `DBAPasswordSecretResolved` becomes `False` or changes its reason or message: the DBA password Secret or its key is missing, empty, unusable or unreadable, or its value is no longer the database's DBA password (`DBAPasswordRotationUnsupported`) | that reason, naming the Secret and the key, never the value; once for a problem that stays the same | Warning | `condition_changed` (`DBAPasswordSecretResolved`) |
| A step could not write an object of the cluster (`Ready` takes that step's reason, see [Conditions](#conditions)) | the step's reason, such as `StatefulSetReconcileFailed`, once for a failure that stays the same | Warning | `condition_changed` (`Ready`) |
| The bootstrap reaches its next phase | `DatabaseCreated`, `DatabaseRestored` (a recovery restore completed and seeding starts), `PeersSeeded` | Normal | no log event of its own; `condition_changed` when `BootstrapReady` changes |
| A bootstrap step failed: attempts remain, or the last one failed | the step's failure reason with `Retrying` (`DatabaseCreationFailedRetrying`, `SeedBackupFailedRetrying`, `SeedRestoreFailedRetrying`, `RestoreFailedRetrying`), or without it after the last attempt; `RecordedOperationLost` when the record of an HA bootstrap or seeding step stayed missing, `RecordedOperationMismatch` or `SeedSourceContradicted` when its record is contradicted; `SeedSourceChangedDuringSeed` or `SeedSourceUnverified` when the master of a member's copy changed, or was not verified for more than 30 seconds, before the member was recorded as seeded | Warning | `condition_changed` (`BootstrapReady`); a failed recovery also `restore_failed` |
| A member is copied from another member than the one the database was created or restored on, because that member is no longer the master | `SeedSourceChanged` | Normal | `condition_changed` (`BootstrapReady`, reason `SeedSourceSelected`) |
| A seeded member has not caught up with its source 10 minutes after the first reconcile that found its restore completed and it not caught up (`status.databases[].seeding.catchUpSince`); a warning while the bootstrap still waits, not a failure: the member is not recorded as seeded, and a person decides | `SeedCatchUpOverdue`, once per copy (`seeding.catchUpWarnedAt`) | Warning | `condition_changed` only if `BootstrapReady` changes (it stays `SeedCatchUpInProgress`) |
| A seed restore reached another member than the one it names, which refused it before restoring anything (`BootstrapReady` takes `InstanceManagerWrongMember`) | `InstanceManagerWrongMember`, once when `BootstrapReady` takes that reason; the message names the database and the member the restore was meant for | Warning | `condition_changed` (`BootstrapReady`) |
| A member is replaced for a new image | `RollingUpdate`; not produced by the manager as built from `cmd/main.go`, which never deletes a Pod for an update (see `Updating` above) | Normal | none |
| The Instance Manager token is rotated, its overlap ends, a requested rotation waits, or a new token is generated under running Pods (ADR-0003) | `InstanceManagerTokenRotated`, `InstanceManagerTokenOverlapEnded`, `InstanceManagerTokenRotationDeferred`, all Normal; `InstanceManagerTokenRegenerated`, a Warning; none carries the token | | none |
| A CubridBackup reaches a phase: `Pending`, `Running`, `Uploading`, `Completed`, `Failed` | on the CubridBackup: `BackupPending`, `BackupStarted`, `BackupUploading`, `BackupCompleted`, `BackupFailed` | Normal; `BackupFailed` is a Warning | `backup_pending`, `backup_started`, `backup_uploading`, `backup_completed`, `backup_failed` |
| A recovery bootstrap takes a step: a restore operation is started (once for each attempt), restoredb begins after the download, the recovery ends | `RestoreStarted`, `RestoreRunning`, `RestoreCompleted`, `RestoreFailed` | Normal; `RestoreFailed` is a Warning | `restore_started`, `restore_running`, `restore_completed`, `restore_failed` |

The `reason` of `member_role_unobserved` is one of:

| `reason` | Meaning |
|---|---|
| the request's error, for example `Get "http://<member>.<namespace>.svc:9090/v1/role": dial tcp: ... no such host` | The role query could not be sent or got no answer |
| the error that the member's token could not be read with | The member was not asked |
| `the Pod has no IP yet` | The member was not asked: its Pod, read before the role queries, has no IP, as a Pod not yet scheduled after a node fence (#1003). It is recorded at once as a member that gave no answer, without waiting out the query's 5 s timeout |
| `status <code>`, for example `status 401` | The Instance Manager answered with an error status; 401 refuses the token |
| `unreadable answer` | The answer was not a role answer |
| `the Instance Manager reported no role`, followed by `: ` and the reason it gave when it gave one, for example `current node state 'unknown' is not an authoritative role` | The member does not report an authoritative role |
| `the Instance Manager reported an unrecognized role "<role>"`, the value quoted on one line with its control characters escaped and, when longer than 64 characters, cut and followed by `...` | The answer carries a role other than exactly `master`, `slave`, `replica` or `unknown`, for example `"primary"`, `"MASTER"` or `" master "`. The member answered, but its role is `unknown` and counts for nothing: not for the primary, and not as a slave or replica answer or an active master for the write quarantine |
| `the answer names the member <name>` | The answer came from another member |
| `the answer names no member` | The answer reports master or slave without naming the member it came from, so it cannot be told apart from another member's answer and the role does not count |
| `the role <role> contradicts the HA node list` | The answer contradicts itself |
| `a master whose server is not registered_and_active` | The member reports itself master while its server is not active |
| `the answer is older than 15s` | The answer came too long ago to count |
| `no answer`, `the member was not asked` | No answer was recorded for another cause |

The member's text and the request's error are made one line and, when
longer, cut to 256 characters followed by `...`; they are not otherwise
changed. The line is logged when the
role changes, in the reconcile that observed it. If that reconcile could not
write the status, the next one starts from the role stored before and logs
the line again.

A `CubridBackup` whose selected target is the master waits while that
member's answer to `GET /v1/role` does not show `backup-source-role`
(ADR-0013): with `InstanceManagerCapabilityMissing` when it answered
without it, as an Instance Manager of another build does (replace the Pod of
the member), `InstanceManagerCapabilityUnverified` when the answer is older
than 15 seconds or cannot be decoded, or `InstanceManagerUnavailable` or
`InstanceManagerTokenRefused` when the member cannot be asked. While no
target is recorded the backup stays `Pending` and records none, so a later
selection may take a standby. That wait has no time limit, unlike the wait
for object storage: a Warning Event with the condition's reason and message
is recorded once when it begins. A `PreferStandby` backup that fell back to
the master because the master's log end was not read stays on this wait and
does not begin the log-end wait again. A recorded master is not sent the
start again; an operation it holds under the backup's key is followed, and
otherwise the wait is bounded as below. A master the HA bootstrap has not
recorded as holding the database is not selected at all (`MasterNotSeeded`,
#770), so that refusal comes before this wait, whatever its Instance Manager
shows; a `PreferStandby` backup refused so after the log-end wait stays on
`MasterNotSeeded` and does not begin the log-end wait again.

The `BackupFailed` Event carries the message of the CubridBackup's `Ready`
condition. A backup whose start was not confirmed within 30 minutes
(ADR-0007: from `status.targetRecordedAt`, or for `ObjectStorageWaitExpired`
from `status.objectStorageNotAppliedSince`, which restarts whenever the
backup goes back to waiting for a safe target) ends with one of these
`Ready` reasons:

| Reason | Meaning | What to do |
|---|---|---|
| `RecordedTargetNotStarted` | The recorded target answered that it holds no operation of the backup | Nothing runs; create a new CubridBackup |
| `RecordedTargetUnverified` | The recorded target could not be asked whether it holds the operation, including when its operation store holds any record it cannot read (the lookup answers 500) | A backup may still run on the member named in the message; check it (`GET /v1/operations?idempotencyKey=`) before relying on the backup's prefix |
| `ObjectStorageWaitExpired` | No target was recorded: the selected Pod did not run with the cluster's `spec.objectStorage` | Nothing was started; restart the Pod with the cluster's settings and create a new CubridBackup |

A backup whose operation was started and recorded (`status.operationRef`)
but whose target then answers that it holds no record of it reports
`RecordedOperationMissing` while it waits, for 30 minutes from
`status.operationMissingSince`; a read of the operation clears that time and
the backup goes on. When the record stays missing, the backup ends with
`RecordedOperationLost` (ADR-0007, #457):

| Reason | Meaning | What to do |
|---|---|---|
| `RecordedOperationLost` | The target named in the message held no record of the operation named there for 30 minutes, for example after its operation store was lost or replaced | A backup may still run on that member and may have uploaded under the backup's prefix: check the member's processes and the prefix before relying on or deleting what is there, then create a new CubridBackup. No artifact is recorded |

A backup is `Completed` only when the operation its target answers
`Completed` for is the recorded backup operation (`status.operationRef`, of
kind `backup`) and reports an artifact with a manifest URI of the form
`s3://<bucket>/<prefix>/manifest.json` that a recovery accepts, a manifest
digest, and the backup's `spec.database`. The Operator does not read the
manifest itself. Otherwise the backup ends at once (#841):

| Reason | Meaning | What to do |
|---|---|---|
| `ArtifactUnverified` | The target named in the message answered `Completed`, but the operation is not the recorded backup operation, or its artifact lacks one of these fields or names another database; the message names which, and does not copy the value the member reported | No artifact is recorded and the backup is not started again. Check the member's operation (`GET /v1/operations/<id>`) and the backup's prefix, for example for an Instance Manager of another build, then create a new CubridBackup |

An Event is a notice, not the record. The Operator sends at most 100 Events
about one object in a row, and the allowance comes back at one Event in ten
seconds; an Event beyond it is dropped, and nothing reports the drop. Kubernetes
also merges Events that repeat and, by default, removes them after an hour. The
transition log line is written in every case, so the log is where a missing
Event is looked up.

Reserved for the rejoin and rebuild work (issue
[#116](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/116)):
`MemberRejoined` and `MemberRebuildRequired`.

## Logs

### Components

Every line says which component wrote it.

| Component | `component` | Runs in | Writes |
|---|---|---|---|
| Operator | `operator` | the manager Pod | stdout, JSON |
| Instance Manager | `instance-manager` | each database Pod | stdout, JSON |
| Database entrypoint | `db-entrypoint` | each database Pod | stdout, text |
| Broker entrypoint | `broker-entrypoint` | each Broker Pod | stdout, text |
| CUBRID engine, heartbeat, log copier, log applier | CUBRID's own files | each database Pod | files |
| CUBRID Broker | CUBRID's own files | each Broker Pod | files |

Our components write to stdout: on Kubernetes that is the file the node keeps
and rotates, and what `kubectl logs` shows. CUBRID keeps its own files, under
`$CUBRID/log` (`/home/cubrid/CUBRID/log`); `kubectl logs` does not show them.

### CUBRID's own log files

Which process writes which file is listed in `docs/poc/RESULTS.md`, POC-35.
The files are read in the Pod, for example:

```sh
kubectl -n <namespace> exec <cluster>-0 -c cubrid -- sh -c 'cd "$CUBRID/log" && ls -lR'
kubectl -n <namespace> exec <cluster>-0 -c cubrid -- sh -c 'tail -n 100 "$CUBRID/log/server/<db>.err"'
kubectl -n <namespace> exec <cluster>-0 -c cubrid -- sh -c 'tail -n 100 "$CUBRID"/log/*applylogdb*.err'
kubectl -n <namespace> exec <broker-pod> -c broker -- sh -c 'ls -lR "$CUBRID/log/broker"'
```

**Database Pods.** `$CUBRID/log` is the directory `cubrid-log` of each
member's data volume (PVC `data-<cluster>-<ordinal>`), mounted with a
`subPath`, beside the `databases` directory. The files survive a restart of
the container and the deletion of the Pod, and are deleted or retained with
the data PVC. They share the data volume's space: size `spec.storage.data`
for the bounded logs below, about 160 MiB on an HA member, as well as the
database and its active and archive log files; [Sizing a member's data
volume](operations/data-volume-sizing.md) gives the rule. Each member has this one claim. A second claim per member, as
first tried (#849), let the scheduler bind one claim to a node while the
other failed, and the member then stayed unschedulable (#856).
`$CUBRID/var`, which holds the log applier's lock file, stays in the
container (POC-21).

A StatefulSet's volume claim templates cannot be changed, and a new Pod
template would restart its members, so a cluster keeps the layout its
StatefulSet was created with:

- A StatefulSet created by an Operator between #849 and #856 has a second
  volume claim template, `log`. Its members keep their logs on the PVC
  `log-<cluster>-<ordinal>` (1Gi, of the data volume's StorageClass), which
  is deleted or retained with the data PVC and, like it, retained on a
  scale-down. That PVC never holds the database: nothing the Operator decides
  reads it, and a log PVC that is missing, new or left by an earlier cluster
  says nothing about a member's data.
- A StatefulSet created by an Operator before #849 keeps its CUBRID log files
  in the container, as before: they are lost when the container is replaced.

Only a cluster created again gets the current layout.

The entrypoint bounds what CUBRID keeps there, before it starts anything
(`build/instance-manager/entrypoint.sh`):

- `error_log` in `cubrid.conf` gives the server's error and access logs one
  name each, `server/<db>.err` and `server/<db>.access`, which are appended to
  across restarts; without it each server start minute gets a new pair, and
  CUBRID removed none of them in POC-35.
- `error_log_size` is 10 MiB: the server's, `cub_master`'s, each log copier's
  and applier's files and `cubrid_utility.log` are moved to one `.bak` when
  they pass it, so each name holds about 20 MiB, and a member with two peers
  about 160 MiB.
- Each server start still writes an empty `server/<db>_<date>_<time>.event`
  file; the entrypoint keeps the newest 20.

POC-35 showed no bound for the `pl/` logs and each utility's own `.err` file;
they stayed under 15 KB each there. Bounds observed: a file rotated within
about 350 bytes past `error_log_size`, with values from 8,000 to 100,000 bytes
(POC-35), and the server's error log rotated at 10 MiB to one `.bak` of at most
313 bytes more, seen on a standalone server in Docker with its logs on tmpfs,
not on the data volume and not in a Pod (`docs/poc/log-rotation-size-limits/`). That `cub_master`'s, the
copiers' and appliers' files and `cubrid_utility.log` rotate the same way at
10 MiB is an extrapolation from 8,000 bytes. A full log volume did not
stop a standalone server from committing (POC-35, on `tmpfs`); with a full log
volume on another file system, and on an HA member, this was not tried. With
the logs on the data volume, a full volume is also a full database volume.

**Broker Pods.** A Broker Pod has no persistent volume: `$CUBRID/log` is an
`emptyDir`, which survives a restart of the container and is lost with the
Pod. Its size limit is 256Mi, or 32 MiB plus 25 MiB for each CAS process when
`--broker-max-appl-servers` asks for more than that holds; the kubelet evicts
a Pod whose `emptyDir` passes its limit. Each CAS process's SQL and
slow-query logs rotate at `SQL_LOG_MAX_SIZE` (4096, in units of 1,000 bytes;
they rotated once a file passed about 4,097,000 bytes)
and its error log at the Broker's `error_log_size` (4 MiB), each to one `.bak`;
this was observed in Docker at these sizes, not yet in a Broker Pod
(`docs/poc/log-rotation-size-limits/`). `ACCESS_LOG` stays
`OFF`: its rotated copies were never removed in POC-35. The Broker's SQL logs
hold statements and their bound values.

### Fields

Keys follow the Kubernetes logging conventions: lower camel case. A field is
present where it applies, and has the same meaning in every component.

| Key | Meaning |
|---|---|
| `component` | One of the names above |
| `namespace`, `cluster` | The `CubridCluster` the line is about |
| `member` | The member (Pod name) the line is about |
| `database` | The database |
| `event` | A transition of this document, or the name of what was done |
| `reason` | A Condition reason, or why a request or command failed |
| `operationID` | A backup, restore, bootstrap or shutdown, from its start to its end |
| `requestID` | One call from the Operator to an Instance Manager, the same on both sides |

A health probe is logged below info level unless its answer changes. The
probes are answered without a token, so `/readyz` says only whether the
member is ready, and `/livez` only that the manager is alive. Why a member is
not ready is in the Instance Manager's log (`event` `not_ready`, with the
`reason`), at info level when the reason is new and below it while it stays
the same. Only one readiness status command runs at a time: requests that
arrive while it runs share its answer and its single logged reason, rather
than starting another command or getting a cached result of an earlier check.
A check that every request left before it ended, such as a status command
that outlasts the kubelet's timeout, is cancelled and logged with the reason
`no request waited for the readiness check to end; it was cancelled`.
`/livez` remains available during that check. The member's role is what
`/v1/role` answers to a caller with the token.
An operation record that could not be written is logged as an error
with `event` `operation_store_write_failed`, the `operationID` and the state
that is therefore not on disk; the retries of an operation's end that could
not be written are logged at debug level. While such an end stays unwritten
the member is not ready: `/readyz` answers 503 and the `not_ready` reason
starts with `OperationStoreWriteFailed` and names the operation (#473). Free
or repair the volume of `$IM_OPERATIONS_DIR`; the next readiness check writes
the end and the member is ready again. An operation record that cannot be
read or decoded is logged once as an error with `event`
`operation_record_unreadable`, its `operationID` and the error, also when it
was found at start; while it stays unreadable the Instance Manager starts no
backup, restore or HA bootstrap and answers each start `500` with the code
`OperationRecordUnreadable` (ADR-0003, #427). A record whose operation ended more than
30 days ago, and that nobody read and the manager did not start within those
30 days, is removed at the next start request and logged at info level with
`event` `operation_record_pruned`, the `operationID`, `kind`, `state` and
`updatedAt`; records still named by an ownership marker are kept. When the
markers cannot be read, the clock is earlier than the last change of a
record, or a removal fails, nothing more is removed and a
warning with `event` `operation_store_prune_skipped` gives the error; the next
start request tries again (ADR-0003, #369). A restart counts as a read of
every record, so a manager that restarts at least every 30 days removes
nothing and its store keeps growing; this is deliberate, because reads before
a restart are not known.

A record whose `updatedAt` lies in the future, for example one written while
the node's clock was ahead, stops all pruning until the clock passes it. Each
start request then logs `operation_store_prune_skipped` with that record's
`operationID` and `updatedAt`, and an `err` that starts with `the clock (...)
is before the last change of operation`. This fails safe: records are kept,
never removed early, and requests are answered as usual. Check the node's
clock first; if it is right, the record's time is wrong, and pruning resumes
by itself once the clock passes it. A person may also remove that record by
hand once its operation is confirmed not to run and nothing polls it (see the
runbook below for checking a record's operation). The operator reports that start
as `InstanceManagerOperationRecordUnreadable` (#481): on `BootstrapReady` it
waits without using up an attempt; a `CubridBackup` waits within the
recorded-target bound like any member that cannot be asked (ADR-0007). The
runbook below says what to do. A credential is never logged: no
token, no `Authorization` header, no object-storage key, also not inside a
failed command's output.

A failed or cancelled backup removes its staging directory only once no
process holds a file in it (ADR-0007, #469). `cub_server` writes the file of
`backupdb -C` and may hold it for a short time after the backup ended
(POC-27). The Instance Manager logs that wait with the `operationID` and the
`stagingDir`:

| `event` | Level | Fields | What it means |
|---|---|---|---|
| `backup_staging_writer_wait` | info | `holders` | A process (`pid comm path`) holds a file in the staging, or its holders cannot be told; the backup waits, looking again every 200 ms for up to 30 s |
| `backup_staging_writer_closed` | info | `waitedMilliseconds` | The files were closed; the staging is removed and the operation ends `Failed` |
| `backup_staging_writer_timeout` | warn | `holders`, `waitedSeconds` | A process still held a file after 30 s: the staging is kept, never uploaded or reused, and the operation's failure reason says so |
| `backup_staging_held` | warn | `destination`, `entry`, `holders` | A backup request or the cleanup at start found such a kept entry still held: the destination is kept, and a request to it is answered `409` `StagingDestinationInUse` until the file is closed; a request after that removes the entry. A link is never followed and never counts as held |
| `restore_staging_legacy` | warn | `path` | Before a restore, the manager found `backup/` directly in the request's restore staging directory: backup files an Instance Manager built before restore attempts had directories of their own (#866) staged there. No restore reads them and the manager never removes them; they hold space on the data volume until a person removes them ("Runbook: backup files an earlier Instance Manager left in restore staging") |

A `backup_staging_writer_timeout` or a repeated `backup_staging_held` names
the holder: find out why it still writes before anything is removed. The
manager never signals `cub_server` for this. The operator does not send
another request to that destination (a destination belongs to one
`CubridBackup` UID or to one bootstrap), so a kept entry stays until the
next Instance Manager start, whose cleanup removes it once nothing holds a
file in it. To clear it earlier, check from inside the Pod that no process
holds a file under it (`ls -l /proc/*/fd 2>/dev/null | grep <stagingDir>`
prints nothing); it is then safe to delete
(`rm -r <stagingDir>`). A file that `cub_server` never closes is closed when
`cub_server` restarts.

### Runbook: an operation record that cannot be read

While one record is unreadable, the member starts no backup, restore or HA
bootstrap (`500`, `OperationRecordUnreadable`); the database keeps serving.

1. Find the record. The operation ID is the `operationID` of the
   `operation_record_unreadable` log line, or is named in the `500` message
   (`read operation op-…: permission denied`, `decode operation op-…: …`).
   A record that decodes but has no kind, no idempotency key, or no
   database or one that is not a valid database name (a letter, then
   letters, digits or underscores, 17 characters at most) is unreadable too,
   whatever its state: its message names the ID, kind, key length and
   database it holds (#865). A record left by a build before the 17-character
   limit with a longer name is one of these. The steps below apply to it as
   well; a terminal one (`Completed` or `Failed`) holds no database, so
   removing it (step 3) is safe once its operation is confirmed not to run.
   The file is `$IM_OPERATIONS_DIR/op-<id>.json` in the database container
   (by default `/var/lib/cubrid/operations`, on the PVC).
2. Confirm that its operation does not run: no `backupdb` and no
   `restoredb` process in the container, for example
   `kubectl exec <pod> -c <db container> -- ps -eo pid,args | grep -E 'backupdb|restoredb'`.
3. Then either:
   - **Repair it.** Fix the file's owner and mode (the manager's user must
     read and write it) or its contents. The record is readable again at the
     next request, and starts are admitted. A record that was unreadable when
     the manager started and has not ended becomes `Failed` with
     `manager restarted while operation was in progress` at its first read,
     as it would have at the start.
   - **Remove it**, when it cannot be repaired. Move the file out of the
     directory rather than delete it, so it can be inspected. Its idempotency
     key is then unknown to the manager, and a poll of its ID answers `404`.

### Runbook: backup files an earlier Instance Manager left in restore staging

An Instance Manager built before restore attempts had directories of their
own (#866) downloaded every restore into
`/var/lib/cubrid/restore-staging/<name>/backup`, where `<name>` is the
cluster's UID for a recovery restore or `seed-<cluster UID>` for a seed
restore, and could leave that directory behind after a failed or interrupted
restore. It can hold nearly a whole backup on the member's data volume, so a
later restore may be refused for lack of staging space. A current Instance
Manager stages each attempt in `<name>/<operation ID>/`, never reads
`<name>/backup`, and never removes it; it logs `restore_staging_legacy`
with the path before each restore that finds one.

1. Confirm that the member's Pod runs the Instance Manager image of the
   upgraded Operator, that is, the Pod was replaced after the upgrade:
   `kubectl get pod <pod> -o jsonpath='{.spec.containers[*].image}'`. Only
   an Instance Manager of an earlier build reads `<name>/backup`, and only
   while its restore runs.
2. Confirm that no restore runs on the member: no `restoredb` or
   `restoreslave` process in the database container. The image has no
   `ps`; read the process list from `/proc`, for example
   `kubectl exec <pod> -c <db container> -- bash -c 'for p in /proc/[0-9]*; do tr "\0" " " < $p/cmdline; echo; done' | grep -E 'restoredb|restoreslave'`,
   which prints nothing when none runs. A restore of the current build
   started meanwhile does not read `<name>/backup` either.
3. Remove the directory:
   `kubectl exec <pod> -c <db container> -- rm -rf /var/lib/cubrid/restore-staging/<name>/backup`.
   Remove nothing else below the staging root by hand: a directory named
   `op-…` belongs to a restore attempt, and the manager removes it once its
   operation has ended.

### Runbook: a standalone member that starts only the Instance Manager

The database entrypoint of a standalone member (`CUBRID_COMPONENTS=SERVER`)
refuses to create over or start a database it cannot show to be whole, and
runs only the Instance Manager instead of crash-looping (ADR-0003, #312). The
member is then not ready. Read the reason in `kubectl logs <pod>`:

| Log line (`[im-entrypoint]`) | What it means | What to do |
|---|---|---|
| `database '<db>' is unfinished (<dir>/.im-operation): the entrypoint's createdb did not complete; …` | The entrypoint's own `createdb` was interrupted or failed. Its volumes may be left, registered in `databases.txt` or not. The server never ran on them | No CUBRID process runs in the Pod, so the files can be changed from inside it (`kubectl exec`): remove `<dir>` and the `<db>` line of `databases.txt`, then delete the Pod. Its next start creates the database; in a recovery bootstrap (the log then says to run the restore again) it waits for the restore instead |
| `database '<db>' is unfinished (<dir>/.im-operation): the marker names no operation of the Instance Manager; …` | The marker is empty, unreadable or a dangling link, so neither the entrypoint nor the manager owns it | Find out where it came from before anything is removed; then as above |
| `database directory <dir> holds files, but '<db>' is not registered in …/databases.txt: …` | Files without a registration and without a marker: an interrupted `createdb` of an earlier build, or someone's data | Move the files out of `<dir>` from inside the Pod (keep them if they may be data), then delete the Pod |
| `could not prepare createdb of '<db>' in <dir> (…)` | `databases.txt`, the directory or the marker could not be written, or the marker could not be synced; `createdb` was not run, and a marker this start wrote was removed again | Fix the volume (permissions, space) and restart the member |

The entrypoint never removes these files itself, and neither does the
Instance Manager. A database that carries the marker is also reported in
the cluster's status (see [Unfinished databases](#unfinished-databases)).

### Unfinished databases

A database whose directory carries the Instance Manager's ownership marker
(`<db>/.im-operation`) is the unfinished work of a `createdb` or
`restoredb`. The entrypoint neither creates over nor starts it, on an HA or
a standalone member, and runs only the Instance Manager (ADR-0003). The
Instance Manager reports such a database in its role answer
(`unfinished: {database, operation, state, reason}`), next to the role,
which it does not change. The Operator copies it into
`status.instances[].unfinishedDatabase`, from the same answer that sets
that member's `lastObservedTime`, and makes an Event when it appears or
changes (see [Transitions](#transitions)). The report only reads the marker
and the operation record: it removes, clears, starts and writes nothing, so
an operation record is not changed by a role answer either. The marker of an
operation that runs now, such as a `createdb` or `restoredb` of a bootstrap
or recovery in progress, is not reported: it is that operation's work, which
`BootstrapReady`, `status.bootstrap` and `status.databases[]` report.

```bash
kubectl -n <namespace> get cubridcluster <name> -o jsonpath='{range .status.instances[*]}{.name}{"\t"}{.unfinishedDatabase}{"\n"}{end}'
kubectl -n <namespace> get events --field-selector involvedObject.name=<name>,reason=UnfinishedDatabaseRefused
```

| `state` | When | What to do |
|---|---|---|
| `WaitingForOperation` | The marker names an operation of this member's Instance Manager that has ended: it failed before it recorded restored data, also by a restart of the manager, or it completed but left its marker | Nothing by hand while the HA bootstrap or recovery bootstrap still retries (`BootstrapReady` carries the step's failure reason with `Retrying`): its next restore or HA bootstrap of the database on this member removes what a failed operation left, or clears the marker of a completed one, then goes on. Once that bootstrap has ended `Failed` (the failure reason without `Retrying`, or `BootstrapRecoveryFailed`), the Operator starts no further attempt and nothing clears the directory: the database waits for a person (ADR-0010, ADR-0008). Read the reason in `BootstrapReady` and the member's log, and treat the directory as for `Refused` below before anything is removed |
| `Refused` | The marker was written by the entrypoint around its own `createdb`; it names no operation (empty or unreadable); it names an operation this Instance Manager does not know; it names a restore that recorded its data as restored before it failed; or the marker, the database root or the operation record cannot be read now, so the database cannot be judged (`message` says `cannot be judged now` and the error) | Nothing removes the directory. For the entrypoint's `createdb` and a marker that names no operation, follow [the standalone runbook](#runbook-a-standalone-member-that-starts-only-the-instance-manager). For restored data, a restore with the same request takes the data over and starts it; otherwise follow "Runbook for restored data left for a person" in ADR-0008. For an unknown operation, find where the directory came from before anything is removed. For `cannot be judged now`, nothing is decided yet: fix what the error names (for an operation record, follow [the record runbook](#runbook-an-operation-record-that-cannot-be-read)); the next answer judges the database again |

The field is absent for a database without the marker and for a marker of
an operation that runs now. A member that gave no answer that counts keeps
its last report, so a missed probe neither clears it nor makes its Event
again; a member that was never reached shows nothing here, and its
container log still says
`database '<db>' is unfinished (<dir>/.im-operation): …`. A standalone
member is observed when its cluster is reconciled, not periodically (#155),
so its report can lag behind the marker until the next reconcile.

### Runbook: a member that waits for its data volume

Every database member takes the member lock on its volume
(`<CUBRID_DATABASES>/.member-lock`) before it writes anything there, and
holds it until its container ends. It waits for as long as another
container of the member holds that lock, at any stage of that container's
life, and then for as long as another process holds a CUBRID lock on the
volume. Both happen when the old container of a member still runs there,
for example after a Pod was deleted with `--grace-period=0 --force`
(ADR-0003, #472, #475). The wait itself
has no time limit; the container's startup probe (ten minutes) still runs
during it, so a volume held for longer restarts the container, which then
waits again and starts nothing meanwhile. The Pod is not ready meanwhile, and its log (`kubectl logs
<pod>`) says why, in the Instance Manager's JSON lines:

| `event` | Level | Fields | What it means |
|---|---|---|---|
| `member_lock_busy` | warn | `file`, `waitedSeconds` | Another container on the volume on this node (an earlier container of this member) holds the member lock `file`. Logged at once, then every 10 seconds |
| `member_lock_acquired` | info | `file`, `waitedSeconds` | This container holds the member lock now, until it ends; next it checks CUBRID's own locks |
| `volume_in_use` | warn | `file`, `pid`, `waitedSeconds` | Another process holds the lock on `file` (`<db>_lgat` of the server or the log copier, `<db>_lgla__lock` of the log applier), although this container holds the member lock: a process of a container that took none, such as one of an earlier image. `pid` is 0 when the holder runs in another container. Logged at once, then every 10 seconds |
| `volume_check_failed` | warn | `err`, `waitedSeconds` | The volume could not be checked (a file or directory could not be read); counted as held, so the member keeps waiting |
| `volume_free` | info | `waitedSeconds` | No other process holds a lock; the member goes on to start |
| `volume_wait_stopped` | info | `err` | The wait ended without the volume found free, and nothing was started: a termination (`[im-entrypoint] terminated while waiting for the data volume: nothing is started`), or the member lock could not be taken (`err` says why; the container then ends and is started again) |

A member that logs `member_lock_busy` or `volume_in_use` for longer than the
old container's termination grace period has something else running on its
volume: find the process (on the node, `lslocks` or `/proc/locks` shows the
holder of the file; the member lock is an `OFDLCK` line, whose PID was
shown as -1 on the kernel tested, so look for the processes that have the
file open) before anything
is removed. Each startup-probe restart during a
long hold adds to the container's restart back-off (`CrashLoopBackOff`, up
to five minutes), so after the release the member may start up to that much
later. Nothing here removes or breaks a
lock, a lock file or data; never remove `.member-lock` while a container of
the member may run.

A member that ends at once with `could not open the member lock` cannot open
`.member-lock` for writing. The entrypoint creates it with the default
permissions (`0644` under the usual umask), owned by the user it ran as, so a container that runs
as another UID afterwards is refused, as it would be by the data files: run
the member as the user that owns the volume. A member that ends with
`volume_wait_stopped` and a lock error other than a held lock (for example
`invalid argument` on a sandboxed runtime without open file description
locks) never starts there; that is by design.

### Rebuilding a member

A member of an HA cluster whose storage was lost is rebuilt only on an
administrator's explicit request, which names the member and carries a
one-time token the Operator publishes for it, as on the
[manual release](#manual-release) of a write quarantine (#117). A member that
the HA bootstrap recorded as seeded (`status.databases[].seededMembers`) is
never seeded again without such a request. The Operator never deletes a
PersistentVolumeClaim, and its RBAC does not allow it to: the administrator
provides the empty replacement claim.

**What the Operator records.** While a member answers as a master or a slave,
freshly and consistently, from a Pod created no earlier than its data claim
`data-<member>` and whose Pod UID did not change during the observation, the
Operator records that claim's UID and the PersistentVolume it is bound to in
`status.memberDataClaims`. That claim and that volume have held the
database, and their data is never discarded on a request. A member recorded
there also counts as holding the database, as a member in `seededMembers`
does. When a member is later seen running the database on another claim, for
example after its rebuild, its earlier record moves to
`status.formerDataClaims` and is never removed: the volume it names may hold
the only copy of writes no other member has, such as a lost primary's
storage, and is never taken for a replacement of any member if it is bound to
a new claim. The claim and volume of a rebuild that ended `Failed` after its
restore was started are added there too, as they may hold what that restore
wrote, and are never offered for a rebuild again. That list holds at most 64 records. Once it is full, a later
claim is not recorded, the member's earlier record stays in
`status.memberDataClaims`, and no rebuild is offered or accepted for any
member of the cluster: every request is refused with "the list is full". The
Operator never removes a record to make room. To replace a member's storage
after that, restore the database from a backup into a new cluster
(`spec.bootstrap.recovery`) and move the clients to it.

These records are compared by claim UID and PersistentVolume name only. The
Operator does not read PersistentVolumes, so a retained disk exposed again
under a new PersistentVolume name (the same CSI volume handle, or the same
local path on the same node) is not recognised. The records also live only
in the cluster's status: deleting and recreating the CubridCluster, restoring
it without its status, or running an older Operator that does not know the
field loses them. In all of these cases the restore's own check is the guard
that remains: the Instance Manager refuses to restore into a target that
already holds a database.

**When a token is published.** `status.memberRebuildOffers` lists one entry
per member that can be rebuilt now, with its `token`, the member's `podUID`,
`claimUID` and `volumeName`, and the `source` member and its `sourcePodUID`.
A member is listed only when all of these hold in the latest observation:

- the HA bootstrap has copied the first database to every member
  (`haConfigured`), and the member is recorded as holding it;
- no write quarantine is in force (`status.writeQuarantine` is empty): a
  rebuild never picks between the data of members that may have diverged,
  and is no way around the [manual release](#manual-release). A member on
  an empty replacement claim gives no role, so rule 2 of
  [the write quarantine](#the-write-quarantine) names it whatever its rank:
  90 seconds after the kubelet confirmed its old Pod's end, or at once after
  a deletion the Operator did not see confirmed. Every rebuild therefore
  needs a manual release before it is offered, and the release exempts the
  member only for the Operator process that accepted it;
- the member is not inside the 90-second cover after the kubelet confirmed
  its old Pod's end (it has no record in `status.memberTerminations` whose
  `confirmedAt` is less than 90 seconds ago). Rule 2
  does not name it then, but unless it is verified as a slave first, a write
  quarantine for it starts when the cover ends, and that quarantine would
  fail a rebuild whose restore had started. Wait for that quarantine, release
  it, and request the rebuild with the token offered after the release. A
  request inside the cover is refused with a message saying so (ADR-0005,
  section 8, amended by the maintainer on 2026-12-08 UTC, #126). A member
  verified inside the cover loses the record and is not refused for it; it
  normally needs no rebuild;
- no other rebuild is in progress (`status.memberRebuild` is empty);
- the member is not the current primary and does not report itself master;
- every other member answers, freshly and consistently, and exactly one of
  them is an active master, the `source`; the others answer as slaves. A
  member that lost its storage gives no role, so `PrimaryResolved` stays
  `False` meanwhile: the source is found among the other members. A member
  whose Pod UID changed between the reads before and after the role probes
  counts as one that did not answer;
- the member has a Pod and a data claim that is bound to a volume, is not
  being deleted and was created no later than the Pod, a claim of the member
  is recorded in `status.memberDataClaims`, the current claim has another
  UID, and neither the claim nor its PersistentVolume name is in any
  member's record in `status.memberDataClaims` or `status.formerDataClaims`:
  the claim was replaced, and a retained PersistentVolume bound to a new
  claim is not taken for an empty one;
- the observation is complete: the members' Pods and data claims were read,
  and the write quarantine step did not fail in the same pass. When it fails,
  the status may still show the quarantine of an earlier pass, so a request
  in that pass is refused ("the write quarantine step failed"), the offers
  stay as they were, nothing is recorded, and an accepted rebuild is kept
  unless the status shows a quarantine or a record of the member inside the
  cover of its confirmed Pod end. A failure that persists, such as a
  Node read the Operator is forbidden, refuses every request until it is
  fixed; the reconcile error and the Operator's log name it.

The token is kept while the member's Pod, claim and volume, the source and
the source's Pod stay the same, and replaced by a new one as soon as any of
them changes. An Operator restart or a change of leader ends the release's
exemption: the member is quarantined again, the offer is withdrawn, and a new
release publishes a new token.

**A former primary that lost its storage.** The member that
`status.lastResolvedPrimary` names may have acknowledged writes the source
lacks. That field moves only when every member answers, so it keeps naming a
primary that lost its storage. Such a member is offered under the same
conditions as any other, with `formerPrimary: true` in its offer
(ADR-0006, "Rebuilding a former primary whose storage was replaced"). In
practice:

- while it is unverified beside the new master, a write quarantine is in force
  (rule 2 of [the write quarantine](#the-write-quarantine)), and nothing is
  offered until that quarantine is released, for example by the
  [manual release](#manual-release), in which the administrator accepts that
  writes only the lost member acknowledged may be lost;
- its request must name the source as a third field,
  `<member>:<token>:<source>`, which states that the source's data becomes
  the member's data. Without that field the request is refused; with another
  member's name it is ignored. A third field on any other member's request is
  ignored;
- `lastResolvedPrimary` does not move until the rebuilt member answers as a
  slave and every member answers.

**An offer is not proof that the storage is empty.** The Operator can only
compare the claim and volume with what it saw holding the database. A
replacement claim bound to a volume the Operator never saw, such as a
pre-provisioned or retained volume from elsewhere that holds data, is still
offered. The administrator stays responsible for providing empty storage,
and the restore of an accepted request is not allowed to rely on the offer:
before anything is written, the Instance Manager has to refuse to restore
over a target that already holds a database, and the claim's and volume's
owner and the cluster UID have to be checked again.

**Requesting a rebuild.** Replace the member's claim first, outside the
Operator: check that nothing on the old claim is needed, then delete its claim
`data-<member>` and the member's Pod, in this order, with the commands below;
the StatefulSet creates an empty claim and a new Pod.

```sh
NS="<namespace>"
# Record the UID of the claim you checked.
CLAIM_UID="$(kubectl -n "$NS" get pvc data-<member> -o jsonpath='{.metadata.uid}')"
# ... check that nothing on this claim is needed ...
# Delete the claim only while it is still that claim. The API server enforces
# the UID in the delete request itself and refuses it with 409 Conflict if the
# claim now has another UID, so a claim that replaced it after the check is
# never deleted. Do not wait: the claim stays until its Pod is gone. Delete
# the Pod only after that. The StatefulSet then creates an empty claim and a
# new Pod. If the claim delete is refused, the Pod is not deleted.
if [ -n "${CLAIM_UID}" ]; then
  printf '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"%s"}}' "${CLAIM_UID}" |
    kubectl delete --raw "/api/v1/namespaces/${NS}/persistentvolumeclaims/data-<member>" -f - &&
    kubectl -n "$NS" delete pod <member> --timeout=5m
else
  echo "Could not read the UID of data-<member>; nothing was deleted" >&2
fi
```

`kubectl delete --raw` prints the API server's reply and does not wait.
A claim with a finalizer, such as the built-in `kubernetes.io/pvc-protection`
that holds a claim while a Pod uses it, therefore shows a `deletionTimestamp`
and stays `Terminating` until the Pod is deleted.

**The order matters, and the delete is permanent.** If the Pod is deleted
first, the StatefulSet recreates it on the old claim and the claim's deletion
hangs (the end-to-end test `test/e2e/member_rebuild_test.go` deletes the claim
first). With a `Delete` reclaim policy, as `local-path` has, deleting the claim
destroys the volume for good, and a former primary's volume may hold the only
copy of some writes. To save them first, export the volume as in
[retained-volume recovery](operations/retained-volume-recovery.md); that
export assumes no Pod holds the claim, so for a running member it applies only
after the member's Pod no longer mounts it. See also
[what deleting a cluster does to its data](operations/data-retention.md).

Then read the token and set it with the member's name:

```sh
kubectl -n "$NS" get cubridcluster <name> -o jsonpath='{range .status.memberRebuildOffers[*]}{.member} {.claimUID} {.source} {.token}{"\n"}{end}'
kubectl -n "$NS" annotate cubridcluster <name> database.cubrid.io/rebuild-member="<member>:<token>" --overwrite
# for an offer with formerPrimary: true, naming its source:
kubectl -n "$NS" annotate cubridcluster <name> database.cubrid.io/rebuild-member="<member>:<token>:<source>" --overwrite
```

The Operator acts on it in the next observation of the roles. It reads the
cluster from the API server, past its cache, and compares the annotation with
the **stored** offers:

- A value that is not `<member>:<token>` (or `<member>:<token>:<source>`
  for a former primary), a source that is not the offer's, a source on an
  offer without `formerPrimary`, a token that is not the stored
  offer's current token for the named member (including another member's
  token), or a token whose offer no longer binds this observation's member
  Pod, claim and volume, source and source Pod, is ignored, with one Warning Event
  `MemberRebuildIgnored` per value and reason.
- A request naming a member that cannot be rebuilt now (the reasons above,
  such as the current primary or a claim that held the database) is refused,
  with one Warning Event `MemberRebuildRefused` per value and reason that says
  why. A refused or ignored annotation is left in place.
- When the stored cluster cannot be read, or holds a newer offer than the one
  the observation decided from, nothing is accepted and the pass is retried
  after a second.
- On acceptance it records `status.memberRebuild`: the member, its Pod and
  claim UIDs and volume, the source and its Pod UID, the consumed `token`,
  `formerPrimary` when the request named the source, a new
  `operationID`, the `acceptedTime` and the `state` `Accepted`, and a Normal
  Event `MemberRebuildAccepted`. The operation ID is in the stored status
  before anything is restored on the member, and an Operator restart keeps
  the record. The restart also ends the release's exemption, so the
  quarantine that starts again withdraws the rebuild, or fails it if its
  restore was started (below). No offer is published while a rebuild is in
  progress.
- The next observation finds the token consumed in the stored status and
  removes the annotation. An annotation that names the token of
  `status.memberRebuild` or `status.lastMemberRebuild` again is removed and
  changes nothing.

**Interruptions between acceptance and the annotation's removal.** The
acceptance exists only once the status that records it is written:

- If that status write fails, or the Operator stops before it, nothing is
  accepted. `status.memberRebuild` stays empty, the offer and its token stay
  as they were, the annotation stays, and no `MemberRebuildAccepted` Event is
  recorded. The next observation decides on the same annotation again and,
  while the offer is unchanged, accepts it with a new operation ID; the
  operation ID of the unwritten acceptance was never stored, so nothing can
  run under it.
- If the status was written and the Operator stops before the annotation is
  removed, the next observation, in this or another Operator process, finds
  the token consumed in the stored `status.memberRebuild` and removes the
  annotation; the operation ID stays the stored one.
- If the removal itself fails, the annotation stays inert, because its token
  is consumed, and every later observation tries to remove it again.

An accepted rebuild is withdrawn when a write quarantine starts, while the
member is inside the cover of its old Pod's confirmed end (above), when the
member answers as a master, when its Pod, claim or volume, the source or the
source's Pod changes, or when the member could no longer be offered a
rebuild for any of the reasons above (for example its claim is seen holding
the database), or when it becomes the last resolved primary while its request
did not name the source. It then moves to
`status.lastMemberRebuild` with the state `Withdrawn` and a message, with a
Warning Event `MemberRebuildWithdrawn`, and a new token is published once the
member can be rebuilt again. An observation that sees no healthy primary
among the other members keeps it, unless a write quarantine is in force or
the member became the last resolved primary while its request did not name
the source. An observation whose Pods or claims could not be read, or whose
write quarantine step failed, also keeps it, unless the status shows a write
quarantine, or a record of the member inside the cover of its confirmed Pod
end: either withdraws it even then.

**The copy of an accepted rebuild.** The Operator copies the database from
the accepted `source` to the member, one step per observation, and records
the copy in `status.memberRebuild.copy`:

- Every step needs an observation in which the accepted source is the only
  active master among the other members and the member is neither the
  current primary nor answering as a master. The source is the one the
  request was accepted with; it is never chosen again.
- Nothing is started until the Instance Managers of the source and of the
  member both report the `rebuild-restore` capability (ADR-0013); the
  Operator's log says what it waits for.
- The backup runs on the source under the idempotency key
  `rebuild-backup-<operationID>` and is uploaded to
  `<prefix>/<clusterUID>/rebuild-<operationID>/<database>` in
  `spec.objectStorage`, never to the HA bootstrap's seed location. Its
  manifest carries the rebuild's operation ID and token.
- Immediately before the restore is started, the Operator checks again that
  no write quarantine is in the status, and reads the source's Pod and the
  member's claim from the API server: a Pod UID, claim UID or volume name
  that is not the accepted one means no restore call in that observation.
- The restore runs on the member under the key
  `rebuild-restore-<operationID>-<member>`, bound to the operation ID and
  token, with a Normal Event `MemberRebuildRestoreStarted`. The member's
  Instance Manager asks the source's Instance Manager whether it is the
  active master, and refuses a target that already holds a database.
- Every operation is recorded once started and only polled from then on. An
  Operator restart keeps the operation ID and the keys and polls the
  recorded operations. While no restore is recorded, the member is asked in
  every observation for a restore under the rebuild's key, so a restore
  started in passes whose status writes were lost is found and judged as
  below; with no copy recorded at all, it is judged from the acceptance on,
  which counts as a gap in the readings. While the member cannot be asked,
  the rebuild is neither copied nor withdrawn, and the reconcile error says
  so.
- The backups under `rebuild-<operationID>/` in object storage are not
  removed by the Operator, whatever the outcome; remove them by hand once
  they are not needed.

Until the restore is started, the rebuild can be withdrawn as above. A change
of master or more than 30 seconds without a reading that confirms the source
as the only master also withdraws it then: its backup may predate the change.
A backup that fails or is refused, or a restore the member refuses before
recording it, ends the rebuild `Failed`; nothing was restored then.

Once the restore is started, the rebuild is never withdrawn; its outcome is
decided first, by the same rule as a member seeded by the HA bootstrap
(#768):

- It is `Completed`, with a Normal Event `MemberRebuildCompleted`, only when
  the restore completed and the member answers as a slave that applies the
  source's log with no failed change and no page waiting, and whose copy
  and applier reached the end of the source's log read after the restore
  completed. A restore that completed does not by itself make the member
  healthy.
- It is `Failed`, with a Warning Event `MemberRebuildFailed` and a message,
  when a write quarantine is in the status, the member's claim or volume or
  the source's Pod changed, the restore failed or restored another backup,
  another member (or the member itself) reported itself master or the source
  reported itself a slave, or no reading confirmed the source as the only
  master for more than 30 seconds. An Operator that is unavailable for more
  than 30 seconds while a restore runs therefore fails the rebuild. Nothing
  is deleted. The member is held and stopped: the Operator asks its
  Instance Manager to stop, which also ends a restore still running, and
  what was restored on it is not trusted. The member's claim and volume are added to
  `status.formerDataClaims` and never offered for a rebuild again, so no
  later request makes the Instance Manager take over or remove what the
  failed restore left: a new request needs a new empty claim.
- It is `Withdrawn` when the member's Instance Manager refused the restore
  with `RebuildSourceUnconfirmed` or `RebuildSourceNotMaster` before
  restoredb: it asks the source before it touches the target, so nothing was
  restored, and the claim can be offered again. The same codes after
  restoredb, from the second question right before the member is started,
  end it `Failed`.

**The member stays held until it caught up.** The restored member joins HA
as a slave, so that its catch-up can be read, but its database keeps the
ownership marker of the restore: after a restart of its Pod or its
Instance Manager it is not started again, and the role answer reports it in
`status.instances[].unfinishedDatabase` (`WaitingForOperation`). Only when
the rebuild is judged caught up does the Operator release it
(`POST /v1/rebuild/release`, bound to the rebuild's operation ID and
token); the rebuild is `Completed` once the release succeeded. A new Pod of
the member before then ends the rebuild `Failed`, as its database stays
stopped. A restart of the containers of the same Pod also leaves the
database stopped; the rebuild then waits for a catch-up that does not come,
and is ended by a person replacing the member's Pod and claim as below.

**A failed rebuild is stopped and left for a person.** A member restored
across a change of master can lack acknowledged writes and still look
caught up (docs/poc/RESULTS.md, POC-57; ADR-0006). When a rebuild ends
`Failed` after its restore was started, the Operator asks the member to stop
(`POST /v1/shutdown`), which also ends a restore still running and admits
nothing that would start it again until the Pod is replaced. It asks again
in every observation while the member answers as a master or a slave, and
once for each new Pod of the member. `Degraded` is `True` with
`RebuildFailed` meanwhile. The member is never released, and its claim is
never offered again. A short window remains: the restore may start the
member between the failure and the stop. To recover, check that nothing on
the member's claim is needed, then delete the claim `data-<member>` and the
member's Pod, in that order and with the commands and the warning under
"Requesting a rebuild" earlier in this section, so that the StatefulSet creates
an empty one, wait for a new offer for the member, and request a new rebuild.
No offer is published while a write quarantine is in force: if one is, first
release it as described in [Manual release](#manual-release), after comparing
the remaining members' data as that section requires. `Degraded` is removed
once the member's data claim is no longer the one the failed rebuild restored
into, that is, once the claim is replaced. This does not mean the member has
been rebuilt: only `lastMemberRebuild` and the member's role show that. The stop is sent only while the
member's Pod and claim, read from the API server right before it, are the
ones the observation decided on, so a Pod or claim replaced since is never
stopped. A held member that CUBRID has meanwhile promoted is stopped as
well: that is an outage of writes until a person acts, not a promotion.

**The promotion window.** From the restored member's `heartbeat start` until
the Operator's verdict, the member runs as a slave that CUBRID can promote.
The Instance Manager's second question to the source finds a change of
master that lasts until the start, but not a change from the source to
another member and back during the copy. The Operator detects that change
from its own readings and stops the member, but a master failure inside
that window can promote a member that lacks acknowledged rows
(docs/poc/RESULTS.md, POC-57). The VM-lab storage-loss run (#118) has to
exercise this window.

An accepted request has no other way out: removing the annotation does not
cancel it.
Restrict `update`/`patch` on `cubridclusters` to administrators; the actor is
in the API audit log.

### The DBA password step in the Instance Manager's log

When `CUBRID_DBA_PASSWORD_FILE` names a file in the database container, the
Instance Manager sets that file's value as the DBA password of a database it
or the entrypoint has just created or restored. A new standalone database gets
it from `instance-manager apply-dba-password`, which the entrypoint runs before
each start of the server. The HA bootstrap member gets it right after its
`createdb`, before heartbeat starts; the slaves are seeded from a backup of
that database and so carry it (docs/poc/RESULTS.md, POC-61). A restored database gets it after `restoredb`,
before its restore is recorded and before the server or heartbeat starts.
Every later start of a standalone database restored from a backup only
checks the password (`instance-manager check-dba-password`) before the
entrypoint starts the server. An HA member's password is not checked when it
starts again; a changed value there is reported by `DBAPasswordRotationUnsupported`.
This is not an implicit `Matches` result: the live client-mode check runs only
on the ready primary, while no safe offline check of a stopped HA member has
been established: a standalone-mode login on a stopped HA slave wrote to its
data volume and active log even when the password was refused
([POC-65](poc/poc65/README.md); [#894](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/894)).

A database that already has a password is not changed: the Instance Manager
runs `csql -u dba -S <db> -c "SELECT 1"` on a pseudo-terminal, types the
requested password at csql's `Enter Password` prompt, and goes on only when
that login is accepted. A database whose password is another one, such as a
database restored from a backup of a database with another password, cannot
be given the requested one: CUBRID does not change a password without the old
one (POC-61, Q4). A slave seeded from its master's backup is never given a
password of its own; its password, the master's, is only checked.

No line carries the value, csql's output of the statement, or what csql
printed on the terminal:

| `event` | Level | Fields | What it means |
|---|---|---|---|
| `dba_password_applied` | info | | The password was set: csql printed no error, a `dba` login with the empty password is now refused, and a login with the value just set, typed on a terminal, is accepted |
| `dba_password_already_set` | info | | A `dba` login with the empty password was refused and a login with the requested password, typed on a terminal, was accepted, so nothing was changed (a restart after the step, or a restored database whose source had the requested password) |
| `dba_password_not_requested` | info | | `instance-manager apply-dba-password` ran without `CUBRID_DBA_PASSWORD_FILE` and changed nothing |
| `dba_password_failed` | error | `err` | The DBA password step failed: the file is missing, empty, holds a NUL, a carriage return, an inner line feed, another ASCII C0 control byte or DEL, or is longer than 31 bytes, CUBRID's own bound; csql reported an error; an empty-password login is still accepted; a login with the value just set is refused; the database has no password or another one than the requested one; or the login on a terminal did not prompt or failed for another reason. It is also the event of `instance-manager check-dba-password`, which the entrypoint runs before it starts a standalone database restored from a backup, and which checks and never sets; it exits 3 when the password is not the requested one and 1 when it could not tell. The entrypoint then logs `could not set the requested DBA password`, `the DBA password of '<db>' is not the requested one`, or `the DBA password of '<db>' could not be checked (exit N, see dba_password_failed)`, does not start the server, and the container ends and is started again |
| `dba_password_checked` | info when the answer differs from the last one, debug otherwise | `state`, `reason` | The Operator asked the member of a standalone cluster, or a member of an HA cluster (the resolved primary or a ready slave), `GET /v1/dba-password` whether the file's value is the running database's DBA password. `state` is `Matches` (a `dba` login with it, typed on a terminal in client mode, was accepted), `Differs` (refused for its password) or `Unknown` with `reason` (no file is set, the file cannot be used, the server is not running, an HA member is reported by heartbeat neither as the master with its server `registered_and_active` nor as a slave with its server `registered_and_standby`, the member is stopping or restoring, another check is running, the login did not prompt or failed for another reason, or the 20-second bound passed). The login runs `SELECT 1` and changes nothing |

On the HA bootstrap member the same failures end the bootstrap operation
`Failed` with that reason, heartbeat is not started, and the next attempt
creates the database again.

On a restore the same failures end the restore operation `Failed` with that
reason, nothing is started, and the restored database and its registration
are removed, as after a failed `restoredb` (ADR-0008). A failure reason that
says `the database's DBA password is not the requested one` will not go away
by retrying: restore a backup whose source had the requested password, or no
password, or request the source's password. An unusable password file fails
the restore before anything is downloaded.

### Runbook: a slave whose copy of the master's log does not grow

`ReplicationHealthy=False` with `LogCopyStalled` names the slaves whose copy
of the master's log has not grown for 60 seconds while pages of it waited to
be copied. The Operator only reports this and changes nothing. Such a slave
lacks every change the master committed since its copy stopped, and CUBRID
may still promote it if the master fails (ADR-0005), so act before relying
on it. A `CubridBackup` does not choose it as its standby once its copy has
not grown for that window (#291, ADR-0007); a backup whose target was
already recorded keeps it, and is still started there.

1. Confirm it on the slave. In its database container, run
   `cubrid applyinfo -L $CUBRID_DATABASES/<db>_<master> -a -v <db>` twice, a
   minute apart: the `EOF LSA` under "Copied Active Info" stays the same, and
   `Final LSA` equals it. On the master, `cubrid applyinfo -r localhost <db>`
   shows an `EOF LSA` on a later page. `cubrid heartbeat status` on the slave
   still lists its `Copylogdb` and `Applylogdb` as `registered`.
2. **Do not restart `copylogdb` or `applylogdb` with the generic
   `cubrid heartbeat ... stop/start` commands.** The historical POC-41
   observed copier recovery after a restart in one test setup, but it did
   not establish a safe command for this Operator's database container.
   In POC-67 ([#985](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/985)),
   a login shell reset `CUBRID_DATABASES`; `stop` reported success without
   stopping the processes, and `start` created **second** copier/applier
   processes using a path outside the expected data mount. That slave
   silently lacked 34 rows committed on the master. Neither the exact
   non-login-shell procedure nor safe in-place recovery has been verified.
   Do not substitute manual signals or delete logs/PVCs as a workaround.
3. **Preserve data and verify a recovery decision before reusing the
   slave.** Record `cubrid heartbeat status`, the master/slave
   `cubrid applyinfo` readings and the actual mounted log paths, keeping
   the original PVC/logs and failed SQL evidence. Compare primary keys and
   row values with direct SQL on the master and each reachable member.
   `ReplicationHealthy=True`, `AppliersProgressing`, decreasing lag
   or a successful process command is **not proof** that acknowledged
   rows converged. If archives needed by the copier are already removed,
   restarting cannot recreate them. Consult [ADR-0006](./adr/0006-node-join-rebuild.md)
   and the [retained-volume recovery guide](./operations/retained-volume-recovery.md)
   for the documented limits and a maintainer-reviewed, explicitly
   authorized rejoin or replacement-storage rebuild decision. These are
   **not automatic repairs**; do not overwrite potentially diverged data
   or release write quarantine without the existing safety checks.

The original POC-41 observed the stall after TCP port 1523 was blocked
between master and slaves for 90–110 seconds, in one lab and one engine
build. Its recovery steps remain *historical observations*, not currently
verified operating instructions. POC-67 additionally showed that a copier
can miss required archives during a prolonged stall and that changing
the shell environment can create duplicate processes. The safe command
form is under investigation in #985. Until it is independently verified,
collect evidence and use the reviewed recovery decision path rather than
attempting an in-place copier/applier restart.

After a network partition in which the cut member outranks the active master,
CUBRID can leave that member as heartbeat master with its server
`registered_and_to_be_active` for as long as observed (at least 25 minutes on
the VM lab). `Ready` is `False` with the write quarantine's reason, and
`PrimaryResolved` and `HAReady` are `False` (`AmbiguousPrimaryObservation`).
`ReplicationHealthy` may stay `True`, because the stuck copier belongs to the
heartbeat master, so `LogCopyStalled` does not fire. The supported cause is a
half-open `copylogdb` connection (#716), observed with the kernel's default
TCP keepalive. Member Pods now set a keepalive that ends such a connection
after about one minute ([compatibility](compatibility.md#tcp-keepalive-of-member-pods-982),
#982), but a member Pod created by an older build keeps the kernel default
until it is replaced. Before any [manual release](#manual-release), compare
the members' data: the Operator never picks a winner.

## Metrics

Metrics describe what was observed. They do not decide by themselves whether
a cluster is healthy; the Conditions do. All are gauges unless a row says
otherwise.

| Metric | Labels | Value |
|---|---|---|
| `cubrid_cluster_ready` | `namespace`, `cluster` | 1 when `Ready` is `True`, else 0; no sample without the Condition |
| `cubrid_cluster_instances` | `namespace`, `cluster` | members the cluster should have (`spec.topology.promotableMembers`) |
| `cubrid_cluster_instances_ready` | `namespace`, `cluster` | members whose Pods are ready, as the StatefulSet counts them (see below) |
| `cubrid_cluster_ha_ready` | `namespace`, `cluster` | 1 or 0 |
| `cubrid_cluster_primary_resolved` | `namespace`, `cluster` | 1 or 0 |
| `cubrid_cluster_routing_ready` | `namespace`, `cluster` | 1 or 0 |
| `cubrid_cluster_replication_healthy` | `namespace`, `cluster` | 1 or 0; no sample while the Condition is `Unknown` |
| `cubrid_cluster_last_observation_timestamp_seconds` | `namespace`, `cluster` | time of the last finished observation |
| `cubrid_instance_ready` | `namespace`, `cluster`, `member` | 1 or 0 |
| `cubrid_instance_role` | `namespace`, `cluster`, `member`, `role` | 1 for the member's role, 0 for the others; `role` is `master`, `slave`, `replica` or `unknown`; no sample for the member of a standalone cluster, which has no HA role |
| `cubrid_instance_replication_observation_available` | `namespace`, `cluster`, `member` | for a slave: 1 while the status holds a reading of its applier (`instances[].replication`), else 0; no sample for a member that is no slave |
| `cubrid_instance_replication_delayed_pages` | `namespace`, `cluster`, `member` | copied log pages not applied yet; no sample without a reading |
| `cubrid_instance_replication_stalled` | `namespace`, `cluster`, `member` | 1 while `stalledSince` is set, 0 while it is not; no sample without a reading |
| `cubrid_instance_last_observation_timestamp_seconds` | `namespace`, `cluster`, `member` | time of the member's last answer; no sample for a member that never answered, nor for the member of a standalone cluster, which is not observed periodically |

Every metric is taken from the cluster when its status was written, so a
metric and the Condition or status field it mirrors come from the same
observation; a status write that fails changes no metric. This holds for every
reconcile that writes the status, also one that ends at a failed write of a
child object or while a recovery bootstrap runs: `cubrid_cluster_ready` is 1
when the stored `Ready` is `True`, else 0, and has no sample without the
Condition. `cubrid_cluster_instances_ready` is not in the status; it is the
count of ready Pods the StatefulSet reported to the reconcile that wrote the
status. A reconcile that wrote the status without reading the StatefulSet,
because a write of a child object failed first, removes the sample instead of
keeping an earlier count; it is absent until a reconcile reads the
StatefulSet, also after an Operator restart. A reading of an applier that could
not be renewed stays in the status, and so in the metrics, for a bounded time
before it is dropped. A Condition that the status does not carry has no
sample; `cubrid_cluster_ha_ready`, `cubrid_cluster_primary_resolved` and
`cubrid_cluster_routing_ready` are 0 while their Condition is `False` or
`Unknown`.

- A value that is not available has no sample. It is never exported as 0.
- Labels are few and bounded. An operation ID, a request ID, a Pod UID, an
  image digest, a command and an error text are never labels.
- The series of a cluster are removed when the cluster is deleted, and the
  series of a member when it is no longer in the status.
- Gauges are set again from the first reconcile after an Operator restart
  that writes the status; `cubrid_cluster_instances_ready` from the first one
  that also reads the StatefulSet.
  Counters, when one is added, start from zero then; none is defined yet.
- There is no `replication_lag_seconds`: `cubrid applyinfo` gave no delay in
  time in the experiment POC-20. The tested values are the waiting pages, the
  applied changes and the stall.
- Metrics for failovers, backups and restores are added with the features
  that give them a meaning, not before.
- What controller-runtime already exports for reconciles, work queues and
  the Go runtime is not repeated.

## Not in scope

An OpenTelemetry SDK, tracing, installing Prometheus or Grafana, a central
log store, a metrics endpoint on each Instance Manager, and SQL performance
monitoring. The structured stdout logs and the Prometheus metrics above are
what a collector can pick up later without a change here.

## Where each part is implemented

| Part | Issue |
|---|---|
| This contract, Conditions checked against the scenarios | [#92](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/92) |
| Freshness in the status | [#370](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/370) |
| Instance Manager logs | [#250](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/250) |
| Operator transition logs and Events | [#251](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/251) |
| CUBRID's own log files | [#252](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/252) |
| Metrics | [#253](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/253) |
| Evidence of the scenarios on one timeline | [#254](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/254) |
| Alert and dashboard examples ([monitoring.md](monitoring.md)) | [#255](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/255) |
