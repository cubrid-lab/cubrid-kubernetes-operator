# ADR-0005: Failover and split-brain responsibility

## Status

Accepted (POC-gated) for the original responsibility split — tracked in #5.
**Section 8, the write-path quarantine policy, is accepted for v0.1** as
decided by the maintainers in PR #793 (2026-11-12 and 2026-11-13 UTC):
the out-of-service taint counts as an external fence while it is present,
and a fenced member's return to service is a manual maintenance step with a
durable write barrier. Accepting the policy is not evidence that it works:
[ROADMAP.md](../../ROADMAP.md) owns implementation and validation status.
Before a release claims managed write isolation, #115 must provide real-fault
SQL evidence for the managed paths, including new and existing sessions;
Kubernetes enforcement records alone do not establish that qualification.
**Rule 2 of section 8 names every unverified member, whatever its rank,** as
decided by the maintainer for v0.1 on 2026-12-08 UTC (#115, #126). Before
that decision it named only a member that outranks the active master or is
the last resolved primary. That acceptance, too, is not evidence that the rule
works; its acceptance criteria are in section 8.

## Context

Failover and split-brain handling is the highest-risk area of the
operator. The boundary between CUBRID native HA and the operator must be
explicit, and ambiguous states must be surfaced, never guessed. CUBRID
heartbeat owns native role transitions, **but it does not guarantee prevention
of two writable masters under network partition**: POC-6 reproduced that
state with divergent writes, and POC-50/52 investigated additional native
HA failure cases (#702/#703). Those Docker observations do not by themselves
prove two writable masters were exposed through the Operator-managed RW Broker
in Kubernetes; that path needs separate evidence (#115).

The managed-path records so far show the hazard in a sequential form. In
Kind runs with the Operator and Brokers (POC-51, and the 2026-11-08 record on
#702) and in five VM-lab runs that cut off a member ranked above the master
(2026-11-17 and 2026-11-18 UTC, #115; traced on #702 on 2026-11-18), the
observed row histories and role sweeps are consistent with sequential
acknowledgements: no overlapping writable servers were observed in the 959
sampled role sweeps, but the member that served each write was not recorded.
What the runs did verify is that 13 to 73 acknowledged writes per run, the
old master's last ones, were missing after the heal: they never reached the
member CUBRID made master. Docker trials with clients inside each member and
no Broker (POC-50, also POC-52 and POC-58) remain the only records of two
servers acknowledging writes at once. Later VM-lab runs on a development
build (2026-12-02 and 2026-12-03 UTC, #982) did see two active servers
during such a cut, after the quarantine had closed the managed path
(section 8). These are observations of one engine series
in small numbers of runs, not a general statement of CUBRID behavior.

## Constraints

Grounded in CUBRID 11.4 + prior ADRs:

- Master is runtime-decided by CUBRID heartbeat; on failure the
  highest-priority slave in `ha_node_list` is promoted. **Failover is
  automatic; failback is not.** POC-53 (#355; Docker, 11.4.6, a few trials
  per condition, not a CUBRID guarantee and not reproduced on Kind or the
  VM lab) qualifies that rule in three ways:
  - **A stopping master holds failover back until its stop ends.** During
    `cubrid heartbeat stop` the master goes on telling its peers that it is
    master, and no slave fails over until the stop has finished. A stop
    took 2.1 s in every graceful trial with a responsive server. With a
    frozen server it took 61.5 to 61.7 s, the 60 s that heartbeat waits by
    default for a process that does not deregister
    (`ha_max_process_dereg_confirm` times
    `ha_process_dereg_confirm_interval_in_msecs`) before it kills it.
  - **"Highest-priority slave" includes a member that has just returned.**
    In 2 frozen-server trials, a higher-priority slave whose heartbeat had
    been stopped returned while the master was still stopping. It took the
    master role, and the only member that had stayed up remained a slave.
    The CI run of #355 ended in the same shape. The returned member's
    server was not observed in that run.
  - **Promoted is not writable.** A member that `cubrid heartbeat status`
    reports as `master` accepts writes only once its server is
    `registered_and_active`. In POC-53 the server went active in the same
    millisecond as an applier on it reported `done`. That is the observed
    promotion condition, not proof that the member holds every acknowledged
    write: in a VM-lab run on 2026-12-02 (section 8), a member that had
    just become active lacked 63 acknowledged writes, which a read 71 s
    later found on it. A member stayed `master` with its server
    `registered_and_to_be_active` for about 31 s and 60 s in two trials
    without a frozen server, and for over three minutes in the two with
    one. Members in that state refused every write tried on them (`-581`).
    The Operator already reads that state as no active master: the active
    master of section 8 requires `registered_and_active`, and a `master`
    whose server is not active is not authoritative under section 3
    (`MasterNotYetActive` in `roleprober.go`). A failover ends with a
    committed write, not with a heartbeat role.

  None of the three asks the Operator to act: promoting a member, stopping
  a server or forcing its mode would break section 6.
- ADR-0001: `currentPrimary` nullable; `instances[].role`
  master|slave|replica|unknown; `PrimaryResolved`; the operator must
  never report two masters as a healthy steady state.
- ADR-0002: RW brokers seek the master natively; `-rw` never selects a
  `role=master` pod; do not claim write safety during ambiguity.
- ADR-0003: per-pod Instance Manager `/v1/role` + `/v1/ha/status`;
  `unknown` is non-authoritative; operator has no in-memory state.
- Kubernetes reachability is **not** database liveness; an unreachable
  manager means "operator lacks evidence", not "node is down".

## Decision

```mermaid
sequenceDiagram
    participant M as Member managers
    participant A as Kubernetes API
    participant C as Controller
    participant B as RW Broker tier
    C->>M: Ask for roles
    M-->>C: Return available observations
    C->>A: Read member Pod identities
    opt New quarantine triggered
    C->>B: Request zero replicas
    C->>A: Check RW Pods and endpoints for enforcement
    C->>A: Write quarantine to status
    end
    Note over C,B: A quarantine already in status is enforced before other reconciliation
```

> For v1alpha1 the operator is a **conservative HA observer and
> Kubernetes reconciler, not a database failover authority.** It never
> creates, chooses, or fences a primary automatically during ambiguous
> evidence; it delegates role transitions to CUBRID native HA and reports
> unresolved or conflicting observations. The accepted design **requires**
> managed write-path quarantine under the policy of section 8, with
> real-fault SQL validation under #115. Split-brain and unverified old-primary
> states require manual investigation rather than guessed role changes.

### 1. Responsibility split

**CUBRID native HA owns:** master/slave election; automatic failover;
promotion priority (`ha_node_list`); heartbeat processing and native
conflict resolution where possible; replication state and catch-up. Native
heartbeat is **not** a quorum/fencing guarantee against split brain.

**The operator owns:** rendering HA topology/config and stable
identities; observing roles via `/v1/role` (as implemented, the operator
does not call `/v1/ha/status`); aggregating
`status`/Conditions/Events/metrics; reconciling Kubernetes/broker
resources around observed HA state; detecting unresolved/incomplete/
conflicting primaries; managed write-path quarantine in the
states section 8 names; failed-instance recovery,
old-primary verification, rejoin,
rebuild, and manual failback; planned lifecycle shutdown via
`/v1/shutdown`.

**The operator does NOT own:** choosing/promoting/demoting a master;
auto-failback; resolving split-brain by guessing; treating Kubernetes
reachability as database liveness.

### 2. Fencing posture (v1alpha1)

```text
CUBRID owns native failover.
Operator does NOT perform automatic emergency DB fencing.
Operator may perform planned lifecycle fencing via /v1/shutdown.
Operator reports ambiguous primary and quarantines the managed RW path in the states below.
Manual intervention is required for confirmed/suspected split-brain.
```

- **Planned lifecycle fencing only** — `/v1/shutdown` against a known,
  reachable target as part of a declared lifecycle transition
  (delete/update/scale-down/recovery). Failure → `FencingRequired=True`
  / `FencingFailed`.
- **Write-path quarantine** — in the states section 8 names (two active
  masters, or one active master while any other member is unverified,
  whatever its rank), scale the RW Brokers to zero and set `RoutingReady=False`.
  An incomplete or ambiguous observation outside those states is reported,
  not quarantined. This is **not** DB fencing; it stops writes through the
  managed path without picking a winner. The
  [controller](../../internal/controller/quarantine.go) enforces a persisted
  quarantine before other reconciliation, including after its own restart,
  and records `enforcedTime` only once no read-write Broker Pod exists and
  the `-rw` EndpointSlices are empty. Historical S03 Kind observations cited
  in #113 recorded writes acknowledged through `-rw` while quarantine was
  reported without enforcement; a `RoutingReady=False` Condition alone
  therefore does not prove managed SQL isolation. The operator does not call
  `/v1/shutdown`; a Pod's preStop hook stops its member, and no step sets
  `FencingRequired`.
- **Manual break-glass** — the operator surfaces enough status/Events for
  an admin to fence manually; automatic execution is out of v1alpha1
  scope.

**Rejected as automatic split-brain resolution in v1alpha1** (all of them
applied to database members; the quarantine's scaling of the read-write
Brokers is not among them): pod delete, scale-down, node cordon/drain, NetworkPolicy isolation, `/v1/shutdown`
against a *suspected* stale master, or stopping the lower-priority/older
primary. All require evidence stronger than is reliably obtainable during
a partition; stopping the wrong side turns a recoverable outage into data
loss.

A reserved field `spec.highAvailability.fencingPolicy`
(`Disabled | Manual | Automatic`, default `Manual`) lets future active
fencing be enabled without a breaking change. In v1alpha1 only `Disabled`
and `Manual` are honored; **`Automatic` is rejected by validation** (it
must never silently become destructive behavior after an upgrade). It is
enabled only by a future active-fencing ADR with an explicit gate.

### 3. Primary detection algorithm

Each reconcile builds a **fresh** snapshot by polling every promotable
member's `/v1/role` (bounded timeout; as implemented `/v1/ha/status` is
not polled, and a conflict is one inside the `/v1/role` answer), recording
`observed`, `managerReachable`, `role`, `roleAuthoritative`,
`lastObservationTime`, `reason`.

```text
manager unreachable        → role=unknown, authoritative=false
/v1/role = unknown         → role=unknown, authoritative=false
role vs ha/status conflict → role=unknown, authoritative=false (ConflictingLocalHAStatus)
observation older than TTL (15s) → role=unknown, authoritative=false
```

Cluster classification → `PrimaryResolved`:

| Observation | currentPrimary | PrimaryResolved reason | Routing |
|---|---|---|---|
| exactly one authoritative master, all others authoritative non-master | set | `SinglePrimaryObserved` (True) | RW may be ready |
| all observed authoritative, zero masters | unset | `NoPrimaryObserved` | RW not ready |
| >1 authoritative master | unset | `MultiplePrimariesObserved` | RW quarantined (section 8, rule 1) |
| any member's Instance Manager refused the cluster's token (401/403); the member is no evidence, as an unreachable one | unset | `InstanceManagerTokenRefused` | as `PrimaryObservationIncomplete` |
| any member unknown/unreachable/stale | unset | `PrimaryObservationIncomplete` | RW quarantined only in the states of section 8, else reported |
| conflicting role vs ha/status | unset | `AmbiguousPrimaryObservation` | RW quarantined only in the states of section 8 (two masters that see each other are rule 1), else reported |

**Safety rule (v1alpha1):** `PrimaryResolved=True` only when **all**
promotable members have fresh authoritative observations and exactly one
reports master. It is computed **only from the current reconcile's
bounded-skew poll snapshot** — never from persisted
`status.currentPrimary` or a prior observation. Looser availability later
goes behind a separately named condition (e.g. `PrimaryCandidateObserved`),
never by weakening `PrimaryResolved`.

### 4. Per-scenario behavior

**Policy scenarios, not an implementation/validation report.** Any row that
says “quarantine”, “drop RW readiness”, “manual intervention” or
`FencingRequired` describes the intended behavior or an operator action still
to be qualified. `RoutingReady=False` alone does **not** remove managed RW
endpoints, close existing sessions, or fence the database; only a write
quarantine of section 8 stops the RW Brokers.
Unknown observations are not proof that CUBRID has elected an unsafe master;
a policy choice must balance safe native failover against write exposure.
Use #113/#115 for implementation and SQL evidence, and #702/#703 for native
HA findings.

| Scenario | Promotion decided by | `-rw` | Stale master identified | Stale writes minimized | Fencing / surfacing |
|---|---|---|---|---|---|
| Master reachable, slave isolated | CUBRID (heartbeat promoted the isolated slave in the runs of section 8) | RW brokers seek master natively | isolated slave is `unknown` to the Operator; it may have promoted itself and become a second active server (section 8) | `PrimaryObservationIncomplete`; RW quarantine (section 8, rule 2) once the isolated slave is unverified beside the one active master, whatever its rank; rule 1 if it becomes a second active master | no auto-fence; `Degraded / InstanceObservationIncomplete` |
| Master isolated, slave reachable | CUBRID promotes per `ha_node_list` | RW brokers stayed on the isolated old master in POC-40 | old master stale only once it returns as master or two masters seen | `HAReady=False`, `PrimaryObservationIncomplete` until verified; RW quarantine once another member is an active master while the old master stays unverified, or two active masters are seen (section 8) | no auto-fence while unreachable; if it returns as master → `FencingRequired / ManualInterventionRequired` |
| Operator partitioned/restarted | CUBRID continues | existing brokers continue | operator can't ID while partitioned; rebuilds from fresh observations | nothing worsens (no in-memory promotion/fencing); a recorded quarantine stays in force (section 8) | no fencing without evidence |
| Kubernetes node partition | CUBRID (not Node condition) | RW brokers | NodeNotReady/PodUnknown ≠ DB death | affected members `unknown`; RW quarantine while one of them is unverified beside one active master, whatever its rank (section 8) | no pod delete/evict; `KubernetesNodePartitionSuspected`; `FencingRequired` only if conflicting masters |
| Broker sees old master, operator sees new | CUBRID decided | never selects DB pod directly | compare broker-observed target vs operator primary | `RoutingReady=False / BrokerPrimaryMismatch`; drop RW readiness | no DB fence from mismatch alone; manual if persists |

### 5. Conditions and reasons

`reason` strings are **open-ended** (not CRD enums) so status can evolve
without breaking. Key set (the target set of this decision; as implemented,
`PrimaryResolved` carries the reasons below, `HAReady` carries
`HealthyReplication`, the reason of `PrimaryResolved`, `HADisabled` or
`RoleDiscoveryDisabled`, `RoutingReady` the reasons listed in
[docs/observability.md](../observability.md#conditions), and nothing sets
`Degraded`, `FencingRequired` or `FailingOver`):

- **PrimaryResolved**: `SinglePrimaryObserved` (True) /
  `NoPrimaryObserved` / `MultiplePrimariesObserved` /
  `PrimaryObservationIncomplete` / `AmbiguousPrimaryObservation` /
  `InstanceManagerTokenRefused`.
- **HAReady**: `HealthyReplication` / `NativeFailoverInProgress` /
  `PrimaryUnresolved` / `AmbiguousPrimary` / `ReplicationDegraded` /
  `ObservationIncomplete` (Unknown).
- **RoutingReady**: `BrokersReady` (True) / `PrimaryUnresolved` /
  `WriteQuarantinedMultipleMasters` /
  `WriteQuarantinedMemberUnverified` /
  `WriteQuarantinedMasterChanged` / `BrokerPrimaryMismatch` /
  `BrokersNotReady` / `ConfigReconcilePending` (the three
  `WriteQuarantined*` reasons are defined in section 8).
- **Degraded**: `ClusterHealthy` (False) / `NativeFailoverInProgress` /
  `ObservationIncomplete` / `AmbiguousPrimary` / `BrokerPrimaryMismatch`
  / `ManualInterventionRequired` / `FencingFailed`.
- **FencingRequired** (even with automatic fencing disabled):
  `NoFencingRequired` (False) / `MultiplePrimariesObserved` /
  `OldPrimaryStateUnverified` / `ManualInterventionRequired` /
  `FencingFailed` / `FencingStatusUnknown` (Unknown).
- **FailingOver** (maps to the DESIGN §12 state machine):
  `PrimaryUnavailable` / `AwaitNativeHATransition` / `CandidateObserved`
  / `OldPrimaryStateVerificationPending` / `FailoverComplete` (False).

### 6. Hard NEVER rules

The operator must never: promote a node; pick a primary by
ordinal/priority/recency/readiness/Node condition; report
`PrimaryResolved=True` with >1 master or any unknown/unreachable member;
set `currentPrimary` on ambiguous/incomplete evidence; mark
`RoutingReady=True` while `PrimaryResolved=False`; claim write safety
during multi/incomplete/mismatch; delete/scale/cordon/drain/isolate/
`/v1/shutdown` a member as emergency fencing on a single unreachable
manager; treat `unknown` as a negative role assertion; auto-failback;
rejoin an old primary before authoritative verification + divergent-data
handling; depend on in-memory failover state; use `role=master` Service
selectors for the write endpoint.

### 7. Operator-partition safety

CUBRID keeps serving and failing over without the operator; brokers keep
their config; the operator performs no master election or automatic emergency
fencing. **This limits Operator-induced role decisions but does not prevent
native split brain** during a partition. After restart it rebuilds
from Kubernetes objects + persisted status + fresh observations; incomplete
data → incomplete/ambiguous status, never action on stale memory. Worst
case is reduced availability, not operator-induced split-brain.

### 8. Write-path quarantine policy (#113)

**Evidence the policy rests on.** All of it comes from one engine series
(11.4: build 11.4.6 in Docker and on the VM lab, the `cubrid/cubrid:11.4`
tag on Kind), from small trial counts, and none of it is a CUBRID guarantee.
The records are in `docs/poc/RESULTS.md`.

- **In Docker, two active servers appeared when a member was cut off from
  its peers, whatever its rank.**
  - When the cut-off member ranked above the active master, it promoted
    itself, and both acknowledged writes in 4 of 26 trials, for up to
    40.6 s (POC-50).
  - When the cut-off member was the master, ranked below the one that took
    over, it stayed an active server beside the new master for 36 to 38 s
    (POC-58, its `full-h1` trials).
  - With the highest-ranked member as master and a lower one cut off, no
    second server accepted a write in 85 trials, including a 600 s hold
    (POC-50).
- **On the VM lab, with the Operator and Brokers, no two active servers
  were seen in the five runs of 2026-11-17 and 2026-11-18 UTC.** A member
  ranked above the master was cut off in those five runs (#115; traced on
  #702 on 2026-11-18). The later runs below did see two.
  - It became heartbeat master during the cut, but its server stayed
    `registered_and_to_be_active`. No sweep of 959 saw more than one
    active server.
  - In the two runs with server logs, its server was never active from the
    master move to the end of observation. The other three runs did not
    observe its server from the master move to the first sweep (63 to
    81 s, apart from one check just before the cut) or from the last sweep
    in the cut to the heal (48 to 51 s).
- **On the VM lab, on a later development build, two active servers were
  seen while a member ranked above the master was cut off.** The lab ran
  the installed Operator built from main `e15d0682` with engine
  11.4.7.1995, on the shipped keepalive settings, with a 30 s quarantine
  limit and a cut of about 2 minutes, in six single-cut runs on 2026-12-02
  and 2026-12-03 UTC (#982; a run that cut twice, on #115, is counted
  separately and not here).
  - In 3 of the 6 runs the cut-off member's server became
    `registered_and_active` while the master's server was too, 63 to 67 s
    after the cut was issued: in 22 of 54 role sweeps of one run, in
    21 of 33 of another, and in the third first seen at 14:53:59 UTC on
    2026-12-02. The other three runs saw none. Why it happened in some
    runs and not in others is not known.
  - In those three runs the quarantine had closed the managed `-rw` path
    before the second active server appeared (about 40 s before, in the
    two runs where it was measured), and the harness's own clients had no
    write acknowledged from the path being seen closed until the release or
    the end of the run.
    Writes through any other path were not observed, and no record ties a
    write to the server that acknowledged it (#1177), so that no
    acknowledged write landed on either side during those intervals is
    not shown.
  - At the heal the cut-off member's server was already active in those
    three runs.
  - In runs without two active servers, acknowledged writes were still
    missing from the cut-off member that became master. In one run that
    ended without a manual release, in `WriteQuarantinedMasterChanged`, 14
    acknowledged writes that the other two members held were missing from
    the final master at the last read, and whether they would have
    arrived later is not shown. In one run with a release, 14 were missing
    before the release and present at the next read. In another, on
    2026-12-02, the release accepted 63 as lost, but they arrived later.
    At 14:43:07 UTC the cut-off member had been `registered_and_active`
    since 14:43:05 and lacked those 63 acknowledged writes. At 14:44:18
    every member held them, with no Pod change, and the final check found
    none missing. The record on #982 corrects the earlier report of a loss.
    How they reached it, by CUBRID's own log copy and apply resuming, is an
    inference that no engine log shows.
  - These are development-build rehearsals on one lab, not
    release-candidate evidence, and they do not change any rule below.
- **On the VM lab, a cut-off member ranked below the master became a second
  active server.** The installed candidate of source `e16492a2` (engine
  image `cubrid/cubrid:11.4`), a cut of one such slave from both other
  members and the manager Pod (not from the Brokers), held for the 2-minute
  `partition_duration`. The slave cut in these runs was ranked second of
  three; the lowest-ranked member was not cut:
  - In 2 of 3 control runs on 2026-12-07 UTC and 2 of 3 diagnostic runs on
    2026-12-08 UTC (#126), the cut-off slave became heartbeat master and its
    server `registered_and_active` while the master stayed active. In the
    other two it stayed `registered_and_to_be_active` until the cut ended.
  - In the diagnostic runs, the cut-off member's server became active after
    both its log copy processes (`copylogdb`) had marked their peers `dead`.
    The Pod keepalive the Operator sets ends an idle connection to a silent peer after about 60 s
    (#982), and both processes did so at 61 s in the two runs that saw a
    second active server. In the third, the connection from the master had
    unacknowledged data from the start of the cut, so TCP retransmission
    applied instead of keepalive, and that process marked its peer `dead`
    only after the cut. This explanation rests on one such run. A longer cut,
    or a cut under a heavier write load, was not tested, so that run does not
    show that such a member stays inactive.
  - That keepalive was added with #1144 on 2026-11-26 so that a server does
    not stay `to-be-active` after a heal. The same control case on
    2026-11-17, before it, started no quarantine. That the setting is what
    lets the cut-off server become active during a cut fits these records
    but is not proven: no engine log was kept in that run.
  - The manager Pod was cut from the member too. In the two diagnostic runs
    with a second active server, rule 1 started a quarantine within 2 s of
    the drop rules being removed.
  - Writes through the read-write Brokers continued while both servers were
    active. The data checks of the three diagnostic runs found no
    acknowledged write missing from the final master and no diverged row.
    Which server served each write is not recorded (#1177), and in those runs
    the Brokers could still reach the master.
- **With the read-write Brokers also cut off from the master, they
  acknowledged writes through the cut-off lower-ranked member.** Three
  diagnostic VM-lab runs on 2026-12-08 UTC (#126), with the same member cut
  and rules in the run cluster's read-write Broker Pods dropping traffic to
  and from the master:
  - In the two runs in which the cut-off member's server became active, 80 and
    78 writes acknowledged during the cut were on that member and not on the
    master when both were read while still separated, and the Brokers' status
    showed connections to it. The first came 61 and 62 s after the cut. The
    other slave could not be read during the cut.
  - No quarantine started while the cut held; rule 1 started one when the cut
    was removed.
  - Afterwards the master and the cut-off member held every acknowledged
    write. The other slave lacked 114 and 111 of them at the last read and the
    cluster was not healthy. Whether they would have arrived later is not
    known.
  - In the third run the member's server did not become active, and no write
    was found acknowledged through it.
  - The Broker cut was injected in the Broker Pods; it was not a real node or
    zone partition.
- **Writes acknowledged on one side during a cut were lost when it
  healed.** Where both sides took writes, one side's acknowledged writes
  were missing from the final master:
  - In Kind runs with the Operator and Brokers (data on #702, 2026-11-08),
    the higher-ranked member was cut off. It was master again after the
    heal in 19 of 19 trials, and the writes the lower member had
    acknowledged through `-rw` during the cut were not on it. Within each
    trial the two members' acknowledgement spans did not overlap.
  - In the five VM-lab runs above, only the old master took writes. Every
    write it acknowledged from about 2 s after the cut was issued until the
    quarantine closed the path, 6 to 17 s after the cut was issued, reached
    it and the other slave but never the cut-off member: 13 to 73 writes
    per run. CUBRID left the cut-off member as heartbeat master after the
    heal in all five runs, and in one it became the active master while
    lacking all 73. No row was found only on the cut-off member. That
    writes went to one master at a time is inferred from the rows, the role
    sweeps and the times; no Broker or CAS record ties a write to a
    server.
  - In POC-52, 922 acknowledged writes in 23 of 78 trials were not on the
    final master.
  - In POC-58's control trials, the higher-ranked member was cut off and
    took over. The old master's own client went on writing, and 44 of
    those writes per trial were missing from the final master. The trials
    in which the old master took no write after the cut lost none.
- **A cut-off master that no other member replaced** stayed the only server
  accepting writes. In POC-40 on the VM lab, blocking would have refused up
  to 948 s of writes. All of them were kept, though for a while only on that
  member, and the slave CUBRID would promote next lacked them.
- **In a master Pod deletion** (scenario S03 on Kind), writes through `-rw`
  resumed 1.1 to 1.8 s after the fault and none was lost. The Pod was
  recreated at once and the former master rejoined as a slave in all 8 runs.
  The required limit for that recovery is 30 s
  (`docs/testing/scenario-contract.md`, `failover_limit`).
- **Neither ping parameter is a substitute** (POC-52, in Docker with a
  stand-in target and no Pod; a plain status call every 5 s stood in for the
  Instance Manager's calls).
  - `ha_ping_hosts` held the promotion only with every packet cut, the
    target included, and no `cubrid heartbeat status` call on the member
    that returned before the heartbeat pass that counted it isolated. The
    Instance Manager's readiness check makes that call every 5 s, and its
    `/v1/role` answer makes it too.
  - `ha_tcp_ping_hosts` held it in every full cut, but with its target down
    and a status call every 5 s it caused failovers with no member failed.
  - On the VM lab, `ha_ping_hosts` set by hand did not make a cut-off master
    that no member replaced demote (POC-40). POC-52 reads that result as
    depending on the status calls as well.
  - The Operator renders neither.

**Definitions.** Each is read from the current pass's observations.

- **Active master:** a member with a fresh answer (within the 15 s
  observation TTL of section 3) that claims an active master: the master
  role, a `registered_and_active` server, and its own line in its node list
  saying master (`ActiveMasterClaim` in `roleprober.go`).
  - A master whose server is not `registered_and_active` is not one.
  - An answer that also lists another member as master still counts. Two
    masters that can see each other answer that way, and that answer is
    not authoritative under section 3.
  - This definition is used only to close the write path. It never sets
    `currentPrimary` or `PrimaryResolved`.
- **Outranks:** member A outranks member B when A comes before B in
  `ha_node_list`, that is, when A has the lower ordinal. Since the decision
  of 2026-12-08 UTC no rule depends on it: the term describes the evidence
  and the rule as it was before. Ranking never chooses a primary (section 6).
- **Unverified:** a promotable member for which the Operator lacks
  affirmative evidence that it is not an active master:
  1. **Fresh authenticated non-master readings** from the correct member
     and cluster identity in two probes a few seconds apart. Any failed
     authentication, incomplete response, Pod UID change, member restart,
     active-master claim or other intervening uncertainty invalidates the
     reading. These are samples, not a durable fence; #115 must test a
     restart or promotion between them.
  2. **Authorized external fence assertion:** the member's Node has a
     `node.kubernetes.io/out-of-service` taint with effect `NoExecute`,
     applied **only after** an authorized actor has independently verified
     the VM is powered off or otherwise fenced. The Operator must not add
     this taint, infer it from a Node Lease/`Ready`, or mistake a force-deleted
     Pod for evidence of process termination. The taint is an administrator
     assertion, **not proof** that the database process cannot still run.
     A wrong or premature taint on a live partitioned node can force-delete
     its Pod and enable a second database process. Record out-of-band
     VM-fence proof, actor and audit evidence in the test campaign.
  3. **Kubelet-confirmed termination of the old Pod** (amended by #870,
     accepted by the maintainer on 2026-11-14 UTC; decided on #113 after the
     Kind measurement of run 43524691052). A member whose last Pod's
     termination the kubelet confirmed does not count as unverified while
     its next Pod starts. Confirmed means that the Operator saw that Pod
     UID being deleted (`deletionTimestamp` set) with its database
     container reported `terminated`, by the kubelet, with an end time no
     earlier than the deletion was requested (5 s allowed for clock skew)
     and not `ContainerStatusUnknown`, before the object was gone; a
     graceful deletion reaches that state before the kubelet removes the
     object. The Operator keeps the Pod UID of each member it last saw and
     the confirmed termination in status, so a restart does not lose them,
     and records a termination only for the member's last Pod it saw. The
     exception covers that Pod and the first next Pod the Operator sees,
     created no earlier than the confirmed Pod's deletion was requested:
     any other Pod of the member, the next Pod gone, or a Pod of the member
     created after the confirmed one (or at a time not known) that the
     Operator saw deleted without such a confirmation ends it and keeps it
     from being recorded. It also ends 90 seconds after the kubelet's
     report of the container's end, or after the Operator observed it if
     that is earlier (an end time more than 5 s after the observation, as
     from a node clock running ahead, is not trusted and nothing is
     recorded), and is not recorded again after that,
     so a next Pod that stays Pending, crash-loops or cannot be reached is
     unverified as any member. The 90 seconds come from the Kind rejoin
     baselines (all members back with a role 21.4 to 26.8 s after a master
     Pod deletion, `rejoin_limit` in the scenario contract), more than
     three times the slowest; they are not measured at the head that
     implements this exception, nor on the VM lab. A next Pod created and
     deleted with `--force` entirely while the Operator's Pod watch was
     disconnected, or while the Operator was restarting, is not seen; the
     same 90 seconds bound that window. The same applies to the master M
     a `WriteQuarantinedMemberUnverified` quarantine was started beside,
     for the Pod the quarantine recorded for M only. Once the kubelet
     confirmed that Pod's termination as above, M ceasing to claim an
     active master does not make the quarantine
     `WriteQuarantinedMasterChanged`: when exactly one other member is the
     only active master, the quarantine is rebased on it (its revision
     increments and the release token is replaced), and M becomes an
     affected member whose next Pod is verified as above; with no active
     master it stays as it is. A `deletionTimestamp` alone does not show
     the process ended (a Pod evicted from a node cut off from the API
     server is marked so while its database runs): while M's Pod is only
     marked, the quarantine is held, neither rebased nor escalated, for
     the Pod's grace period (at most 10 minutes of it) plus 90 seconds
     from when the Operator first saw the mark; after that, or when the
     Pod is gone without a confirmed termination, it escalates. So does M's
     recorded Pod gone or replaced while the Operator saw neither a mark
     nor a confirmed end of it, as for a Pod deleted with `--force` on a
     node cut off; a later confirmed end of a replacement Pod does not
     undo that. M claiming an active master again from a new Pod after a
     confirmed end of the old one is M back and changes nothing. A second active master still escalates,
     and so does M ceasing to claim while its Pod is not seen being
     deleted, as when it was deleted with `--force`. No rebase is made in a
     pass that could not read the members' Pods. A
     member answering without a role while its own Pod is deleted
     gracefully stays unverified; the quarantine it starts is released
     once its termination is confirmed and its next Pod has answered. This
     follows the Operator's rolling replacement of every Pod in a token
     rotation (S14 on Kind, run 43545322809).
     A Pod deleted with `--force`, whose object is gone before the kubelet
     reports anything, a termination the Operator did not see, and a VM
     lost or cut off stay unverified exactly as above. While the next Pod
     has not answered, the member is not an active master for rule 2; its
     first non-master answer starts the ordinary verification, and from
     then on any answer that is not one, or none, ends the exception. A
     master role or an answer that contradicts itself ends it at once, and
     an active-master claim counts under rule 1. For the automatic release,
     such a member counts like a verified one only once its next Pod has
     answered as a non-master.

     *Note (#938, 2026-11-25 UTC):* **M's Pod replaced during the role
     probes.** When a `WriteQuarantinedMemberUnverified` quarantine starts
     beside M, or is rebased on M, and M's Pod read before the probes
     differs from the one read after them, either Pod can have given M's
     claim. The quarantine records M in the Pod read after the probes and
     records the departure of the Pod read before them. That departure
     counts as confirmed only when the kubelet's confirmed termination of
     that very Pod is read or recorded in the same pass; without it, the
     old Pod is a recorded Pod gone without a confirmed end, as above.
     - **A confirmed end of one Pod never stands in for another Pod of M.**
       While the end on record is an earlier Pod's than the recorded one,
       another active master rebases the quarantine only once the recorded
       Pod has answered as a non-master, or its own end is confirmed. Until
       then the quarantine is held, neither rebased nor escalated, for a
       bounded wait of 90 seconds (the bound of the exception above), and
       then becomes `WriteQuarantinedMasterChanged`. Rule 2 is never
       suspended, and two active masters always quarantine.
       `docs/observability.md` states the mechanics of the wait.
     - **Status:** `writeQuarantine.observedMasterAnsweredPodUID`, optional,
       records that the recorded Pod answered during the wait; it stops
       applying as its API comment states.

     Why: in Kind run 45388185821 (the token rotation of scenario S14), the
     quarantine recorded only the replacement, which had never answered, so
     the old Pod's confirmed termination never matched it and the
     quarantine became `WriteQuarantinedMasterChanged` once CUBRID moved the
     role. When a quarantine starts does not change.

     - **Escalation removed:** with the old Pod's confirmed end and a later
       non-master answer from the recorded Pod, another active master now
       rebases the quarantine, which can then be released automatically.
       Before, it escalated to `WriteQuarantinedMasterChanged`.
     - **Escalations added:** a master Pod replaced during the probes
       without a confirmed end now escalates on the next pass. Before, only
       another active master, or M verified as no active master, escalated
       it. So does a recorded Pod followed after an earlier Pod's confirmed
       end and then gone without its own, and one that gives no non-master
       answer within the 90-second wait, even with no other active master.
       A quarantine that started with no Pod of M read escalates the same
       way on a pass after its 90-second deadline that still reads no Pod
       of M.
     - **Late observation of the end:** the kubelet reports a graceful
       deletion's end before the Pod object is removed. If the Operator's
       watch and reads see that report only after the pass that read the
       replacement, the end counts as not confirmed, and the quarantine
       escalates.
     - **Evidence:** unit and fake-client tests only; Kind run 45388185821
       is the failing case, and Kind is no evidence of VM faults.

  A fresh Node Lease plus Pod status saying no database is running is
  **not sufficient to verify a fence**. A Lease records kubelet activity,
  not linearizable absence of a DB process; status may be delayed and a
  container may restart between observations. A taint that disappears
  before the member freshly answers as a non-master does not establish
  safety. #115 tests these predicates under controlled faults; a failure
  there tightens them (Revisit When).
- **Last resolved primary:** a new status field,
  `status.lastResolvedPrimary`, with the time it was set. #113 adds it. It
  is set to the member `currentPrimary` names on every pass that reports
  `PrimaryResolved=True`, and is never cleared. `currentPrimary` itself is
  cleared as soon as the primary is unresolved, so it cannot serve here.
  The field is read only to close the write path and, by the rebuild
  request of ADR-0006, to refuse the rebuild of the member it names or to
  require the administrator's acknowledgement first. It never makes a member
  primary or resolves one, as section 3 allows for no other use.

**When the write path is quarantined.** The rules are checked in this
order on every pass:

1. **Two or more active masters** → quarantine with reason
   `WriteQuarantinedMultipleMasters`.
2. **Exactly one active master M, and an unverified member other than M,
   whatever its rank** → quarantine with reason
   `WriteQuarantinedMemberUnverified`, recording M and those members.
   *Decided by the maintainer on 2026-12-08 UTC (#115, #126):* before that,
   the rule named only a member that outranks M or is the last resolved
   primary. The cases it covers:
   - a cut-off member ranked above M, as in POC-50 and the Kind runs recorded
     on #702;
   - a cut-off former master, of any rank, that may go on accepting writes
     from Brokers or open sessions that still reach it (POC-52, POC-58);
   - a cut-off member ranked below M, which became a second active server
     about a minute into a cut on the VM lab, and through which Brokers that
     could not reach M acknowledged writes (#126, evidence above);
   - any other member that gives no usable answer, such as a member awaiting
     a rebuild, a member whose Pod was deleted with `--force` or whose
     container restarted, or a member whose probe was missed.

   The decision adds no exception and changes no other rule. These stay as
   they are: the cover after a kubelet-confirmed Pod end (definition 3 of
   *Unverified*), the out-of-service taint, the exemption after a manual
   release (#871, under *Release*), the deferral for a pending answer (#931,
   below), rules 1 and 3, the evidence a member needs to be verified, the
   closing of sessions and the release rules. The costs and the criteria
   before any claim are stated under *Naming every unverified member* below.
   - *Accepted with #932 (merged 2026-11-18 UTC), from #931:* when no quarantine is in
     force and every member this rule names is *pending*, the quarantine
     does not start in this pass. A pending member gave a fresh,
     authenticated, non-master answer in this pass and lacks only an answer
     at least 2 s after its first one. It is not the last resolved primary,
     and it has no recorded answers or recorded ones from the same Pod and
     container start. No recorded answers is the case after an Operator
     upgrade from a build that kept none, after an Operator absence longer
     than the 30-second answer gap, and also after a pass in which the
     member gave no usable answer while no quarantine started (for example
     with no active master). Passes come 3 s apart while a member is
     pending; the first pass whose answer from it is not a non-master answer
     from the same Pod starts the quarantine. A member stays pending for at
     most 15 s (the 3 s interval, the 2 s gap and two 5 s probe timeouts),
     counted in the Operator's memory, so the bound holds when the status
     that would record its answers cannot be written; after that it is
     named as any unverified member. The 15 s bound is per Operator
     process: a restart or a change of leader forgets it. When the status
     was written, the next process reads the member's recorded first
     answer and verifies or names it on its next pass, so nothing is
     granted again. When the status cannot be written either, each new
     process may defer once more for up to 15 s; an Operator that restarts
     faster than that while it cannot write the status may defer rule 2
     for as long as that lasts. Before #931 such an Operator started the
     quarantine in memory and scaled the read-write Brokers to zero
     without the status.
     - **Exposure the deferral adds.** While a member is pending, the
       read-write Brokers stay up beside the one active master M, and M
       keeps acknowledging writes, as it did before the Operator's gap.
       A pending member that becomes an active master before its second
       probe is caught by rule 1 (two active masters) on that probe, at
       most one pass (3 s plus a 5 s probe timeout) after it starts
       claiming; until then a write can reach either master, as during any
       pass interval. A pending member that stops answering is named by
       rule 2 on that pass. Writes acknowledged by M in the deferral are
       lost only if a later failover discards M's history, the case rule 2
       exists to limit; the deferral lengthens that window by at most the
       pending time. These are bounds from the code, not measurements: a
       promotion or a partition between the two probes, with new and open
       sessions through `-rw`, and an Operator restart while a member is
       pending, are to be measured on the VM lab under #115 before the
       amendment is accepted as verified. A member in another Pod or container
     start than its recorded answers, the last resolved primary (a former
     master's single slave answer is the transitional reading two probes
     guard against), and a member that gave no usable answer are not
     pending and start the quarantine at once. A quarantine that starts for
     another member names the pending members with it, and a return to
     service waits while the rule is deferred.
     On the VM lab on 2026-11-17 UTC, the first pass after an Operator
     upgrade closed a healthy cluster's write path for 24 s because its
     first member, a slave beside master `ha-1`, had only one answer
     (#931). The deferral keeps a member that answered as no active master
     in the pass from being, on its own, a reason to quarantine.
   - *Accepted by the maintainer on 2026-11-20 UTC (#1019), from #938:* **one probe that gives no
     role is enough.** A member other than M that gives no usable answer in
     a pass starts the quarantine in that pass. When this was accepted it
     applied to a member that outranks M or is the last resolved primary;
     since the decision of 2026-12-08 UTC it applies to every member. This holds when the member was just restarted after a
     confirmed termination and its previous answer was a slave. No grace
     period, second probe or deferral applies to it. The #931 deferral above
     covers only a member that answered as no active master in the pass.
     - **What happened on Kind** (run 44007242998, 2026-11-17 UTC, scenario
       S03 graceful). The master Pod of the first member `hab-0` was
       deleted at 03:36:05.904, and CUBRID promoted `hab-1`. The new Pod of
       `hab-0` answered `slave` once at 03:36:30.584. Its next
       `cubrid heartbeat status` hung and was killed after 4 s, at
       03:36:35.667, and the quarantine started from that probe alone.
       At 03:36:36.514, `hab-0`'s own heartbeat reported that it had stopped
       receiving `hab-1`'s heartbeats (`[Failover] [Diagnosis]`). At
       03:36:37.008, it listed itself as `to-be-master` and cancelled the
       failover because it had found the new master. It answered `slave` again at
       03:36:41.452. The quarantine was released automatically at
       03:36:56.826, and writes through `-rw` resumed at 03:37:05.035:
       28.4 s of refused writes after CUBRID's own failover of 1.95 s. No
       acknowledged write was lost.
     - **Why the missed probe is not ignored.** The probe failed while the
       member's `cub_master` was not answering. In the same second, that
       `cub_master` judged the master lost and started its own failover.
       The missed probe was a symptom of the condition rule 2 guards
       against, not unrelated noise. CUBRID cancelled the failover in this
       run. A cut-off member that outranks the master did not always cancel
       it: both members acknowledged writes in 4 of 26 POC-50 trials. The
       higher-ranked member was master again after the heal in 19 of 19 Kind
       trials (#702), so the writes M acknowledges in that window are the
       ones lost. While the member's `cub_master` does not answer, rule 1
       cannot see it claim an active master either.
     - **Narrower options considered and rejected.**
       - *Wait for a second missed probe, only for a member just restarted
         whose last readable answer was a slave, not a master or
         `to-be-master`.* The recorded case meets every one of those
         conditions: its last readable answer, at 03:36:30.584, was
         `slave`, and `to-be-master` appeared only after the missed probe.
         So this option would have deferred in the one recorded case where
         the member was on its way to master. The `-rw` path would have
         stayed open for up to one more pass, that is 3 s plus a 5 s probe
         timeout.
       - *Extend the confirmed-termination cover past the new Pod's first
         answer.* This has the same effect as the previous option for the
         same member.
       - *Keep the quarantine, but release it sooner.* Nothing measured
         supports a release interval shorter than 10 s. The time after the
         release goes to recreating the read-write Brokers, which #1007
         and #1011 address without changing these rules.
     - **What it costs.** The S03 graceful variant was compared over 21
       runs. One of them, the only one that deleted the first member's
       master Pod, refused writes for this reason. Token-migration run
       43624901780 also refused writes for this reason (2026-11-14
       19:01:01 UTC, #438). Of the three such hangs whose engine logs were
       read (#938 and runs 43624901780 and 44023079925), only #938 showed
       the failover diagnosis. Why `cubrid heartbeat status` hangs for 4 s
       after a master Pod replacement is not known (#438). How S03 graceful
       counts a quarantine started this way against `failover_limit` is a
       scenario-contract decision on #938, not a change to this rule.
     - **Revisit when** the cause of that hang is known, or when a POC shows
       that the active master's own `cubrid heartbeat status` reliably
       reports a member whose `cub_master` does not answer. Such a POC would
       give the Operator a second, independent reading. `TestQuarantineMissedProbe*`,
       `TestQuarantineAfterAMissedProbe` and
       `TestQuarantineOneMissedProbeBoundary` in
       `internal/controller/quarantine_missed_probe_test.go` replay this run
       and pin the rule.
3. **Otherwise no quarantine starts.** That leaves the state reported, as
   today, through `PrimaryResolved`, `RoutingReady`, and `Ready` after
   60 s. It covers two cases:
   - one active master and no member that rule 2 names: every other member
     is verified, fenced by the out-of-service taint, within the cover of a
     kubelet-confirmed Pod end, exempt after a manual release, or pending
     under the #931 deferral (a pass that could not read the members' Pods
     names none either). Before the decision of 2026-12-08 UTC this case also
     held an unverified member ranked below the active master that was not
     the last resolved primary; such a member now starts a quarantine;
   - no active master at all. POC-40's isolated master is here when the
     Operator cannot reach it: its promoted slave never went active, so the
     Brokers had only one writable server. When the Operator still reaches
     that master as the only active master (POC-40 case 2), the member CUBRID
     made heartbeat master gives no role or a master role whose server is not
     active, so it is unverified, and since the decision of 2026-12-08 UTC
     rule 2 quarantines beside the isolated master (cost below).
     Every member running with none accepting writes is here too (#716).

A quarantine already in force is ended only by a release, never by rule 3.
While a rule-2 quarantine is in force, it becomes a manual one with reason
`WriteQuarantinedMasterChanged` as soon as a pass sees another active master,
or sees M answer without claiming an active master in two probes a few
seconds apart, the same confirmation as for an unverified member.

**Naming every unverified member (decided by the maintainer on 2026-12-08
UTC, #115, #126).** Rule 2 above states the rule. The maintainer accepted the
costs below as stated; acceptance is not evidence that the rule works, and
[ROADMAP.md](../../ROADMAP.md) owns its implementation and validation status.
No new fencing, architecture, CRD field or engine change comes with it.

*Effect on rebuilding a slave.* A member on an empty replacement claim never
answers, so 90 s after its old Pod's confirmed end it is named, and no
rebuild is offered while a quarantine is in force. A person must release the
quarantine first, as the rules already required for a member that outranks
M, once that time has passed: a release inside the 90 s gives the member no
exemption and a second quarantine follows. A quarantine that starts during an accepted rebuild, for example for
another member or after the exemption ends with an Operator restart or
leader change, withdraws the rebuild if its restore has not started. After
the restore started it fails the rebuild: that data claim is never offered
again, the member is stopped, and a new empty claim is needed. Excepting the
rebuild target from the rule was considered and rejected: after a forced Pod
deletion the old database process may still run elsewhere.

*Amendment: no rebuild inside the cover of a confirmed Pod end* (decided by
the maintainer on 2026-12-08 UTC, recorded in #126). Before the quarantine
starts, the member is spared it only by the 90 s cover after its old Pod's
confirmed end, and the rule above did not stop a rebuild then: a rebuild
could be offered and accepted inside the cover, and the quarantine that
started when the cover ended failed it once its restore had started. So
while a member is spared a quarantine only by that cover (it has a record in
`status.memberTerminations`; a manual release's exemption is no such
cover), the Operator offers no rebuild for it, refuses a request for it, and
withdraws its accepted rebuild whose restore has not started, also in an
observation that could not be read (where it cannot be told whether the
restore has started, nothing is withdrawn and nothing is copied). The refusal says that, unless the member
is verified as a slave first, a quarantine for it starts when the cover ends,
and that it is to be released before the rebuild is requested. A member
verified inside the cover loses the record and is not refused by this
amendment; such a member normally needs no rebuild. The cover is read from
the status the quarantine step wrote in the same observation, so an Operator
restart or a change of leader keeps it. A cover for another member, and a
quarantine deferred for a pending answer (#931), do not stop the rebuild.
Rule 2, the cover, verification, release and the rules for a restore that
started are unchanged; a restore an earlier Operator started inside the
cover still fails when the cover ends. This only refuses more, and needs no
change of the API. `coverRefusal` in `internal/controller/memberrebuild.go`
applies it, and `TestRebuildIsNotOfferedInsideTheConfirmedEndCover` in
`internal/controller/quarantine_any_member_test.go` pins it.

*What it might have changed in the observed runs.* The Operator could not
read the cut-off slave, so the rule would have started a quarantine when the
member became unverified. In the cut runs of a higher-ranked member, that
took 6 to 15 s to start and 11 to 20 s to enforce. The second active server
appeared 62 to 66 s after the cut. This compares timings of different runs;
it is not a test of the rule.

*Availability cost* (writes refused through `-rw` because of a member ranked
below the master, which the rule before the decision did not refuse unless
stated; an estimate is not a measurement):

| Event | Expected refusal | Basis |
|---|---|---|
| Slave cut off for the 2-minute hold, no second active server | about 195 to 210 s | estimate |
| Slave cut off, second active server | about 150 s more than before the decision, then until a person releases it, as before | estimate |
| Slave node drained and back within 90 s of the Pod's end | none, unless a role probe of the slave is missed before the Pod's end is confirmed (then as a missed probe below) | the 90 s cover; drain runs rejoined in about 34 s |
| Slave node in maintenance longer than that, with no node to move to | the maintenance, less 90 s, plus about 17 s | estimate |
| Rebuild of any slave | from 90 s after the old Pod's end until a person releases it | from the rules |
| Slave container restart, which is no confirmed Pod end | about 45 s | estimate, not measured |
| One unanswered probe of a healthy slave (#438) | about 20 s each | estimate; frequency unknown |
| Slave node permanently lost | until the VM is fenced and the node tainted, or a person releases it, again after each Operator restart or leader change | from the rules; no bound |
| CUBRID moves the master during any such quarantine | until a person releases it, unless the old master's end is confirmed | from the rules |
| First start of an HA cluster, or a new cluster restored from a backup | until every slave has been seeded and answers, which grows with the database | from the rules; not measured |
| Backup from a slave, rolling update, Operator restart | unknown | not measured |
| Master cut off from the slaves while the Operator still reaches it, no other server active (POC-40 case 2): another member does not answer as a slave or replica, including one CUBRID made heartbeat master whose server is only to be active | the whole cut. It is released automatically only while the same master, in the same Pod and container start, stays the only active master and every other member is verified again; if another member becomes an active master, or the master is verified as no active master, the quarantine becomes `WriteQuarantinedMasterChanged` and stays until a person releases it, unless the kubelet confirmed the end of the old master's Pod. In POC-40 every write the master took during such a cut was kept | found while implementing the rule on 2026-12-08 UTC by replaying the POC-40 timelines (`TestQuarantineReplayOfPOC40Partitions`); not in the list adopted with the rule; accepted by the maintainer on 2026-12-08 UTC (#126), to be listed as a known limitation in the release notes; not measured |
| Member of a rebuild that failed after its restore started, held stopped by the Operator | the stopped member gives no role, so writes are refused whenever no manual release exempts it: from the failure when a quarantine failed the rebuild, otherwise from the end of the exemption (an Operator restart, a leader change or a container restart of that member), each time until a person releases the quarantine; the refusals end for good only once its data claim is replaced and it is rebuilt | from the rules (`holdFailedRebuild` in `internal/controller/memberrebuild_copy.go`); found in review after the decision; accepted by the maintainer on 2026-12-08 UTC (#126), to be listed as a known limitation in the release notes; not measured |
| Operator upgraded to this rule while a slave ranked below the master is already unverified | from the new Operator's first pass until the slave is verified or a person releases the quarantine; the rollout is also a restart, which ends the exemption of an earlier manual release | from the rules; found in review after the decision; accepted by the maintainer on 2026-12-08 UTC (#126), to be listed as a known limitation in the release notes; not measured |
| Crash-looping slave | for as long as it restarts: each container start ends the exemption of a manual release and makes the member unverified again, so writes stay refused until it stays up long enough to be verified or a person releases the quarantine again | from the rules (`releaseExemption` in `internal/controller/quarantine.go`); found in review after the decision; accepted by the maintainer on 2026-12-08 UTC (#126), to be listed as a known limitation in the release notes; not measured |

*Upgrade note.* Before rolling out an Operator with this rule, let every
member rebuild finish and every slave answer as a slave again, or be ready to
release the quarantine the new Operator starts on its first pass. The rollout
restarts the Operator: only the process that accepted a manual release keeps
its exemption, so a released member that is still unverified is named again,
and a rebuild whose restore has started fails (below).

*Rebuild limits found in review after the decision, accepted by the
maintainer on 2026-12-08 UTC (#126), to be listed as known limitations in
the release notes.* An Operator restart or leader change while a rebuild's restore runs
ends the exemption of the release that preceded it; the member, which gives
no role during the restore, is named, and the quarantine that starts fails
the rebuild, as described under *Effect on rebuilding a slave*. Separately,
`status.formerDataClaims` holds at most 64 records; once it is full, a later
claim cannot be recorded, so no replacement can be shown never to have held
the database, and every rebuild is refused (`rebuildRefusal` in
`internal/controller/memberrebuild.go`).

*Risks the decision does not remove.*

- Writes before the path is closed. There is no claim of zero RPO, and
  acknowledged writes missing on one side have been seen (above).
- Read-write Brokers on a node that cannot hear the API server keep running
  when the Operator scales them to zero.
- Clients that connect to a member directly, and unmanaged Brokers.
- No quarantine starts while the Operator is down or cut off, or when it
  sees no active master.
- A managed Broker that cannot reach the master has acknowledged writes
  through the cut-off member (above). Whether this rule closes the path before
  that happens has not been tested, and it cannot if the Broker's node does
  not receive the scale-down.

*Acceptance criteria before any claim.*

1. Tests that fail on the code before the decision show that a lower-ranked
   unverified member starts a quarantine, including after a forced Pod
   deletion and for a member awaiting a rebuild. Further tests show that none
   starts for a pending non-master answer or a confirmed Pod end within its
   cover, that two active masters still quarantine, and that a member exempt
   after a manual release still escalates when it answers as an active
   master.
2. A rebuild of a lower-ranked slave completes through the manual release,
   and a quarantine raised during it for another member ends as described
   above without data being deleted.
3. On the VM lab, in repeated cuts of a lower-ranked slave, the managed
   `-rw` path is closed within `quarantine_limit` and in every run earlier
   than 60 s after the cut, with no write acknowledged after the path is seen
   closed.
4. With the Brokers also unable to reach the master, the serving member of
   each acknowledged write is recorded and none is acknowledged through the
   cut-off member after the path is seen closed.
5. Each cost above that a release states is measured, including a drain held
   longer than 90 s and the first start.
6. The scenario contract, harness, candidate verifier, campaign document and
   the rebuild procedure expect these quarantines and releases.

**Enforcement.** While a quarantine is in force:

- **Read-write Brokers stopped.** The Operator keeps the read-write Broker
  Deployment at zero replicas, and sets it back on every pass if something
  else changes it. That removes every `-rw` endpoint. It is expected to end
  the client sessions those Brokers hold, which a selector or endpoint change
  alone would not. Whether every open session ends, and how soon after
  `SIGTERM`, is measured in #115. That claim is not made before then.
- **Conditions.** `RoutingReady=False` carries the quarantine reason in
  place of the reason `PrimaryResolved` gives. `Ready=False` carries it at
  once, without the 60 s grace of `PrimaryUnresolved`.
- **Event.** A Warning event names the reason, the members and their
  observed roles.
- **Not changed:** the read-only Brokers and the `-ro` Service.
- **No database member is touched.** The Operator does not stop, restart,
  isolate or call `/v1/shutdown` on any member, changes no CUBRID role, and
  chooses no winner.

**Persistence and fail-closed reconciliation.**

- Store a **quarantine generation ID**, a cryptographically random nonce of
  at least 128 bits scoped to the `CubridCluster` UID, alongside the
  reason, UTC start time, affected-member identity set and the observed
  master M (rule 2). Keep the generation ID for reason changes within
  one quarantine; create a fresh one for each **new** quarantine, including
  same-second transitions and delete/recreate with a different UID.
- Store a separate **one-time release-approval token**, also a random
  nonce, bound to both the generation ID **and the exact recorded affected
  member identities**. Every expansion, removal, or identity change of
  the affected set increments a durable revision and **rotates this
  approval token**, even while the quarantine generation ID stays the same.
  An existing release annotation carrying the old token becomes inert
  until an administrator deliberately submits the **new** one after
  reviewing the revised set. Persist the set and token atomically under
  the current resourceVersion before accepting an approval; retry
  conflicts and never trust in-memory approval state.

- On every pass, including the first after an Operator restart, enforce the
  persisted quarantine **before normal Broker reconciliation** could restore
  RW replicas. Converge the RW Deployment to zero and verify actual Pod
  termination and EndpointSlices before claiming enforcement; a desired
  replica count or `RoutingReady=False` is insufficient. Report partial
  enforcement as pending/failed, not safe. Status, Deployment or Service
  update failure must trigger a retry, never an unreviewed scale-up.
- Release must compare the current **release-approval token**, quarantine
  generation ID, cluster UID, exact affected-member set and revision, and
  fresh observations, under the current resourceVersion. A previously
  valid token is never authorization for a changed set. On release,
  consume the approval token **exactly once**, persist the decision before
  scaling up, then clear the annotation; an annotation removal conflict
  must not allow the consumed token to work again. A failed status write,
  racing update or Operator restart never bypasses active quarantine.
- This guarantee does **not** hold after the status is omitted from a restored
  object or an old Operator binary that ignores the field is installed.
  Test and document that cross-build/recreation limit explicitly.

**Release.**

- **Automatic only for `WriteQuarantinedMemberUnverified`:** two complete
  passes at least 10 s apart must see **the same exactly one freshly
  observed active master M**, matching the master recorded for this
  quarantine, with no second active master. For each other promotable
  member, each pass must establish **either** (a) a fresh authenticated
  and identity-matched non-master answer, **or** (b) a continuously present
  `node.kubernetes.io/out-of-service:NoExecute` taint on its verified
  Node, backed by the authorized, audited **out-of-band VM power-off
  assertion** above. Option (b) is a conditional *external fence
  assertion*, **not** an invented role response. Recheck the cluster UID,
  Pod/Node identity, observed taint and fence assertion on both passes;
  a disappearing taint, inconsistent Node mapping, stale/failed role
  answer, changed member, new uncertainty, conflicting active master or
  manual-only escalation resets or forbids automatic release.
  *Limit:* the Node mapping comes from the member's Pods the Operator saw; a
  later Pod of the member scheduled on another Node and force-deleted
  entirely while the Operator or its Pod watch was down is not seen, so the
  taint of the earlier Node can still fence that member.
- **Taint-assisted release is not primary resolution.** Release through
  option (b) opens the read-write Brokers while a powered-off former primary
  cannot answer. `PrimaryResolved`, `HAReady` and `RoutingReady` keep
  reporting what was actually observed; the taint does not make them `True`.
  The status records that the quarantine was released on a fence assertion,
  and acknowledged SQL after the fence is checked separately from the
  Conditions (#115).
- **Return to service: a manual maintenance step (v0.1).** Removing the
  taint lets the old member's database start again, possibly before the next
  pass; re-quarantining after that cannot undo a write it acknowledged. So
  the read-write path is closed *before* the taint is removed, by a barrier
  the Operator keeps across its own restarts:

  | Step | Who | What | Moves on when |
  |---|---|---|---|
  | 1. Request | administrator | sets the annotation `database.cubrid.io/return-to-service` to the returning member's name | the Operator accepts it |
  | 2. Enforcing | Operator | starts a quarantine with reason `WriteQuarantinedMemberReturning`, recording the member and the active master M; scales the read-write Brokers to zero as for any quarantine | no read-write Broker Pod exists and the `-rw` EndpointSlices are empty |
  | 3. Enforced | Operator | records `enforced` with the UTC time in status and a Warning event | the administrator sees `enforced` |
  | 4. Untaint | administrator | removes the out-of-service taint, only after step 3; the member's Pod starts and rejoins | the Operator observes the member |
  | 5. Verified | Operator | needs two fresh, identity-matched answers from the returning member, at least 10 s apart, that do not claim an active master, with M still the only active master and no other unverified member | both answers seen |
  | 6. Released | Operator | releases the quarantine, records the time and the member, scales the read-write Brokers back | the administrator removes the annotation |

  - **The barrier holds by itself.** Steps 2 to 5 are an ordinary
    persisted quarantine: it is enforced before Broker reconciliation on
    every pass, including the first after an Operator restart, and nothing
    but step 5 or a manual release ends it.
  - **Escalation:** if the returning member claims an active master, or
    another active master appears, the quarantine becomes manual-only with
    reason `WriteQuarantinedMasterChanged`. Divergent data is then a
    person's decision (section 6).
  - **One use:** an annotation whose return was released is ignored until
    its value changes, so a left-over annotation does not close the path
    again or authorize a later return.
  - **Taint removed without the barrier:** the member becomes unverified
    and rule 2 quarantines again on the next pass. The writes the returning
    database may acknowledge before that pass are not protected. The
    procedure forbids this order, and the Operator cannot prevent it.
  - **Later:** an automatic handshake can replace steps 1 to 3 once S04
    measures the rejoin on the VM lab.
- **Manual: risk acceptance, not a verified fence.** Any API actor allowed
  to update `CubridCluster` could set
  `database.cubrid.io/release-write-quarantine`; restrict that RBAC
  permission to administrators. The annotation must name the **current one-time release-approval
  token** bound to this exact member set, not its RFC3339 start time or a
  reusable quarantine generation ID. The actor first obtains
  independent evidence that the affected nodes were actually fenced and
  reviews potential divergent data. They explicitly accept **loss of
  previously acknowledged writes** if any affected member was not fenced.
  Record token, UTC time, accepted member identities and warning in status
  and a Warning Event. The actor identity comes from Kubernetes API audit
  logs, not from an invented controller field.

  *Amended by #871, accepted by the maintainer on 2026-11-14 UTC:* the
  members an accepted manual release names (their Pod UID and container
  restart count) do not,
  by themselves, start a new rule-2 quarantine afterwards. The exemption
  covers only the identities the **last** manual release accepted, and holds
  only while that release's master, in the same Pod and with the same
  restart count, is the only active master. It ends for a member when the
  member is verified, its Pod UID or restart count changes, or it is seen as
  an active master. It ends for all members when any other member, or the
  release's master in another Pod or container start, is seen as an active
  master, or when the release's master gives a fresh, readable answer that
  does not claim an active master; a pass without an answer from it changes
  nothing. Rule 1 (two or more active masters) always applies. The
  exemption is granted only from the persisted status, and only to the
  Operator process that accepted and wrote the release; that process's
  memory can only end it, so an end whose status write failed still holds.
  Any other process (after a restart or a change of leader) cannot rule out
  an end that was never written, so it ends the exemption in its first
  observation; an accepted member still unverified then starts a new
  quarantine with a new token.
- **Expanded uncertainty:** if a new member becomes unverified, a known
  affected member is removed, or an affected member's identity changes,
  reject prior consent, persist the revised set and **rotate its
  one-time release-approval token**. An old annotation is inert. Require
  a new deliberate administrative annotation that names the new token
  after the revised risk has been reviewed. A token match without the
  current set revision never authorizes future members.
- **No active master:** do **not** infer that manual release restores a
  writable primary. POC-60 shows RW Brokers may still serve stale reads
  from a standby. The path stays closed unless
  one active master is verified; an exceptional zero-master override is
  a **separate, unresolved maintainer decision**, with distinct audit and
  degraded-read behavior if explicitly authorized.
- **Out-of-service taint:** the assertion alone picks no primary and
  authorizes no writes; it only lets option (b) treat its member as fenced.
  It is removed only through the return-to-service procedure above. With a
  node-local PVC, the Pod Kubernetes force-deleted stays Pending until the
  taint is removed (a check on kind v1.37, PR #793; not yet on the lab's
  k3s).

No automatic winner choice, member deletion, filesystem overwrite or
database emergency fencing is part of this managed write-path policy.
Retained-data rejoin/rebuild remain explicit recovery procedures (#116/#117).

**Limits.** These are stated so that no stronger claim is made.

- **The quarantine limits the loss but does not prevent it.** With a
  higher-ranked member winning after the heal in 19 of 19 Kind trials,
  every write M acknowledges between the cut and the Brokers stopping should
  be expected lost. That window adds up to:
  - up to 10 s until the next pass;
  - the 5 s probe timeout and the second probe;
  - the Broker Pods' termination.

  #115 measures it. The implementation should shorten it, for example by
  probing more often while a member is unverified.
- **A stalled log copy can lose acknowledged writes (#1035; decided by the
  maintainer on 2026-12-02 UTC, #126).** The Operator does not set
  `ha_copy_log_timeout`, so the engine's default of 5 s applies. In POC-69
  (Docker, 11.4.7.1995, nine trials), a copier that stopped making
  progress delayed commits once, for 4.2 to 5.1 s. The master then dropped
  that copier and acknowledged every later commit in 0.01 to 0.23 s without
  it, while heartbeat still reported it `master` and
  `registered_and_active`. Only the server error log recorded the drop. A
  failover in that state loses the writes no slave copied: on the VM lab,
  13 acknowledged writes were missing after a failover that followed an
  induced copy stall (#1035). For v0.1:
  - the default stays; `ha_copy_log_timeout=-1` is not rendered. In POC-69
    it made commits wait, and in 4 of 4 trials the engine demoted the
    waiting master 37.7 to 43.8 s after the stall began, with the blocked
    commits' outcome unknown to their clients and their rows on no member;
  - the Operator takes no action on a stalled copy: it neither detects one
    nor closes the write path because of one;
  - no zero-RPO claim is made: writes acknowledged while no slave copies
    the master's log can be lost at a later failover. Other choices, such
    as detecting a stalled copy, are backlog work.
- **Only the managed path is closed.** A client connected directly to a
  database member, or through a Broker the Operator does not manage, is not
  affected.
- **An Operator that is down or partitioned starts no quarantine.** A
  recorded one stays in force, because the read-write Brokers stay at zero.
- **Kubernetes evidence is not a process fence.** A fresh Node
  Lease, `Ready=True`, or a Pod that disappeared from the API does not
  prove the old database process stopped. A Node cut off from the API
  server may retain stale Pod status; the administrative
  `out-of-service:NoExecute` assertion must be backed by recorded external
  fencing evidence as described above.
- **Availability cost.** Writes through `-rw` are refused from the start of
  the quarantine until its release. Then the read-write Broker Pods must be
  recreated, which took 7.7 to 15.8 s in scenario S05 with all of them
  deleted. When a member other than the one active master is unverified,
  whatever its rank, writes are refused for as long as it stays unverified,
  plus at least 10 s. The costs this adds for members ranked below the
  master are listed under *Naming every unverified member* above.
  - **Master Pod deletion (S03).** The deleted member is unverified from
    the deletion until it answers without the master role. Whether this
    stays within the 30 s `failover_limit` is not known: the Instance
    Manager's answers during a rejoin have not been sampled pass by pass.
    #113 measures S03 before any claim. After a graceful deletion, a new
    Pod that misses one probe after its first answer starts the quarantine,
    whatever its rank since the decision of 2026-12-08 UTC. That refused writes for 28.4 s in one
    Kind run (#938, rule 2 above).
  - **Master VM power-off (S04):** an authorized actor confirms that the
    worker VM is actually stopped, records that proof, then adds
    `node.kubernetes.io/out-of-service:NoExecute`. Kubernetes then
    force-deletes the member's Pod and the StatefulSet recreates it with a
    new UID; that deletion is Kubernetes', not the Operator's. Writes through
    `-rw` are refused from the fault until option (b) releases the
    quarantine after the taint. S04 reports three intervals: fault to taint
    (depends on the actor, no limit), taint to acknowledged SQL (judged
    against `failover_limit`), and the return of the member (steps 1 to 6
    above, reported without a limit until it is measured).
- **No opt-out field in v1alpha1.**

## Consequences

### Positive

- The Operator does not introduce a separate master election or arbitrarily
  promote a member. This is an architectural boundary, **not** a claim that
  native HA cannot encounter split brain or data divergence.
- Ambiguity is surfaced (conditions/events), enabling informed manual
  action.
- Degrades safely under operator partition/restart.

### Negative

- **Any member without a usable answer closes the write path beside one
  active master.** Since the decision of 2026-12-08 UTC, a member of any
  rank that the Operator cannot verify starts a quarantine while one other
  member is an active master. Only the cover after a confirmed Pod end, the
  out-of-service taint, the exemption after a manual release and the #931
  deferral for a pending non-master answer hold it back. With no active
  master, a missing observation is still only reported.
- **A cut-off lower-ranked slave is covered only once the Brokers stop.** It
  can become a second active server about a minute into a cut. Their host
  list holds every member, so a Broker that reaches that member but not the
  master can acknowledge writes through it, as observed on the VM lab
  (section 8). Rule 2 now closes the path once the member is unverified;
  whether that happens before such a write, and on a Broker node that cannot
  hear the API server at all, is not shown (acceptance criteria 3 and 4 in
  section 8). Writes acknowledged on one side of a cut have been lost at the
  heal in other states (section 8).
- **A cut of a slave of about a minute or more can stop writes until a person
  acts.** When the Operator then reads two active masters, the quarantine
  becomes manual-only and stays until an administrator releases it. The
  maintainer accepted this cost with the decision of 2026-12-08 UTC.
- **Writes are refused during a cut.** While any member other than the
  active master is cut off by a network or node failure, writes through
  `-rw` are refused. The refusal lasts as long as that member stays
  unverified, plus at least 10 s and the time to recreate the read-write
  Brokers. A rebuild, a long node maintenance and a lost slave node refuse
  writes until a person acts (section 8, *Availability cost*).
- **Failover limits are at stake.** S03 remains subject to its accepted
  `failover_limit` until a fault run proves it. S04 judges taint-to-SQL
  against `failover_limit` and reports the fault-to-taint interval and the
  return separately, so the whole outage stays visible
  (`docs/testing/scenario-contract.md`). Neither interval is validated on
  the VM lab yet.
- **A double-master reading needs a person.** A quarantine after two
  active masters, or after the master changed during one, stays until an
  administrator releases it. A short double-master reading can therefore
  stop writes until a person acts.
- **Writes before detection are not prevented.** Writes acknowledged before
  the quarantine starts can still be lost (section 8, Limits).
- **Split brain still needs a person.** Confirmed split-brain and an
  unverified old primary need manual intervention in v1alpha1.
- **Direct connections are not covered.** Scaling the read-write Brokers to
  zero does not affect direct database connections. That it ends
  already-open Broker sessions requires independent SQL evidence;
  the controller's enforcement check observes Broker Pods and EndpointSlices,
  not client acknowledgements. The exposure must be measured through each
  actual SQL path
  (#115), not inferred from `RoutingReady=False` or from a Docker-only
  direct-client experiment.

## Validation (POC/E2E checklist)

1. **Native failover under write load** — kill master; CUBRID promotes;
   operator promotes nothing; `PrimaryResolved` only True after all
   members authoritatively observed.
2. **Old primary reappears** — no auto-failback; returns as `slave` →
   recover; returns as `master` → `MultiplePrimariesObserved`,
   `RoutingReady=False`, `FencingRequired=True`, manual.
3. **Slave isolated / master healthy** — isolated slave = `unknown`, no
   fence; `PrimaryObservationIncomplete`; RW quarantine
   (`WriteQuarantinedMemberUnverified`) once the slave is unverified beside
   the one active master, whatever its rank (section 8, rule 2, decided on
   2026-12-08 UTC); released automatically once it answers again as a
   slave; manual-only if it became a second active master.
4. **Master isolated / slave reachable** — CUBRID decides; old master
   unverified; `FencingRequired=OldPrimaryStateUnverified` or
   `FencingStatusUnknown`; no auto-fence; RW quarantine once another member
   is an active master (section 8, rule 2).
5. **Operator partition** — failover while absent; on restart rebuild
   from fresh observations; no replayed fencing.
6. **Kubernetes node partition** — NodeNotReady/PodUnknown ≠ DB death; no
   pod delete/evict; `ObservationIncomplete`/`KubernetesNodePartitionSuspected`.
7. **Broker/operator primary mismatch** — `RoutingReady=False /
   BrokerPrimaryMismatch`; drop RW readiness; measure existing-connection
   write exposure.
8. **Two-master injection** — `MultiplePrimariesObserved`,
   `currentPrimary=null`, `HAReady=False`, `Degraded=AmbiguousPrimary`,
   `RoutingReady=WriteQuarantinedMultipleMasters`, RW Brokers at zero,
   `FencingRequired=MultiplePrimariesObserved`; no winner picked; events
   name both masters.
9. **Manager uncertainty** — `unknown` / ha-status unavailable /
   conflicting / timeout-while-Running: each non-authoritative, never
   `PrimaryResolved=True`.
10. **Planned lifecycle fencing** — `/v1/shutdown` idempotent + durable;
    failure → `FencingFailed`; never reused as split-brain resolution.
11. **Stale write exposure measurement** — long-lived connections;
    partition + failover; measure whether old connections still write to
    the isolated old master; record broker behavior to decide whether
    stronger quarantine is needed.

12. **Write-path quarantine (section 8)**:
    - **Rule 2, outranking member.** Cut off a member that outranks the
      active master. The read-write Brokers reach zero, and no `-rw` write
      is acknowledged after that. The quarantine is released automatically
      once the member returns as a slave. If it returns as master, or no
      member is an active master after the heal, the quarantine stays, with
      `WriteQuarantinedMasterChanged`.
    - **Rule 2, former master.** Cut off a former master that ranks below
      the member that took over, with the Brokers still reaching it.
    - **Rule 2, lower-ranked slave.** Cut off a slave ranked below the
      active master, with and without the Brokers reaching the master, as
      the acceptance criteria of *Naming every unverified member* in
      section 8 state.
    - **No quarantine** for a member that answered once as no active master
      and is probed again (#931), or within the cover of a kubelet-confirmed
      Pod end.
    - **Rule 1.** Two active masters, including two that see each other.
      The quarantine stays until the annotation names it.
    - **No quarantine:** an isolated master with no replacement, as in
      POC-40, while the Operator reaches no active master. When it reaches
      the isolated master, rule 2 quarantines beside it and releases by
      itself after the cut.
    - **Timing against the limits:** measure a master Pod deletion (S03)
      and a rolling update or drain against `failover_limit`, and record a
      master VM power-off (S04) under the decision section 8 asks for.
    - **A recreated member that starts alone,** cut off from its peers,
      stays unverified until it answers without the master role.
    - **Releases:** the release works across an Operator restart; an old
      annotation does not release a later quarantine; a member that became
      unverified after the record was written blocks the release; the
      annotation
      releases a quarantine whose member never returns.
    - **Measured in #115:** that already-open sessions end, and the length
      of the detection window.

### Quarantine edge-case acceptance tests (accepted, not yet executed)

| Fault or race | Required assertion |
| --- | --- |
| Two active masters, including conflicting peer lists | RW endpoints and **new and existing** managed SQL sessions are blocked, without automatic winner selection |
| Former master unreachable or any other member unverified, whatever its rank | Quarantine persists even if TCP Broker probes and Pods appear Ready |
| Slave ranked below the master cut off, Brokers unable to reach the master | Path seen closed earlier than 60 s after the cut; the serving member of each acknowledged write is recorded, and none is acknowledged through the cut-off member after the path is seen closed |
| One isolated master, no active replacement (POC-40) | With no active master observed, preserve the deliberate non-quarantine case and disclose durability exposure; with the isolated master observed as the only active master, rule 2 quarantines and the quarantine is released automatically after the cut |
| Non-master response then Pod UID change, token rejection or role promotion | Stale evidence never releases quarantine |
| Fresh Node Lease, stale Pod status, live process | No invented fencing proof, quarantine stays |
| Verified VM off, out-of-service taint, Pod force-delete and node-local PVC | With one stable active master and authorized taint present through both release passes, prove **automatic fence-assisted release**, no invented role/health, post-fence SQL success, and preserved PVC data |
| Taint added too early | The run's preflight fails; no release is claimed on that taint |
| Return to service (steps 1 to 6) | The barrier is `enforced`, with no read-write Broker Pod and empty `-rw` EndpointSlices, before the taint is removed; it survives an Operator restart between steps 2 and 5; release needs two fresh non-master answers from the returning member; a master claim makes it manual-only; a released annotation does not close the path again |
| Taint removed without the barrier | Rule 2 quarantines on the next pass; the unprotected interval is measured and reported, not claimed safe |
| No active master (POC-60) | No false write readiness; emergency override remains a maintainer decision |
| Two quarantines begin within one second, old annotation persists | Unique tokens; replay does not reopen RW |
| Cluster deleted and recreated with same name but new UID | Old annotation/token cannot release another cluster |
| New unverified member or identity change after an approved request | Rotate persisted approval token bound to the updated member-set revision; old annotation remains inert after restart |
| Conflicting status/Deployment writes and Operator restart | No lost quarantine; no unsafe scale-up or false enforced condition |
| RW replicas requested zero but terminating Broker sessions live | Check actual EndpointSlices and acknowledged SQL after enforcement |
| Operator absent, direct member and unmanaged Broker access | State explicitly which paths are **not** protected |
| Pod deletion (S03) and real VM shutdown (S04) | Record fault/detection/fence/SQL timestamps against the accepted contract, separately |

**Decided in PR #793 (v0.1):** taint-assisted automatic release (option
(b)), the manual return-to-service procedure with its durable barrier, the
random quarantine generation ID with a one-time approval token bound to the
member set, and the S04 contract change to three separate intervals.
**Still open, and not needed for v0.1:** an emergency release with no active
master (the path stays closed), and an automatic return handshake. The
[API types](../../api/v1alpha1/cubridcluster_types.go) define quarantine and
release records; the [release controller](../../internal/controller/quarantine_release.go)
checks the one-time annotation token against the stored member-set revision.
None of this is shown by a docs-only passing workflow: #115 must keep the raw
SQL and fault evidence, including rejected attempts, and not infer safety from Conditions.

## Revisit When

- **Detection window.** Section 8 already expects every write in the
  detection window to be lost. If the window #115 measures is longer than
  a few seconds, the quarantine needs a faster signal than the reconcile
  pass.
- **Verification by a non-master answer fails.** If a member that answered
  without the master role is ever seen as an active master beside the
  member that took over within a pass, section 8's definition of
  unverified must be tightened.
- **Rule 2 for every member fails its criteria.** If the VM-lab runs that
  section 8's *Naming every unverified member* asks for show the path closed
  later than a cut-off lower-ranked member accepts writes, or a stated cost
  is measured far above its estimate, the rule and its costs are decided
  again.
- `fencingPolicy: Automatic` is scheduled → design active fencing with
  strong evidence (e.g. quorum/lease) and prove correctness.
- Broker introspection lets the operator confirm the broker's write
  target reliably (tighten `BrokerPrimaryMismatch` handling).
