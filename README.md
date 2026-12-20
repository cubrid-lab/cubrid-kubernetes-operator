<!-- CUBRID-LAB-ICON:START -->
<p align="center">
  <a href="https://github.com/cubrid-lab/brand"><img src="https://raw.githubusercontent.com/cubrid-lab/brand/e55990a6a0b2c3b0d133985951d41e42b62a8588/dist/icons/cubrid-kubernetes-operator.svg" alt="CUBRID Lab Operator icon (Go)" width="120"></a>
</p>
<!-- CUBRID-LAB-ICON:END -->

# CUBRID Kubernetes Operator

> An experimental Kubernetes-native operator for CUBRID. The initial v0.1 release is standalone-only; CUBRID HA remains research for later releases.

> [!IMPORTANT]
> This project is **early-stage and under active development**.
> It is an experimental project under `cubrid-lab` and is **not yet
> production-ready**. Architecture, implementation and live validation are
> tracked separately in [ROADMAP.md](./ROADMAP.md). It does not replace the
> existing official CUBRID Operator.
> See [Relationship to the existing CUBRID Operator](#relationship-to-the-existing-cubrid-operator).

It reconciles CUBRID Pods, persistent storage, Brokers and client Services,
reports observed health, and checks behavior with real SQL. The project also
researches CUBRID native HA, where CUBRID elects the master and performs
failover; those HA paths are not part of the initial standalone release claim.

New to the project? [docs/architecture/](./docs/architecture/README.md) explains
the architecture with diagrams before you read the design or the code.
For operational inspection, SQL/backup/recovery boundaries and installation
prerequisites, start with the **[pre-release operator guide](./docs/operations/README.md)**.
It is not yet an independently verified installation/recovery runbook (#125/#127).

## Relationship to the existing CUBRID Operator

CUBRID already provides an official Kubernetes Operator,
[CUBRID/cubrid-operator](https://github.com/CUBRID/cubrid-operator). It
deploys CUBRID HA, reports the current master, removes Pods whose Broker is
not listening from Service Endpoints, schedules backups and supports scaling.

This project does not replace it and offers no migration path. It explores
different design and validation questions: a primary resolved only from the
agreeing answers of every member, an authenticated Instance Manager API
instead of `pods/exec`, a separate read-write and read-only Broker tier,
verified backups restored into a new cluster, and failure scenarios checked
with real SQL.

[docs/official-operator-comparison.md](./docs/official-operator-comparison.md)
compares the two at pinned revisions, with the evidence level of each claim,
the open questions and the opportunities to contribute findings upstream.
Measured side-by-side scenarios are tracked in
[#93](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/93).

## What it manages

- `CubridCluster`: a standalone database or a three-member CUBRID HA cluster
  (one active master, two failover-capable slaves), its storage, its Broker
  tier and its client Services. Restore into a new cluster is a bootstrap
  mode of it (`spec.bootstrap.recovery`).
- `CubridBackup`: a backup of a member to object storage.

The API version is `v1alpha1` and may change between alpha revisions
([docs/compatibility.md](./docs/compatibility.md)). A later build never
silently reinterprets or destroys the stored data of a cluster an earlier
one created, and migrates none automatically; what else it promises is in
[docs/governance.md](./docs/governance.md#existing-clusters-across-operator-builds-800). The v0.1 scope, what is
implemented and what has been validated, and at which level, are in
[ROADMAP.md](./ROADMAP.md). CUBRID engine-version migration is out of scope
for the first release (ADR-0009).

## A minimal example (not for production)

A single-member cluster, from
[`config/samples/database_v1alpha1_cubridcluster.yaml`](./config/samples/database_v1alpha1_cubridcluster.yaml):

```yaml
apiVersion: database.cubrid.io/v1alpha1
kind: CubridCluster
metadata:
  name: cubridcluster-sample
spec:
  version: "11.4"
  databases:
    - name: appdb
  topology:
    promotableMembers: 1
    readReplicas: 0
  highAvailability:
    enabled: false
  storage:
    data:
      size: 1Gi
```

Installing the CRDs and the Operator (`make install`, `make deploy IMG=...`)
and the prerequisites they assume are described in
[section 2 of the operator guide](./docs/operations/README.md#2-install-and-verify-sql--candidate-procedure-not-yet-signed-off).
Use a disposable cluster: these targets are not a validated release
installer.

## Client endpoints

Applications connect through Brokers, never to a DB Pod directly
([ADR-0002](./docs/adr/0002-broker-routing.md)). Every `CubridCluster`, HA or
standalone, gets two Services:

```mermaid
flowchart TD
    A["Application"] -->|Reads and writes| W["RW Service · TCP 33000"]
    A -->|Read-only access| R["RO Service · TCP 33001"]
    W --> WB["CUBRID RW Brokers"]
    R --> RB["CUBRID RO Brokers"]
    WB -->|Locate writable server| D["CUBRID database members"]
    RB -->|Read queries| D
```

| Service | Port | HA cluster | Standalone cluster |
|---|---|---|---|
| `<cluster>-rw` | 33000/TCP | reads and writes on the current master | reads and writes on the one server |
| `<cluster>-ro` | 33001/TCP | reads; writes refused with `-581` | reads of the same one server, not a replica; writes refused with `-581` |

The standalone behavior is that of POC-33 in
[docs/poc/RESULTS.md](./docs/poc/RESULTS.md). The `BrokerReady`,
`WriteEndpointReady`, `ReadEndpointReady` and `RoutingReady` Conditions say
whether the Brokers are available
([docs/observability.md](./docs/observability.md#conditions)); they do not
prove that a client can run SQL.

## v0.1 standalone release scope

<a id="v01-release-scope-and-known-ha-limitations"></a>

**v0.1 is standalone-only, not released and not production-ready**
([maintainer decision of 2026-12-16 UTC](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/308#issuecomment-7774446264)). The v0.1 claim covers one CUBRID
member with no slaves: the managed `-rw` and `-ro` Broker Services, cluster
create and delete, volume retention, DBA authentication, a full backup and its
restore into a new standalone cluster, and status that reports what was
observed. A release candidate must still pass the applicable scenarios on the
pinned CUBRID 11.4.x/amd64 reference lab and an independently reproduced
runbook. The schedule and the status of each item are in
[ROADMAP.md](./ROADMAP.md#minimum-scope-delivery-reset--2026-12-16-utc); this
README repeats no dates. The [standalone release profile](./docs/testing/standalone-release-profile.md)
is the proposed replacement qualification path and remains No-Go until all of
its required evidence is available. The [original HA scenario contract](./docs/testing/scenario-contract.md#v01-candidate-acceptance--2026-11-21-decision)
continues to judge historical results; no date waives incomplete evidence or
authorizes a lab fault or a release.

- **API group:** `database.cubrid.io` is not proven owned by this project
  ([#20](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/20)).
  The v0.1 experimental API may need a breaking CRD recreation in a later
  version; do not assume an in-place upgrade.

### HA limitations (HA is targeted at v0.2, not claimed in v0.1)

The Operator also implements an HA cluster of one master and two slaves, with
native CUBRID failover, managed write quarantine, member rebuild and rejoin
handling. None of it is part of the v0.1 claim: HA, failover, write
quarantine, member rebuild, rejoin, network-partition and VM-fault
qualification are targeted at v0.2. Whoever runs an HA cluster today should
read the following limits, which are not guarantees of zero data loss or of
general CUBRID HA safety. Where they say a scenario is mandatory or required,
they describe what qualifying an HA cluster needs, not the standalone v0.1
claim:

- **Actual VM power loss (S04):** the required outcome is observed role and
  managed-routing recovery. Recovery time and acknowledged-write loss are
  measured and disclosed, not judged against the earlier 30-second limit.
  With the pinned engine's default `ha_copy_log_timeout=5`, a stalled
  `copylogdb -m sync` can stop copying while the master continues to
  acknowledge commits. An induced copier-stall + VM-off run found **13
  acknowledged writes absent from the promoted master** ([#1035](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/1035),
  [POC-69](./docs/poc/poc69/README.md)). Do not treat a healthy role or
  `Ready=True` as durable replication evidence.
- **Network partitions / repeated failover (S07–S08):** write quarantine is
  **best-effort isolation of the Operator-managed `-rw` Broker path**, not
  database-process fencing. Each candidate run must measure time to actual
  closure (Brokers, Endpoints and SQL), and independently establish **no
  acknowledged writes after that closure** on new and established sessions.
  During earlier partition/heal trials a higher-ranked member lacked up to
  **73 writes already acknowledged before closure** ([#702](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/702)).
  The Operator cannot prevent native heartbeat promotion or guarantee that
  every acknowledged write survives it; directly connected database clients
  are outside managed `-rw` isolation.
- **Graceful primary Pod deletion (S03):** abrupt-failure variants remain
  mandatory, but the graceful variant's recovery time and the cause of its
  unnecessary quarantine are published as measured limitations ([#938](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/938)),
  without converting other safety failures to passes.
- **Recovery:** explicitly authorized rebuild onto verified replacement storage
  (S10, [rebuilding a member](./docs/observability.md#rebuilding-a-member))
  remains mandatory. Automatic rejoin/adoption of potentially divergent
  retained data (S09) and automatic adoption of old HA PVCs on cluster
  recreation ([#798](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/798))
  are deferred to v0.2. Preserve original volumes and follow the reviewed
  [manual export procedure for retained volumes](./docs/operations/retained-volume-recovery.md);
  an accepted rebuild request alone does not authorize deleting data.

The earlier Kind regression for observing/enforcing quarantine under denied
child writes ([#949](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/949))
has been completed; it is **not** proof of VM partition durability. Historical
failed SQL/VM runs remain recorded and must never be relabelled as successful.
The mandatory candidate matrix, observational results and current test-harness
alignment gaps are tracked in the scenario contract.

## Security limitations

- **The DBA password is empty unless the cluster names one.** A standalone or
  an HA cluster can take its DBA password from a Secret with
  `spec.dbaPasswordSecretRef`
  ([docs/operations/dba-password.md](./docs/operations/dba-password.md)).
  Every other database is created with an empty DBA password (#801), so
  every client the Broker NetworkPolicy admits can connect to it as `dba`.
  The password of a running HA cluster is changed by hand on every member
  and then in the Secret
  ([the supported procedure](./docs/operations/dba-password.md#changing-the-password-of-a-running-ha-cluster));
  HA, and so this procedure, is not part of the v0.1 standalone claim.
  The Operator never applies a changed Secret value itself: it checks every
  member and reports a value that is not every member's password as
  `DBAPasswordRotationUnsupported`.
- **No traffic is encrypted:** not between clients and Brokers, Brokers and
  the database, members, or the Operator and the Instance Manager. The
  Instance Manager requires a bearer token.
- **NetworkPolicies are enforced only by a network plugin that implements
  them**, and they are not authentication. The namespace is the trust
  boundary: restrict who can create Pods in the cluster's and the
  Operator's namespaces.

Do not expose this configuration to untrusted networks or production data.
[docs/operations/network-access.md](./docs/operations/network-access.md) has
the policies and their limits.

## Operating a cluster

These pages hold the details that used to be in this README:

- [Manager watch namespace and scoped RBAC](./docs/operations/watch-namespace.md):
  `--watch-namespace`, what the manager caches, and the Role a restricted
  candidate needs.
- [Network access](./docs/operations/network-access.md): the two ingress
  NetworkPolicies per cluster, `spec.networkPolicy`, and their limits.
- [Member placement](./docs/operations/member-placement.md):
  `spec.placement.memberSpread`, its default for new and older clusters, and
  the `MemberPlacement` Condition.
- [Voluntary disruption](./docs/operations/voluntary-disruption.md): the
  PodDisruptionBudgets and what a node drain can take.
- [DBA password](./docs/operations/dba-password.md): giving a standalone
  or an HA cluster its DBA password from a Secret, what the cluster reports, and what
  is not supported.

## Contributing

We welcome bug reports, reproducible installation feedback, documentation,
tests and focused fixes. Start with [CONTRIBUTING.md](./CONTRIBUTING.md),
search issues and open PRs, and confirm the scope on an issue before coding.
Core API, HA safety and recovery changes require design agreement.

## Documentation

- [docs/operations/](./docs/operations/README.md) — pre-release operational
  inspection, safe diagnostics, backups/recovery boundaries, evidence requirements
  and unverified procedures; **not a production runbook**
- [docs/architecture/](./docs/architecture/README.md) — the architecture in
  diagrams: where the Operator runs, what it reconciles, how clients reach
  the database, who handles a failure and what a node drain may take; start
  here
- [DESIGN.md](./DESIGN.md) — architecture and design principles
- [ROADMAP.md](./ROADMAP.md) — delivery scope, stages and validation status
- [docs/adr/](./docs/adr/) — architecture decision records
- [CONTRIBUTING.md](./CONTRIBUTING.md) — how to contribute and the ADR process
- [docs/compatibility.md](./docs/compatibility.md) — support matrix and cluster providers
- [docs/official-operator-comparison.md](./docs/official-operator-comparison.md) — differences from the official CUBRID Operator, with sources
- [docs/governance.md](./docs/governance.md) — Apache-2.0 terms, maintainer responsibilities and API-group decision
- [docs/observability.md](./docs/observability.md) — Conditions, Events and metrics the Operator reports
- [docs/testing/scenario-contract.md](./docs/testing/scenario-contract.md) — the failure scenarios, their checks and time limits
- [docs/poc/RESULTS.md](./docs/poc/RESULTS.md) — manual engine experiments behind the design

## License

Project-authored source and documentation are licensed under
[Apache License 2.0](./LICENSE), unless a file states otherwise. Dependencies,
container images and third-party material retain their own terms. The license
does not grant rights to CUBRID trademarks. See the
[third-party inventory](./docs/third-party-material.md).
