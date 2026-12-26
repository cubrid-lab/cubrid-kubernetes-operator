# Operator operations — pre-release reference guide

> [!WARNING]
> **Experimental, not production-ready.** This guide describes the current
> `main` API and safe inspection steps. It is **not yet a validated installation,
> restore or recovery runbook** for a supported release. The procedures must be
> reproduced against one pinned release candidate by an independent maintainer
> before #125/#127 can be closed. Do not use these commands as authorization
> to modify, delete or rebuild a database with valuable data.

This is the short operational entry point. Detailed engineering and test
contracts remain in [the architecture](../architecture/README.md),
[compatibility matrix](../compatibility.md),
[scenario contract](../testing/scenario-contract.md) and
[validation inventory](../../ROADMAP.md). A passing unit/Kind test is not
evidence of a real VM failure or a safe manual split-brain recovery.

## Procedures and where they are

Every procedure below is **proposed**: it was written from the source, the
CRD schemas, the samples and the tests of the repository, and has not been
followed end to end on a cluster by a maintainer other than its author
(#127). None of them was executed on a cluster while it was written.

| Task | Procedure | Notes |
|---|---|---|
| Install the Operator and create a standalone or HA cluster | [Install and verify SQL](#2-install-and-verify-sql--candidate-procedure-not-yet-signed-off), [HA cluster](#create-a-three-member-ha-cluster) | The HA cluster is outside the v0.1 standalone claim (targeted at v0.2) |
| Check SQL access through the `-rw` and `-ro` Services | [Check access through the Broker Services](#check-access-through-the-broker-services) | Uses the client of the Kind end-to-end test |
| Create a backup | [Create a backup](backup-restore.md#6-procedure-create-a-backup) | |
| Restore into a new cluster | [Restore into a new cluster](backup-restore.md#7-procedure-restore-into-a-new-cluster) | No in-place restore exists |
| Check a member that restarted on its own volume | [Check a member after its Pod restarted](#check-a-member-after-its-pod-restarted) | Read-only, plus one marker row |
| Rebuild a member whose volume was lost | [Rebuilding a member](../observability.md#rebuilding-a-member) | HA only; outside the v0.1 standalone claim (targeted at v0.2). Deletes the member's claim; UID-guarded. Needs a manual release of the write quarantine first; an Operator restart or leader change during the rebuild withdraws it (restore not started) or fails it (restore started) |
| Upgrade or restart the Operator | [Upgrade note in ADR-0005 section 8](../adr/0005-failover-split-brain.md#8-write-path-quarantine-policy-113) | Read it first: writes through `-rw` can be refused, a manual release's exemption ends and a running rebuild can fail |
| Release a write quarantine by hand | [Manual release](../observability.md#manual-release) | HA only; outside the v0.1 standalone claim (targeted at v0.2). Accepts that acknowledged writes may be lost |
| Recover data from retained volumes of a deleted HA cluster | [Retained-volume recovery](retained-volume-recovery.md) | |
| Uninstall | [Uninstall](#uninstall) | Deleting the CRDs deletes every cluster and backup |
| Delete kept claims | [Deleting kept claims safely](data-retention.md#deleting-kept-claims-safely) | UID-guarded |
| Recover from a split brain by hand | **Not supported.** Fence the members, keep every volume and ask a maintainer ([section 3](#3-diagnose-access-and-native-ha-without-intervening-in-election)) | The Operator never picks a winner between diverged data |

## Where the current evidence stands

| Operation | Current documentation/evidence | Still required before supported use |
|---|---|---|
| Standalone/HA startup and SQL through Brokers (HA startup is outside the v0.1 standalone claim, targeted at v0.2) | Kind S00–S02, HA bootstrap, some installed lab runs ([inventory](../../ROADMAP.md#implementation-and-validation-inventory)) | Pin the exact candidate and environment; independently reproduce installation from this guide (#125/#127) |
| Native CUBRID master failover and Broker reconnection (HA; outside the v0.1 standalone claim, targeted at v0.2) | Kind S03/S06; native-HA Docker POCs | VM fault and application SQL histories on the candidate (#115/#126) |
| Managed write quarantine (HA; outside the v0.1 standalone claim, targeted at v0.2) | The Operator scales the read-write Brokers to zero on a second active master or any unverified member, whatever its rank, beside one active master. The unverified-member quarantine releases automatically only after [fresh verification](../observability.md#the-write-quarantine). An administrator releases any quarantine by setting `database.cubrid.io/release-write-quarantine` to the current `status.writeQuarantine.releaseToken`, after fencing the recorded members and accepting that acknowledged writes may be lost; it is refused without exactly one active master ([manual release](../observability.md#manual-release)). Editing `status.writeQuarantine` by hand does not release it. Restrict `update`/`patch` on `cubridclusters` to administrators; the actor is in the API audit log. A member whose Node carries the administrator's `node.kubernetes.io/out-of-service:NoExecute` taint, added only after the VM was verified powered off, counts as fenced for the unverified-member release checks ([release on an out-of-service taint](../observability.md#release-on-an-out-of-service-taint)); before removing the taint, set `database.cubrid.io/return-to-service` to the member and require `status.writeQuarantine.enforcedTime` on the new `WriteQuarantinedMemberReturning` quarantine, with `returningMember` set to that member and the `generationID` created for this request ([return to service](../observability.md#return-to-service)). Write refusal through `-rw` after a force-deleted master Pod was seen in one Kind run; the taint release and the return to service are unit/envtest only ([inventory](../../ROADMAP.md#implementation-and-validation-inventory)) | Kind and VM-lab runs (S07–S08); new/existing connection evidence #115 |
| Backup and restore into a **new** cluster | S11/S12 installed-lab evidence, with documented unsuccessful/blocked variants | Repeat exact candidate-specific source, artifact, failure and data checks (#121/#126/#127) |
| Retained-volume rejoin and PVC-loss rebuild (HA; outside the v0.1 standalone claim, targeted at v0.2) | A member that holds suspect data stays held; explicit, token-approved replacement-storage rebuild (S10) is implemented and was run on the VM lab. Automatic rejoin of retained data (S09) and adoption of old volumes (#798) are not provided ([ROADMAP](../../ROADMAP.md#implementation-and-validation-inventory)) | Candidate-pinned S10 SQL and volume evidence, and an independent recovery procedure (#118) |
| Voluntary node drain (HA drain qualification is outside the v0.1 standalone claim, targeted at v0.2) | [Accepted policy](../architecture/voluntary-disruption.md); PDB and Broker placement objects implemented with envtest coverage and VM-lab drain runs | The node drain lane (S15) ran on the VM lab, for a slave's node and the master's node: a cordon plus the Eviction API for the cluster's Pods, held about 12 s, on a three-worker layout with no spare node (#614, #90). A whole-node `kubectl drain`, a spare-node layout and a longer cordon were not run; a candidate-pinned run is still required |

The status above is a **navigation summary**, not certification. The
[ROADMAP inventory](../../ROADMAP.md#implementation-and-validation-inventory)
owns changing implementation/evidence status; each scenario has its own raw
result and validation level.

## Known limitations

These limits apply to the reference configuration: a three-member HA cluster
on the three-VM k3s lab, `local-path` volumes, CUBRID 11.4.7.1995. They
describe present behavior. Every limit below except the one on `local-path`
concerns HA, which is outside the v0.1 standalone claim and targeted at v0.2. The [README](../../README.md) states the proposed
v0.1 claim and [ROADMAP.md](../../ROADMAP.md) holds the status of each item.

- **Acknowledged writes can be lost while slaves are not copying the log
  ([#1035](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/1035)).**
  With the engine's default `ha_copy_log_timeout=5`, which the Operator does
  not change, the master stops waiting for a stalled log copier after about
  5 s and acknowledges commits without that slave. If the master is then lost,
  those writes are missing on the promoted master. An induced copier stall
  followed by a VM power-off lost 13 acknowledged writes on the VM lab. The
  Operator reports a slave (`ReplicationHealthy=False`, reason
  `LogCopyStalled`, so `HAReady=False`) only after its copy of the master's
  log has not grown for 60 s while pages wait, and it changes nothing. Commits
  acknowledged before that report are exposed; in the #1035 run no condition
  fired before the power-off. A healthy role or `Ready=True` is not evidence
  that a commit was replicated. The issue is closed as a
  disclosed limit under the 2026-11-21 v0.1 scope decision
  ([scenario contract](../testing/scenario-contract.md#v01-candidate-acceptance--2026-11-21-decision)),
  not as a fix; the engine measurement is [POC-69](../poc/poc69/README.md).
- **A slave can miss transactions the new master has after a master VM power
  loss ([#1034](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/1034)).**
  On the VM lab, 2 of 9 power-off runs ended with one slave missing a
  transaction that was in flight when the master's VM went down, with an
  unknown client outcome. The cluster stayed `Ready`, and the Operator did
  not report the divergence or repair it. The cause (an applier lock on the
  slave) is a hypothesis that was not confirmed. The induced copier-stall
  reproduction left 697 acknowledged writes missing on one slave. No fix is in place and the cause is unconfirmed. Compare the members' data after a VM power loss
  before trusting a later failover.
- **A graceful master Pod deletion can close the write path for tens of
  seconds ([#938](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/938)).**
  On Kind, CUBRID failed over in 1.9 s, but the Operator then started an
  unnecessary write quarantine on the restarted former master and `-rw`
  refused writes for another 28 s. Seen once in 21 compared runs.
- **A write quarantine closes only the managed `-rw` path.** It is not
  fencing of the database processes, and it cannot prevent native heartbeat
  promotion or the loss of writes acknowledged before it closed (up to 73 in
  partition trials, [#702](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/702)).
  No supported split-brain or in-place recovery procedure exists. Fence the
  members, preserve every volume and ask a maintainer; do not pick a winner
  between diverged data yourself.
- **`local-path` is node-bound and not CSI.** A member's volume stays on its
  node, and CSI behavior is untested.
- **Automatic rejoin of retained data (S09) and adoption of old volumes by a
  recreated cluster ([#798](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/798)) are not provided.** A member that holds
  suspect data stays held until an explicit S10 rebuild. Before a rebuild
  deletes a member's claim, export its volume as in
  [retained-volume recovery](retained-volume-recovery.md).

## 1. Preflight — before touching a cluster

Collect the exact **context, namespace, cluster name, manager and Instance
Manager image digests, source commit, CUBRID engine build, Kubernetes version,
storage driver/StorageClass and available evidence destination**. Check
[compatibility](../compatibility.md) for the narrow intended v0.1 target.
A local-path volume is node-bound and **not CSI**. It is the storage of the
experimental v0.1 reference environment (the three-VM k3s lab); CSI behavior
is untested.
Choose `spec.storage.data.size` before creating the cluster; it cannot be
changed afterwards. [Sizing a member's data volume](data-volume-sizing.md)
gives the rule and the measured log growth it is based on.

Use an explicitly selected kubeconfig/context. The following commands are
**read-only** and may be used to gather a baseline once `NS` and
`CLUSTER` have been set to an existing cluster:

```sh
kubectl config current-context
kubectl cluster-info
kubectl version
kubectl get nodes -L kubernetes.io/arch    # node count, readiness and architecture
kubectl get storageclass                   # name, provisioner, reclaim policy, default class
NS="<namespace>"
CLUSTER="<cubridcluster-name>"
kubectl -n "$NS" get cubridcluster "$CLUSTER" -o yaml
kubectl -n "$NS" get pods -l "app.kubernetes.io/instance=$CLUSTER" -o wide
kubectl -n "$NS" get svc "$CLUSTER-rw" "$CLUSTER-ro" -o wide
kubectl -n "$NS" get pdb
kubectl -n "$NS" get pvc
```

The image a Pod specification names can be a tag; the digest a running
container actually uses is reported by the container runtime in the Pod's
`status.containerStatuses[].imageID` (Kubernetes `ContainerStatus` API). These
reads are also read-only. The first prints the manager Pod's container
images (label `control-plane: controller-manager` from
[`config/manager/manager.yaml`](../../config/manager/manager.yaml)); the second
prints each database member's `cubrid` container, which runs the Instance
Manager image (label `app.kubernetes.io/component: database`, set by
`labelsFor` in
[`cubridcluster_controller.go`](../../internal/controller/cubridcluster_controller.go)):

```sh
kubectl -n cubrid-kubernetes-operator-system get pods -l control-plane=controller-manager \
  -o jsonpath='{range .items[*]}{.metadata.name}{range .status.containerStatuses[*]}{"\t"}{.name}{"\t"}{.image}{"\t"}{.imageID}{end}{"\n"}{end}'
kubectl -n "$NS" get pods -l "app.kubernetes.io/instance=$CLUSTER,app.kubernetes.io/component=database" \
  -o jsonpath='{range .items[*]}{.metadata.name}{range .status.containerStatuses[*]}{"\t"}{.name}{"\t"}{.image}{"\t"}{.imageID}{end}{"\n"}{end}'
```

Record `imageID` as printed, and compare only `imageID`: the `.image` column
can print the runtime's local image ID (`sha256:…`), which is not the
digest. The runtime may write `imageID` in another form than
the Pod specification's reference (for example `<repository>@sha256:<digest>`);
compare the `sha256:` digest with the intended one and record a difference
instead of treating it as a match. An empty value means the container has not
started, not a digest.

Confirm those commands resolve the *intended* cluster before taking any
action. Capture evidence without dumping tokens, Secrets, passwords,
connection strings or unredacted application data. The Operator's
`status.currentPrimary` is an **observation**, never authority to elect
or fence a master. For a **three-member HA cluster**, check
`status.lastObservedTime` for freshness; this field records an HA role
observation and may be unset for a standalone cluster
([observability](../observability.md#freshness)).

**Security boundary:** in current `v1alpha1`, SQL/Broker and Operator-to-
Instance-Manager traffic are not encrypted, and newly created CUBRID
databases use an **empty DBA password** unless the cluster names one in a
Secret ([DBA password](dba-password.md)).
Ingress NetworkPolicies are not
database authentication and work only with an enforcing CNI. Restrict
who can create Pods in admitted namespaces. Do not expose this experimental
configuration to untrusted networks or production data
([network access](network-access.md)).

## 2. Install and verify SQL — candidate procedure, not yet signed off

> [!NOTE]
> Proposed: not yet followed end to end by a maintainer other than the
> author (#127). Nothing in this section has been run on a cluster as
> written. Do not read it as validated.

The repository has `make install` (CRDs only), `make deploy` (CRDs, RBAC and
the manager) and `make build-installer` (the same objects as one file,
`dist/install.yaml`). All of them use the active kubectl context; none locks
the context or installs atomically. The default Instance Manager image is a
development reference, so supplying only `IMG=` does **not** pin both runtime
images: give `IM_IMG=<Instance Manager image>` to `make deploy`, which sets
the manager's `--instance-manager-image`. `make build-installer` always sets
it, by default to `<registry>/instance-manager:<tag>` of
`IMG=<registry>/manager:<tag>`; an `IMG` without a tag or pinned by digest
needs `IM_IMG`.

### Prerequisites

- A disposable, explicitly authorized candidate environment and its context
  (see [section 1](#1-preflight--before-touching-a-cluster)); never a
  cluster that holds valued data.
- A checkout of the candidate commit, with Go and network access (`go.mod`
  names the Go version and the `toolchain`; an installed Go of 1.21 or later
  downloads that toolchain unless `GOTOOLCHAIN=local` is set): the
  Makefile downloads `kustomize` and `controller-gen` into `bin/` and
  regenerates manifests before `deploy` and `build-installer`.
- A manager image and an Instance Manager image that the cluster's nodes
  can pull, built from that same commit and identified by tag or digest
  (`make docker-build IMG=...` and `make docker-build-instance-manager
  IM_IMG=...`, then `make docker-push IMG=...` and a push of the Instance
  Manager image, or `kind load docker-image` on Kind), plus image pull
  access.
- A StorageClass that can bind `spec.storage.data.size` volumes. Decide the
  size now; it cannot change ([data volume sizing](data-volume-sizing.md)).
- For an HA cluster, a backup or a restore: an S3-compatible object store
  that the member Pods can reach, a bucket that already exists in it, and an
  access key and secret key that can write to that bucket. The repository
  neither installs nor documents the installation of an object store, and
  the Operator creates no bucket and deletes no object; set the store up, and
  remove backup objects later, with the store's own tools. What the cluster
  needs from it is `spec.objectStorage` in
  [`cubridcluster_types.go`](../../api/v1alpha1/cubridcluster_types.go):
  `endpoint` as `host[:port]` without a scheme, `region` when the store needs
  one, `insecure: true` for plain HTTP on a development store only (the
  member verifies the store's certificate otherwise; see
  [the backup guide, section 1](backup-restore.md#1-identify-the-backup-and-the-recovery-target)),
  `bucket` (required for HA) and `credentialsSecretRef`. The Kind HA bootstrap
  test starts a throwaway S3 mock for itself (`test/e2e/ha_bootstrap_test.go`);
  it keeps nothing and checks no credentials, so it is not a store for this
  procedure.
- A CNI that enforces NetworkPolicy if you rely on the policies
  ([network access](network-access.md)).

### Commands

```mermaid
flowchart TD
    P["Confirm disposable context and both candidate images"] --> I["Install CRDs and deploy the manager"]
    I --> C["Apply the standalone CubridCluster sample"]
    C --> Q{"Member and Broker conditions ready?"}
    Q -->|No| E["Inspect Pods, events and condition reasons"]
    Q -->|Yes| S["Commit and read back a row over TCP"]
    S --> B["Use an application client to check RW writes and RO rejection"]
```

```sh
export IMG="<registry>/manager:<tag>"
export IM_IMG="<registry>/instance-manager:<tag>"
NS="<namespace>"

# The Makefile has no --context option: it uses the current context.
kubectl config use-context "<approved-context>"
kubectl config current-context

```

Then install with one of two options. For the v0.1 standalone release, use
Option B with `INSTALL_PROFILE=standalone`: that profile adds an admission
rule to the `CubridCluster` CRD that refuses HA and any topology other than
one member ([v0.1.0 upgrade notes](../releases/v0.1.0.md#upgrade-notes)).
Option A, and Option B without `INSTALL_PROFILE`, install the `full`
profile, which has no such rule.

Option A deploys straight from the source tree (`full` profile only):

```sh
make deploy IMG="$IMG" IM_IMG="$IM_IMG"
```

Option B renders one file, which you can review, then applies it:

```sh
make build-installer INSTALL_PROFILE=standalone IMG="$IMG" IM_IMG="$IM_IMG"
kubectl apply -f dist/install.yaml
```

Create the namespace and the object-storage Secret (only if you will back up
or restore, or run an HA cluster, which needs `spec.objectStorage.bucket`;
the Secret has the keys `accessKey` and `secretKey`; read the values from the
environment so they stay out of version control, and note that `--from-file`
would keep a trailing newline in the key, which the store then refuses; a
value written with `printf '%s'` to a file has none):

```sh
: "${OBJECT_STORE_ACCESS_KEY:?set it to the store's access key}" "${OBJECT_STORE_SECRET_KEY:?set it to the store's secret key}"
kubectl create namespace "$NS"
kubectl -n "$NS" create secret generic <secret-name> \
  --from-literal=accessKey="$OBJECT_STORE_ACCESS_KEY" \
  --from-literal=secretKey="$OBJECT_STORE_SECRET_KEY"
```

Apply a cluster. For the standalone sample, copy
[`database_v1alpha1_cubridcluster.yaml`](../../config/samples/database_v1alpha1_cubridcluster.yaml),
set the name, and add the `spec.objectStorage` block (`endpoint`, `insecure`
for a development store, `credentialsSecretRef.name`) when the cluster is
the source of backups:

```sh
CLUSTER="cubridcluster-sample"
kubectl -n "$NS" apply -f <your-copy-of-the-sample>.yaml
kubectl -n "$NS" wait cubridcluster/"$CLUSTER" --for=condition=Ready --timeout=10m
# Ready does not include the Brokers; they can follow it by a few seconds.
kubectl -n "$NS" wait cubridcluster/"$CLUSTER" --for=condition=BrokerReady --timeout=5m
kubectl -n "$NS" wait cubridcluster/"$CLUSTER" --for=condition=RoutingReady --timeout=5m
```

#### Create a three-member HA cluster

An HA cluster is outside the v0.1 standalone claim; HA qualification is
targeted at v0.2. The procedure stays here for those who run HA clusters
before then.

The repository has no HA sample. The manifest below follows the API's
validation rules in
[`cubridcluster_types.go`](../../api/v1alpha1/cubridcluster_types.go) and the
cluster the Kind HA bootstrap test creates (`test/e2e/ha_bootstrap_test.go`),
without that test's single-node settings:

- `highAvailability.enabled: true` requires `topology.promotableMembers: 3`,
  and `readReplicas` must be `0`. `highAvailability.enabled` and
  `topology.promotableMembers` cannot be changed after creation.
- An HA cluster requires `spec.objectStorage` with a `bucket`: the first
  database is copied from the member that created it to the other two through
  that bucket. The bucket must already exist and the Secret's credentials must
  be able to write to it; the Operator does not create buckets.
- `spec.placement.memberSpread` left unset is recorded as `Required` for a
  new cluster, so each member needs a schedulable node of its own; with fewer
  than three such nodes a member stays `Pending`
  ([member placement](member-placement.md)). The Kind test sets `Preferred`
  because Kind has one node; do not copy that to the reference layout.
- `spec.storage.retentionPolicy` defaults to `Retain`
  ([data retention](data-retention.md)).

```yaml
apiVersion: database.cubrid.io/v1alpha1
kind: CubridCluster
metadata:
  name: <cluster>
spec:
  version: "11.4"
  databases:
    - name: <database>
  topology:
    promotableMembers: 3
    readReplicas: 0
  highAvailability:
    enabled: true
  storage:
    data:
      size: <size>          # cannot change later; see data-volume-sizing.md
  objectStorage:
    endpoint: <host[:port]>
    insecure: false         # true only for a development store over plain HTTP
    bucket: <existing-bucket>
    credentialsSecretRef:
      name: <secret-name>   # keys accessKey and secretKey
```

```sh
CLUSTER="<cluster>"
kubectl -n "$NS" apply -f <your-ha-cluster>.yaml
kubectl -n "$NS" wait cubridcluster/"$CLUSTER" --for=condition=Ready --timeout=30m
kubectl -n "$NS" get cubridcluster "$CLUSTER" \
  -o jsonpath='{range .status.instances[*]}{.name}{"\t"}{.role}{"\t"}{.ready}{"\n"}{end}'
```

The 30-minute wait is a choice for this procedure, not a bound the Operator
enforces: the HA bootstrap creates the database on one member, backs it up to
the bucket and restores it on each of the other two, and its duration depends
on the store and the volume. `Ready` stays `False` until every member is
recorded as seeded ([Conditions](../observability.md#conditions)). Once one
member is an active master and a member being seeded gives no role, its reason
is the write quarantine's, `WriteQuarantinedMemberUnverified`; otherwise it is
`InstancesNotReady` or `MemberNotSeeded`. Writes through `-rw` are refused
until every member is verified. That quarantine releases automatically while
the same member stays the only active master (seen in unit tests, not measured
on a cluster); **do not release it by hand during the first start**. If its
reason becomes `WriteQuarantinedMasterChanged`, it does not release itself:
keep every volume and ask a maintainer.
A timed-out wait is not a verdict: read `BootstrapReady` and its reason.

Expected result:

- `kubectl get crd cubridclusters.database.cubrid.io cubridbackups.database.cubrid.io`
  lists both CRDs.
- After `kubectl -n cubrid-kubernetes-operator-system rollout status
  deployment/cubrid-kubernetes-operator-controller-manager --timeout=5m`,
  `kubectl -n cubrid-kubernetes-operator-system get deployment
  cubrid-kubernetes-operator-controller-manager` shows `1/1` ready, and
  `kubectl -n cubrid-kubernetes-operator-system get deployment -o yaml` has
  `--instance-manager-image=<your IM_IMG>` in the manager's `args`. Record
  the digests the manager and member Pods actually run with the `imageID`
  reads in [section 1](#1-preflight--before-touching-a-cluster).
- The cluster's `Ready`, `BrokerReady` and `RoutingReady` Conditions are
  `True` (`kubectl -n "$NS" get cubridcluster "$CLUSTER" -o
  jsonpath='{range .status.conditions[*]}{.type}{"\t"}{.status}{"\t"}{.reason}{"\n"}{end}'`),
  the Pod `$CLUSTER-0` is `Ready`, and `status.instances[].role` is
  observed: `unknown` on a standalone member, which has no HA role. A
  three-member HA cluster also needs `HAReady=True`,
  `PrimaryResolved=True` and `ReplicationHealthy=True`
  ([Conditions](../observability.md#conditions)).
- A SQL write and read-back over TCP on a member, as `<db>@<member hostname>`,
  never `<db>@localhost` (the local socket lost sessions in POC-70, #238).
  The table has a primary key because a table without one is not replicated.
  A standalone cluster's one member is `$CLUSTER-0`. On an HA cluster a write
  is accepted only on the master: with `PrimaryResolved=True`, use the member
  that `status.currentPrimary` names, which is an observation, and never
  assume that ordinal 0 is the master. Direct `csql` bypasses the write
  quarantine, which closes only the `-rw` Brokers, so this and every later
  direct write or `DROP TABLE` on this page first checks
  `status.writeQuarantine` and runs nothing when it is set or unreadable. That
  guard is a point-in-time check: it does not stop a quarantine that starts after
  the read and before `csql` connects, and the same limit applies to every other
  direct-write guard on this page. An empty `status.currentPrimary` on an HA
  cluster also stops it:

  ```sh
  MODE=standalone   # set MODE=ha on an HA cluster
  if [ "$MODE" = ha ]; then POD="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.currentPrimary}')"; else POD="$CLUSTER-0"; fi
  if Q="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.writeQuarantine}')" && [ -z "$Q" ] && [ -n "$POD" ]; then
    kubectl -n "$NS" exec "$POD" -c cubrid -- bash -c '
    export PATH="$CUBRID/bin:$PATH"
    csql -u dba -c "CREATE TABLE install_check (id INT PRIMARY KEY, note VARCHAR(40));" "appdb@$(hostname)" &&
    csql -u dba -c "INSERT INTO install_check VALUES (1, '"'"'installed'"'"');" "appdb@$(hostname)" &&
    csql -u dba -c "SELECT id, note FROM install_check;" "appdb@$(hostname)"'
  else
    echo "STOP: nothing was run; a write quarantine is set or could not be read, or no member is named: '$Q' '$POD'"
  fi
  ```

  The last statement prints one row, `1` and `'installed'`. Keep any `-199` or
  `-111` message, even when a row is printed. A
  `NOTIFICATION ... CODE = -971` line before the output is `csql`'s notice
  that it connected, not an error. If the cluster names a DBA
  password Secret, follow [DBA password](dba-password.md) instead of the empty
  password this command assumes. The sample's database is `appdb`; replace
  it with your database name.
- A write through `<cluster>-rw:33000` and a refused write through
  `<cluster>-ro:33001` (refused by the Broker with `-581`, not a connection
  error) with a real client:
  [check access through the Broker Services](#check-access-through-the-broker-services).
  A Pod `Ready` or `RoutingReady=True` alone never proves SQL is writable.

Drop the check table afterwards, unless you need it for the
[restore procedure](backup-restore.md#7-procedure-restore-into-a-new-cluster):

```sh
if [ "$MODE" = ha ]; then POD="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.currentPrimary}')"; else POD="$CLUSTER-0"; fi
if Q="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.writeQuarantine}')" && [ -z "$Q" ] && [ -n "$POD" ]; then
  kubectl -n "$NS" exec "$POD" -c cubrid -- bash -c \
    'export PATH="$CUBRID/bin:$PATH"; csql -u dba -c "DROP TABLE install_check;" "$1@$(hostname)"' _ "<database>"
else
  echo "STOP: nothing was run; a write quarantine is set or could not be read, or no member is named: '$Q' '$POD'"
fi
```

### If it fails

| Seen | Do |
|---|---|
| `make` cannot download or build a tool | Fix network or Go setup; nothing was applied, because rendering failed before `kubectl`. |
| `make deploy` or `build-installer` reports an invalid or underivable Instance Manager image | Set `IM_IMG` explicitly. |
| Manager Pod `ImagePullBackOff` or crash | `kubectl -n cubrid-kubernetes-operator-system describe pod` and `logs`; fix image or pull access, then `make deploy` again, which is idempotent. |
| `Ready=False` with a reason | Read the reason in [observability](../observability.md#conditions) (for example `InstancesNotReady`, `SecretReconcileFailed`, `InvalidClusterName`). Do not delete PVCs or Pods to clear it. |
| A member Pod stays `Pending` | Check the StorageClass, node capacity and `spec.placement.memberSpread` ([member placement](member-placement.md)). |
| The SQL check fails or prints `-199`/`-111` | Record it as `fail`, not `pass`. Keep the output and the member's `$CUBRID/log/server/<db>.err` ([logs](../observability.md#cubrids-own-log-files)). Do not repeat a write whose commit outcome is unknown. |
| You must undo the install | See [uninstall](#uninstall). |

Keep the candidate revision, image digests, SQL acknowledgements and
artifact location together. `not_run` or `blocked` is never `pass`.

**Exit criterion:** a second maintainer performs the entire path from the
document without unstated setup (#127). Until then it is a *candidate*
procedure, not a verified customer installation guide.
For v0.1.0, the maintainer decided on 2026-12-07 UTC on
[#127](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/127#issuecomment-7467885161)
to perform the reproduction personally; that reviewer is not a second person
from outside the project. On 2026-12-25 UTC the maintainer replaced that
personal run, for v0.1.0, with an automated run that the maintainer reviews
([reproduction kit, section 0](../testing/v0.1-reproduction-kit.md#0-who-reproduces-and-what-it-can-and-cannot-claim)).
This criterion is therefore not met in its original sense: no person has
followed the path by hand. The release notes and the final review must
disclose that limitation.

### Check access through the Broker Services

> [!NOTE]
> Proposed: not yet followed end to end by a maintainer other than the
> author (#127). Nothing here has been run on a cluster as written. The
> client script is the one the Kind end-to-end tests run against a standalone
> cluster (S00, `test/e2e/s00_test.go`) and an HA cluster
> (`test/e2e/ha_bootstrap_test.go`); this page changes only its namespace,
> image pull policy and password source.

This check uses the CUBRID driver for Python, `pycubrid`, from a Pod: it
commits a row through `<cluster>-rw` (port 33000), reads it back through
`<cluster>-ro` (port 33001), and expects a write through `<cluster>-ro` to be
refused with the read-only Broker's error `-581`. `broker_tester` is not used
because its statements do not persist ([POC-8](../poc/RESULTS.md)).

**Prerequisites.**

- The cluster is `Ready` with `WriteEndpointReady=True`, and on HA
  `PrimaryResolved=True` with no `status.writeQuarantine`
  ([section 3](#3-diagnose-access-and-native-ha-without-intervening-in-election)).
- The client Pod may reach the Broker ports. Unless
  `spec.networkPolicy.clients` is set, the `<cluster>-broker` NetworkPolicy
  admits every Pod of the cluster's namespace, so run the Pod there. When
  `clients` is set it **replaces** that default: run the Pod in a namespace
  or with labels the list admits (the end-to-end tests use a separate
  namespace listed by `kubernetes.io/metadata.name`)
  ([network access](network-access.md)).
- The nodes can pull `docker.io/library/python:3.12-slim`, and the Pod can
  reach the Python package index to install `pycubrid==1.9.0`. The Kind tests
  preload the image; without either, the check is `blocked`, not `fail`.
- The Pod sets no `securityContext` and runs as the image's root user. A
  namespace that enforces the `restricted` Pod Security level refuses it; use
  a namespace that admits it and that the Broker policy admits.
- No table named `broker_check` exists in the database; the script creates it.

Write this manifest to a file, replacing `<cluster>`, `<cluster-namespace>`
and `<database>`:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: broker-client
spec:
  restartPolicy: Never
  containers:
    - name: client
      image: docker.io/library/python:3.12-slim
      imagePullPolicy: IfNotPresent
      env:
        - {name: RW_HOST, value: "<cluster>-rw.<cluster-namespace>.svc"}
        - {name: RO_HOST, value: "<cluster>-ro.<cluster-namespace>.svc"}
        - {name: DATABASE, value: "<database>"}
        - {name: PIP_DISABLE_PIP_VERSION_CHECK, value: "1"}
        # With spec.dbaPasswordSecretRef, read the same Secret key (the Secret
        # must be in the Pod's namespace):
        # - name: DBA_PASSWORD
        #   valueFrom: {secretKeyRef: {name: <secret>, key: <key>}}
      command: ["sh", "-c"]
      args:
        - |
          set -e
          pip install --quiet --no-cache-dir pycubrid==1.9.0
          python - <<'PY'
          import os, sys, time
          import pycubrid

          db = os.environ["DATABASE"]
          pw = os.environ.get("DBA_PASSWORD", "")

          def connect(host, port):
              return pycubrid.connect(host=host, port=port, database=db, user="dba", password=pw)

          rw = connect(os.environ["RW_HOST"], 33000)
          cur = rw.cursor()
          cur.execute("CREATE TABLE broker_check (id INT PRIMARY KEY, marker VARCHAR(32))")
          cur.execute("INSERT INTO broker_check VALUES (1, 'through-rw')")
          rw.commit()
          rw.close()
          print("write through -rw committed")

          rows = None
          for attempt in range(60):
              try:
                  ro = connect(os.environ["RO_HOST"], 33001)
                  cur = ro.cursor()
                  cur.execute("SELECT id, marker FROM broker_check")
                  rows = cur.fetchall()
                  if rows:
                      break
                  ro.close()
              except Exception as exc:  # the table may not have replicated yet
                  print("read through -ro, attempt", attempt, ":", exc)
              time.sleep(2)
          if not rows or rows[0][1] != "through-rw":
              sys.exit("the row written through -rw was not read through -ro: %r" % (rows,))
          print("read through -ro:", rows)

          try:
              cur.execute("INSERT INTO broker_check VALUES (2, 'through-ro')")
              ro.commit()
          except Exception as exc:
              # The read-only Broker's refusal, not any failure (POC-22, POC-33).
              if getattr(exc, "errno", None) != -581:
                  sys.exit("a write through -ro failed, but not as a refused update: %r" % (exc,))
              print("write through -ro refused:", repr(exc))
          else:
              sys.exit("a write through -ro was accepted")
          print("BROKER-CHECK-OK")
          PY
```

**Commands.**

```sh
CLIENT_NS="$NS"        # or the namespace spec.networkPolicy.clients admits
# A Pod that failed once does not restart. Keep what an earlier run recorded, then delete it:
kubectl -n "$CLIENT_NS" get pod broker-client -o jsonpath='{.status.phase}{"\n"}' 2>/dev/null &&
  kubectl -n "$CLIENT_NS" logs broker-client > "broker-client-$(date -u +%Y%m%dT%H%M%SZ).log" 2>&1
kubectl -n "$CLIENT_NS" delete pod broker-client --ignore-not-found
kubectl -n "$CLIENT_NS" apply -f <your-broker-client>.yaml
kubectl -n "$CLIENT_NS" get pod broker-client -w     # until Completed or Error; stop with Ctrl-C
kubectl -n "$CLIENT_NS" logs broker-client
kubectl -n "$CLIENT_NS" get pod broker-client -o jsonpath='{.status.containerStatuses[0].imageID}{"\n"}'   # the python image digest this run used
```

`python:3.12-slim` is a tag that can move, so record the printed digest with
the log; it is not pinned to the candidate.

**Expected result.** The Pod ends `Completed` (phase `Succeeded`), and its
log has, in this order, `write through -rw committed`, `read through -ro:`
with the row `(1, 'through-rw')`, `write through -ro refused:` with the
`-581` error, and `BROKER-CHECK-OK`. The end-to-end tests then require
`BrokerReady`, `WriteEndpointReady` and `ReadEndpointReady` (and, for a
standalone cluster, `RoutingReady`) to be `True`.

On a standalone cluster `-ro` reads the same single server, not a replica. On
HA the read may go to a slave, so the script retries the read for about two
minutes while the row replicates.

**Clean up.** Delete the Pod, then drop the table on the member that accepts
writes (`$CLUSTER-0` for a standalone cluster, the member in
`status.currentPrimary` for HA), over TCP:

```sh
kubectl -n "$CLIENT_NS" delete pod broker-client
MODE=standalone   # set MODE=ha on an HA cluster
if [ "$MODE" = ha ]; then POD="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.currentPrimary}')"; else POD="$CLUSTER-0"; fi
if Q="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.writeQuarantine}')" && [ -z "$Q" ] && [ -n "$POD" ]; then
  kubectl -n "$NS" exec "$POD" -c cubrid -- bash -c \
    'export PATH="$CUBRID/bin:$PATH"; csql -u dba -c "DROP TABLE broker_check;" "$1@$(hostname)"' _ "<database>"
else
  echo "STOP: nothing was run; a write quarantine is set or could not be read, or no member is named: '$Q' '$POD'"
fi
```

**If it fails.**

| Seen | Do |
|---|---|
| `ImagePullBackOff`, or `pip install` fails | The client could not start; record `blocked`, not a database result. Provide the image or package index and run it again. Nothing was written. |
| Connecting to `-rw` times out or is refused | Check that the namespace is admitted ([network access](network-access.md)), that `<cluster>-rw` has endpoints, and the cluster's `RoutingReady` and `status.writeQuarantine` ([section 3](#3-diagnose-access-and-native-ha-without-intervening-in-election)). |
| `CREATE TABLE` fails because `broker_check` exists | An earlier run left it. Read it, then drop it as in the clean-up step before running again. |
| `the row written through -rw was not read through -ro` | On HA, read `ReplicationHealthy` and `status.instances[].replication`. Record `fail`; do not repeat the write, whose commit was acknowledged. |
| `a write through -ro failed, but not as a refused update`, or `a write through -ro was accepted` | Record `fail` with the full log and ask a maintainer. |
| A `-199` or `-111` error | Record it, even when the script later succeeds ([section 5 of the backup guide](backup-restore.md#5-establish-a-usable-restore-independently)). |

## 3. Diagnose access and Native HA without intervening in election

Use the following read-only checks to distinguish Broker availability from HA write quarantine.

```mermaid
flowchart TD
    W["Write through the RW Service fails"] --> Q{"Active write quarantine in cluster status?"}
    Q -->|Yes| E{"enforcedTime recorded?"}
    E -->|No| P["Inspect remaining RW Broker Pods and endpoints"]
    E -->|Yes| H["Read quarantine reason and release criteria"]
    Q -->|No| B["Inspect RW Broker readiness and Service endpoints"]
    B --> R["Check fresh member roles and the client SQL error"]
    H --> D["After authorized recovery, compare acknowledged writes with stored rows"]
```

For an existing, explicitly selected namespace and cluster:

```sh
kubectl -n "$NS" describe cubridcluster "$CLUSTER"
kubectl -n "$NS" get endpointslices -l "kubernetes.io/service-name=$CLUSTER-rw"
kubectl -n "$NS" get endpointslices -l "kubernetes.io/service-name=$CLUSTER-ro"
kubectl -n "$NS" get pods -o wide
kubectl -n "$NS" get events --sort-by=.lastTimestamp
```

Read `status.instances[].role` and its observation age before drawing
conclusions. Distinguish *Operator cannot observe a member* from *CUBRID
reports a definite role*, and distinguish either from an **actual SQL
connection/commit**. The Operator does **not** set `role=master` labels
to steer Services: Kubernetes selects Broker Pods; **CUBRID RW Brokers**
use native HA information to locate a writable server.

When `PrimaryResolved` is incomplete or conflicting, the Operator does
not choose/promote/demote a member. The managed
[write quarantine](../observability.md#the-write-quarantine) records two or
more active masters, or one active master beside any unverified member,
whatever its rank, and keeps the read-write Broker Deployment
at zero across Operator restarts. A `RoutingReady=False` Condition alone
is **not** enforcement evidence: inspect `status.writeQuarantine.enforcedTime`,
which is set only when no read-write Broker Pod exists and the `-rw`
EndpointSlices are empty, then verify actual new and existing SQL sessions.
Report unavailable observations as unknown. Releases are persisted before
Brokers restart; automatic release requires the documented stable-master and
member verification or fence checks. A
[manual release](../observability.md#manual-release) requires the current
one-time token and exactly one observed active master; its exemptions for
unverified identities end after an Operator restart or leader change.
After a change of master, compare every member's data first: the new master
may lack writes acknowledged before the quarantine, and a release makes them
unavailable through the managed path
([before releasing after a change of master](../observability.md#manual-release)).
Follow the [accepted quarantine policy](../adr/0005-failover-split-brain.md#8-write-path-quarantine-policy-113)
and collect the real-fault SQL evidence required by #115; these Kubernetes
observations alone do not qualify managed write isolation.
On suspect split brain, record role observations on each side and independent
SQL evidence;
preserve all PVCs/logs; isolate or rebuild nothing automatically.
Escalate the decision to a CUBRID-qualified maintainer with an explicit
data-preservation plan. A recovered native `slave` role does not itself
prove its data converged. See [ADR-0005](../adr/0005-failover-split-brain.md),
[ADR-0006](../adr/0006-node-join-rebuild.md) and
[POC-6/50/52](../poc/RESULTS.md). Direct DB clients can bypass the
managed RW Broker; existing sessions may persist.

**Do not** guess a new master, force rejoin, restart the whole group,
delete PVCs, apply emergency `/v1/shutdown`, or treat a successful
`kubectl rollout` as proof of data consistency.

## 4. Backup and restore — planning and failure handling

```mermaid
sequenceDiagram
    participant U as Cluster administrator
    participant B as CubridBackup
    participant N as New CubridCluster
    participant D as Restored database
    U->>B: Request a backup to object storage
    B-->>U: Report phase and artifact details
    alt Completed backup with verified artifact
        U->>N: Create target with recovery manifest URI
        N-->>U: Report bootstrap outcome
        U->>D: Check expected rows after successful bootstrap
    else Failed or uncertain backup
        U->>B: Inspect operation record and failure reason
    end
```

Use [the backup and restore operation guide](backup-restore.md) to inspect
recorded operation identities, distinguish automatic retries from terminal
failures, and collect evidence before a manual recovery decision. Its
inspection commands are read-only; its procedures still require
candidate-specific validation and independent reproduction.

The historical restore qualification in #121 is complete. Verification of
the selected candidate's source, artifact, failure and data results belongs
to #88/#89/#126, followed by independent procedure reproduction in #127.
Check whether historical evidence applies to that candidate before reusing it.

- `CubridBackup` is **single-shot and per database**. The sample
  [backup resource](../../config/samples/database_v1alpha1_cubridbackup.yaml)
  refers to the standalone example's database `appdb`, but is
  **not self-contained**: configure a reachable, credentialed S3-compatible
  store in `CubridCluster.spec.objectStorage`, a real destination bucket
  and a namespaced Secret first. No credentials belong in Git.
- Confirm a terminal `status.phase: Completed` backup, manifest URI, target/role,
  object size and checksums against the scenario's raw evidence. A
  `Completed` phase alone cannot establish that a *restore* succeeds.
  Failed/aborted attempts must not become release evidence of a pass.
- Restore is a **bootstrap mode of a NEW** `CubridCluster` using
  `spec.bootstrap.recovery.manifestUri`. There is no supported
  in-place restore or unrestricted existing-PVC overwrite in
  `v1alpha1`; do not restore over an active database. **A
  `status.bootstrap.phase: Complete` result records restore and member
  seeding/HA configuration, not an independent SQL dataset or post-restore
  replication convergence check.** Do not use the phase alone to declare
  recovery successful.
- Use the candidate-specific [backup and restore acceptance contract](../testing/scenario-contract.md)
  and [installed HA runner](../testing/installed-ha.md) for exact
  verification and known blocked variants. Preserve failed or unreadable
  operation records and partial staging evidence; do not remove them to
  make a retry possible. Compare the verified artifact and restored rows,
  then confirm that new acknowledged writes converge on the required members.

The numbered procedures are in [the backup and restore guide](backup-restore.md):
[create a backup](backup-restore.md#6-procedure-create-a-backup) and
[restore into a new cluster](backup-restore.md#7-procedure-restore-into-a-new-cluster).
Both are proposed and not yet followed end to end by a maintainer other than
the author (#127). No backup, restore or recovery has been executed as part
of writing this guide. An independently reproduced runbook is still required
by #125/#127.

## 5. Recovering after member loss, maintenance and removal

```mermaid
flowchart TD
    F["Member unavailable"] --> V{"What happened to its storage?"}
    V -->|Same cluster and original PVC| A["Verify volume identity, member role and replication progress"]
    V -->|Lost volume or suspected divergence| B["Hold the member and review source and rebuild target"]
    V -->|Cluster recreated on retained volumes| C["Check for MemberHoldsDatabase and preserve claims"]
    A --> S["Compare actual rows with acknowledged writes"]
    C --> R["Follow retained-volume recovery into a differently named cluster"]
```

- **Pod restart with retained PVC:** Kubernetes recreates the member;
  CUBRID handles its HA role. Observe role, replication/applier progress,
  original volume identity and SQL acknowledgements before treating the
  cluster as recovered. No automatic role promotion by the Operator. Writes
  through `-rw` can be refused for a while after the restart. Steps:
  [check a member after its Pod restarted](#check-a-member-after-its-pod-restarted).
- **Lost PVC or divergent former master:** stop and obtain an explicit
  authoritative-source and destructive-target decision. Do not assume
  rejoin is safe because the member reports `slave`. Automatic rejoin (S09)
  is not provided; the explicit rebuild (S10, [rebuilding a member](../observability.md#rebuilding-a-member))
  is the supported way to replace the data of a suspect member. Never destroy the healthy source's volume.
- **HA cluster recreated over retained volumes:** the bootstrap stops with
  `MemberHoldsDatabase` and the Operator does not take the members over
  (#798). [Recovering data from the retained volumes of a recreated HA
  cluster](retained-volume-recovery.md) exports one volume and loads it into
  a new cluster under another name; it was run once on the VM lab.
- **Node drain:** the PDB limits voluntary Kubernetes Evictions only,
  not VM failure, `kubectl delete pod`, or native CUBRID elections.
  Follow the [accepted maintenance policy and topology limits](voluntary-disruption.md).
  Check member placement, PDBs, and `HAReady` before a planned drain.
  The drain lane ran on the VM lab with SQL evidence: a cordon plus the
  Eviction API for the cluster's Pods, held about 12 s, on a three-worker,
  no-spare-node layout (#614). A whole-node `kubectl drain`, a spare-node
  layout and a longer cordon were not run; see the [ROADMAP inventory](../../ROADMAP.md#implementation-and-validation-inventory).
- **Uninstall/deletion** (steps in [Uninstall](#uninstall) below): distinguish deletion of controller resources
  from deletion of `CubridCluster`, PVCs, backups, and CRDs. Inventory
  reclaim policies and retained data first. **`make uninstall` deletes the
  CRDs, and deleting a CRD deletes every `CubridCluster` and `CubridBackup`
  in the whole Kubernetes cluster, in every namespace.** The Operator sets no
  finalizer on them, so nothing holds the deletion back. Their child objects
  are then garbage-collected, and each claim follows `spec.storage.retentionPolicy`,
  then the volume's reclaim policy.
  `make undeploy` does the same, because `config/default` includes `../crd`,
  and so does `kubectl delete -f` of an installer bundle built by `make build-installer` (for example `dist/install.yaml`), which also contains the CRDs.
  Neither archives database contents. Do not execute either as a generic
  cleanup step on a cluster that holds data.
  [What deleting a cluster does to its data](data-retention.md) separates
  `spec.storage.retentionPolicy` from the StorageClass reclaim policy and
  shows a cleanup that deletes only the recorded claims.

### Check a member after its Pod restarted

> [!NOTE]
> Proposed: not yet followed end to end by a maintainer other than the
> author (#127). Nothing here has been run on a cluster as written.

This is for a member of a three-member HA cluster whose Pod was recreated or
restarted on **its own data claim**, for example after a Pod deletion or a
node restart. CUBRID's heartbeat decides the member's role when it rejoins;
the Operator does not promote, demote or fail back any member. A returning
member that reports `slave` has not been shown to hold the same data, so this
procedure reads its state and then checks one new row on every member. It
deletes nothing. A member whose claim was replaced or lost is not covered:
that is the [rebuild](../observability.md#rebuilding-a-member).

**Writes through `-rw` can be refused for a while.** A member that gives no
role beside an active master starts a write quarantine
([availability cost](../adr/0005-failover-split-brain.md#8-write-path-quarantine-policy-113)).
For a restarted slave: about 45 s after a container restart (an estimate, not
measured); none after a Pod deletion whose end the kubelet confirmed to the
Operator, if the member answers within 90 s and no role probe is missed; at
once after a `--force` deletion, or after those 90 s. A
`WriteQuarantinedMemberUnverified` quarantine that names only the restarted
member releases automatically once that member is verified, while the recorded
master stays the only active master. Wait for that. A manual release accepts
that acknowledged writes may be lost.

**Prerequisites.** `NS`, `CLUSTER`, `DB` and `MEMBER` (for example
`<cluster>-1`) are set; `CLAIM_UID` is the UID of `data-$MEMBER` that you recorded
before the restart (`kubectl -n "$NS" get pvc "data-$MEMBER" -o jsonpath='{.metadata.uid}'`);
you may commit one marker row to the database. Do not rely on
`status.memberDataClaims` alone for the claim: the Operator rewrites it to a
replacement claim once the recreated Pod runs the database, so a replacement
would pass that comparison. Without a recorded UID, a claim created after the
event that restarted the member is a replacement (read its `creationTimestamp`);
stop and use the rebuild. If the cluster names a DBA
password Secret, follow [DBA password](dba-password.md) for every `csql` command
below; they assume an empty password.

**Commands.** First read, without changing anything:

```sh
# 1. The member's claim is still the one recorded as holding the database.
kubectl -n "$NS" get pvc "data-$MEMBER" -o jsonpath='{.metadata.uid}{"\t"}{.spec.volumeName}{"\n"}'
kubectl -n "$NS" get cubridcluster "$CLUSTER" \
  -o jsonpath='{range .status.memberDataClaims[*]}{.name}{"\t"}{.claimUID}{"\t"}{.volumeName}{"\n"}{end}'

# 2. Roles, readiness, replication and the time of each observation. The first
#    line is the cluster's own; stop when it is empty or older than 60 seconds.
kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.lastObservedTime}{"\n"}'
kubectl -n "$NS" get cubridcluster "$CLUSTER" \
  -o jsonpath='{range .status.instances[*]}{.name}{"\t"}{.role}{"\t"}{.ready}{"\t"}{.lastObservedTime}{"\t"}{.replication.delayedPages}{"\t"}{.replication.failCount}{"\n"}{end}'
kubectl -n "$NS" get cubridcluster "$CLUSTER" \
  -o jsonpath='{range .status.conditions[*]}{.type}{"\t"}{.status}{"\t"}{.reason}{"\n"}{end}'

# 3. Whether a write quarantine is in force.
kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.writeQuarantine}{"\n"}'
```

Continue only when the claim UID of `data-$MEMBER` equals `CLAIM_UID`, its UID
and volume match the member's entry in `status.memberDataClaims`, `PrimaryResolved`, `HAReady` and
`ReplicationHealthy` are `True`, `status.writeQuarantine` is empty, and both
`status.lastObservedTime` and every member's `lastObservedTime` are less than
60 seconds old (older status is stale: a stopped Operator leaves the last
`True` conditions and an empty quarantine in place). Then
commit one marker row on the observed master and read it on every member over
TCP (`<db>@<member hostname>`, never `<db>@localhost`; the table has a
primary key, or it is not replicated):

```sh
POD="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.currentPrimary}')"
RUN="after-restart-$(date -u +%Y%m%dT%H%M%SZ)"
WROTE=
if Q="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.writeQuarantine}')" && [ -z "$Q" ] && [ -n "$POD" ]; then
  kubectl -n "$NS" exec "$POD" -c cubrid -- bash -c '
  export PATH="$CUBRID/bin:$PATH"
  csql -u dba -c "CREATE TABLE restart_check (id INT PRIMARY KEY, note VARCHAR(40));" "$1@$(hostname)" &&
  csql -u dba -c "INSERT INTO restart_check VALUES (1, '"'"'$2'"'"');" "$1@$(hostname)"' _ "$DB" "$RUN" && WROTE=1
fi

if [ -n "$WROTE" ]; then
  for ordinal in 0 1 2; do
    printf '%s\n' "$CLUSTER-$ordinal"
    kubectl -n "$NS" exec "$CLUSTER-$ordinal" -c cubrid -- bash -c \
      'export PATH="$CUBRID/bin:$PATH"; csql -u dba -c "SELECT id, note FROM restart_check WHERE note = '"'"'$2'"'"';" "$1@$(hostname)"' \
      _ "$DB" "$RUN" || echo "FAILED: could not read $CLUSTER-$ordinal"
  done
else
  echo "STOP: this run wrote no marker (a quarantine, no named primary, a failed write, or a restart_check table left by an earlier run); nothing is read, because an older row would look like this run's"
fi
```

**Expected result.** The member is `ready` with role `slave` (or `master`, if
CUBRID elected it), every member has a fresh `lastObservedTime`, `failCount`
is empty or zero, and the marker row of this run, `1` and its `after-restart-`
value, is printed on all three members. A slave may need some seconds to apply it; repeat only
the read, never the write. Drop the table on the master afterwards (command
below; if this run printed `STOP` because an earlier run left the table, drop
it the same way once no quarantine is set). One new row reaching every member shows that
replication runs now; it does not show that writes acknowledged before the
restart are on every member (see [known limitations](#known-limitations)).
To check those, compare the rows your application recorded as acknowledged.

```sh
POD="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.currentPrimary}')"
if Q="$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.status.writeQuarantine}')" && [ -z "$Q" ] && [ -n "$POD" ]; then
  kubectl -n "$NS" exec "$POD" -c cubrid -- bash -c \
    'export PATH="$CUBRID/bin:$PATH"; csql -u dba -c "DROP TABLE restart_check;" "$1@$(hostname)"' _ "$DB"
else
  echo "STOP: nothing was run; a write quarantine is set or could not be read, or no member is named: '$Q' '$POD'"
fi
```

**If it fails.**

| Seen | Do |
|---|---|
| The claim UID differs from `CLAIM_UID`, or the UID or volume differs from `status.memberDataClaims` | The member runs on a replaced claim; this is not a restart. Stop and follow [rebuilding a member](../observability.md#rebuilding-a-member). |
| The member has no entry in `status.memberDataClaims` | The Operator has not recorded which claim held its database, so the claim cannot be compared. Do not write; keep the claim and ask a maintainer. |
| `status.writeQuarantine` is set | Do not write. If it is `WriteQuarantinedMemberUnverified` and names only the restarted member, wait and read again: it releases automatically once the member is verified. Otherwise, or if it stays, read its `reason` and follow [the write quarantine](../observability.md#the-write-quarantine). Do not release it by hand just to end the wait; a manual release accepts that acknowledged writes may be lost. |
| `ReplicationHealthy=False` (`ReplicationStalled`, `ApplyFailures`, `LogCopyStalled`) | Follow the reason in [Conditions](../observability.md#conditions) and, for `LogCopyStalled`, [its runbook](../observability.md#runbook-a-slave-whose-copy-of-the-masters-log-does-not-grow). The Operator changes nothing because of it. |
| `PrimaryResolved` is not `True`, or two members report `master` | Do not write. Follow [section 3](#3-diagnose-access-and-native-ha-without-intervening-in-election); do not choose a master yourself. |
| The marker row is missing on a member, or a read prints `-199`/`-111` | Record `fail` with the output and the member's server log. Keep every volume; do not delete the member's claim or Pod to make it rejoin. Ask a maintainer. |

### Uninstall

> [!NOTE]
> Proposed: not yet followed end to end by a maintainer other than the
> author (#127). Nothing here has been run on a cluster as written.

**Prerequisites.** The environment is a disposable one you are authorized to
change, and you have recorded, for every cluster, what must survive: a
backup you have restored and checked elsewhere
([backup and restore](backup-restore.md)), or a retained claim you accept
keeping. Set `NS`, and use the context you installed with. For every
`CubridBackup` you want to keep, save its manifest URI and digest **outside
the cluster** (the first command below prints them) before any delete: the
status holds the only record of the URI.

**Commands**, in this order. Deleting a CRD removes every `CubridCluster` and
`CubridBackup` in all namespaces at once, so delete the clusters first and
look at what that does to the volumes:

```sh
kubectl config current-context
kubectl get cubridclusters,cubridbackups -A
kubectl -n "$NS" get cubridbackup -o custom-columns=NAME:.metadata.name,CLUSTER:.spec.clusterRef.name,URI:.status.artifact.uri,DIGEST:.status.artifact.manifestDigest   # save this outside the cluster
kubectl -n "$NS" get cubridcluster -o custom-columns=NAME:.metadata.name,RETENTION:.spec.storage.retentionPolicy
kubectl -n "$NS" get pvc -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,VOLUME:.spec.volumeName
kubectl get pv -o custom-columns=NAME:.metadata.name,RECLAIM:.spec.persistentVolumeReclaimPolicy,CLAIM:.spec.claimRef.name

kubectl -n "$NS" delete cubridcluster "$CLUSTER" --wait=true   # never with --cascade=foreground, see below
kubectl -n "$NS" get pods,pvc                       # claims remain under retentionPolicy Retain

# Controller, RBAC and CRDs. This also deletes any CubridCluster or CubridBackup left anywhere.
kubectl get cubridclusters -A                       # must list nothing you still need
make undeploy ignore-not-found=true                 # or: kubectl delete -f dist/install.yaml
# make uninstall deletes only the CRDs, with the same effect on the custom resources.
```

Do not delete a `CubridCluster` with `--cascade=foreground`, and check which
deletion a GitOps or other tool requests. The Operator does not yet notice
that the cluster is being deleted and creates its objects again while
Kubernetes deletes them ([#1257](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/1257)).
With `retentionPolicy: Delete` the deletion can go on without ending.

Do not run `make undeploy`, `make uninstall` or `kubectl delete -f
dist/install.yaml` while a cluster you still need exists. To remove kept
claims afterwards, use the guarded, UID-checked delete in [what deleting a
cluster does to its data](data-retention.md#deleting-kept-claims-safely);
never delete by label or across namespaces, and never delete a claim before
its data is exported or restored elsewhere. On `local-path` (reclaim policy
`Delete`) a kept claim is the only copy of the data.

**Expected result.** `kubectl get crd | grep cubrid.io` prints nothing,
`kubectl -n cubrid-kubernetes-operator-system get all` finds no manager, and
`kubectl -n "$NS" get cubridcluster,cubridbackup` reports that the resource
type does not exist. With `retentionPolicy: Retain` the claims
`data-<cluster>-<n>` are still listed by `kubectl -n "$NS" get pvc` with
their recorded UIDs; with `Delete` they are gone and, under a `Delete`
reclaim policy, so is the data. Backup artifacts in the object store are
untouched: the Operator sets no finalizer on a `CubridBackup`, so deleting it
asks the store for nothing.

**If it fails.**

| Seen | Do |
|---|---|
| `delete cubridcluster` hangs and new Pods or claims keep appearing | A foreground deletion ([#1257](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/1257)). Check with `kubectl -n "$NS" get cubridcluster "$CLUSTER" -o jsonpath='{.metadata.finalizers}'` that it lists `foregroundDeletion`. If the Operator also manages an HA cluster, first read what an Operator restart does ([upgrade note in ADR-0005 section 8](../adr/0005-failover-split-brain.md#8-write-path-quarantine-policy-113)). Stop the Operator, which leaves **every** cluster unmanaged meanwhile. If a GitOps tool manages its Deployment, suspend that first, or the tool starts the Operator again. `kubectl -n cubrid-kubernetes-operator-system scale deployment cubrid-kubernetes-operator-controller-manager --replicas=0`, and check that no manager Pod is left. When the `CubridCluster` is gone, scale it back to `1` and resume the tool. Do not remove the finalizer. |
| `delete cubridcluster` hangs otherwise | `kubectl -n "$NS" get pods,statefulset`; wait for Pods to terminate. Do not remove finalizers or force-delete Pods of a member that may be a master without reading [observability](../observability.md). |
| A claim you meant to keep is gone | The retention policy was `Delete`, or something else deleted it. Check `.spec.storage.retentionPolicy` in the recorded manifest and the reclaim policy of the PV; if the PV is `Released` with `Retain`, ask an administrator before reusing it. Record it as data loss. |
| `make undeploy` reports a missing object | Rerun with `ignore-not-found=true`. |
| Namespace stuck `Terminating` | An object with a finalizer remains; list with `kubectl api-resources --verbs=list --namespaced -o name | xargs -n1 kubectl -n "$NS" get`. Do not delete PVCs to unblock it. |
| You deleted the CRDs by mistake | The custom resources are gone. Claims under `Retain` remain; follow [retained-volume recovery](retained-volume-recovery.md) rather than creating a same-name cluster over them (HA stops with `MemberHoldsDatabase`). |

## 6. Evidence to add when a procedure becomes verified

For **each** procedure, the implementation owner should add a table entry
or link with all of:

| Field | Required record |
|---|---|
| Procedure | Installation / RW-RO connection / backup / restore / rejoin / node drain / manual recovery |
| Candidate | Full Operator commit and immutable manager/Instance Manager/CUBRID image identities |
| Environment | Kubernetes distribution/version, architecture, StorageClass and CSI/provisioner, object-store configuration |
| Result | `pass`, `fail`, `blocked`, `not_run`; exact assertion and missing/unknown paths |
| Evidence | Original scenario directory, `summary.json`, JUnit, transaction history, source event/metrics snapshots and checksums when available |
| Independent reproduction | Reviewer, date (UTC), command/procedure revision and outcome |

This table describes the **required record**, not work already performed.
The acceptance owner is [#125](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/125)
and independent reproduction is [#127](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/127);
release gates remain in [#95](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/95)
and [#126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126).
