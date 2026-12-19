# v0.1.0 candidate `ae43ed43`: runbook for the S04 power-off runs and the 24-hour soak

> [!NOTE]
> **Scope after the 2026-12-16 UTC reduction of v0.1 to a standalone-only
> release** ([work order on #308](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/308#issuecomment-7758925896),
> draft [#1241](https://github.com/cubrid-lab/cubrid-kubernetes-operator/pull/1241)).
> The text below is kept unchanged as the record of the `ae43ed43` HA campaign.
>
> - The power-off of a worker VM (section b) and the slave-node drain
>   (section c) were procedures for the `ae43ed43` HA campaign. They move to
>   v0.2 with HA.
> - The soak (section a) applies to the standalone profile only after the
>   maintainer decides its length and repetition count, as #1241 says. As
>   written here it runs the installed HA harness (lane
>   `lab-installed-ha-soak`, record `LAB01`), not a standalone cluster.
> - Nothing in this runbook authorizes a run. Every lab run still needs its
>   own approval, #122 announcement and Lease.

Prepared 2026-12-11 UTC, off-lab, from the frozen candidate checkout
(`ae43ed43caa493c1b6c87beaf5d511de683e5bc0`) and read-only reads of issues
#126, #122 and #80. Nothing was run on the lab, and nothing was posted to
GitHub to write this.

Items this runbook could not confirm from this repository's code, docs or
issues are marked **[Not confirmed]**. All of them are also listed in
[section 5](#5-what-this-runbook-could-not-confirm).

## Summary

| What | Runs | Lab time (estimates, not measured on this candidate) | Main prerequisites |
|---|---|---|---|
| (b) S04: power-off of the master's worker VM (`installed-ha-primary-vm-failure-power-off`, lane `lab-installed-ha-s04`), campaign row 8 | 3 independent runs, every attempt indexed | About 12.5 min of Lease per run (2026-11-24 record), about 0.6 h in all, plus 5 to 15 min handoff between runs | Fresh signature for **each** run; a separate #122 announcement per run; the lab's VM power announcement; workers only; Lease; clean harness build; clock offset at most 1 s; master not on the control-plane node; client and harness off the faulted node; procedure for the resident clusters on that worker |
| (a) 24-hour soak (lane `lab-installed-ha-soak`, a manual gate outside the automated index), campaign row 9 | 1 accepted soak (one uninterrupted run) | 24.3 to 26 h of exclusive lab time; sampler runs 27 h | Explicit maintainer approval for the soak on `ae43ed43` (the 2026-12-10 approval does not name it); #122 announcement; lab owners' permission for the sampler's reads; every fault's cleanup checked; no other campaign on the lab for the whole window |

**Order.** The campaign table puts S04 (order 8) before the soak (order 9):
the soak goes last, after every fault's cleanup is checked
([candidate-campaign.md](https://github.com/cubrid-lab/cubrid-kubernetes-operator/blob/main/docs/testing/candidate-campaign.md),
"VM-lab runs" and the Soak row). The backup and restore rows (orders 3 to 5)
were also not run under the 2026-12-10 approval (#126 comment 7580506307);
whether they must come before the soak is the maintainer's call.

**Schedule.** The candidate-week fault window was 2026-12-08 to 2026-12-14 UTC
(#126 comment 7472755874). It closed without the soak, and the maintainer
extended it to 2026-12-16 UTC (#126 comment 7720672879). A soak needs up to
26 h of Lease, so it must start no later than 2026-12-15 22:00 UTC, with its
own #122 announcement and preflight. Moving dates is a maintainer decision.

## 0. Common setup (both runs)

### 0.1 Candidate identity

| Item | Value | Source |
|---|---|---|
| Source commit | `ae43ed43caa493c1b6c87beaf5d511de683e5bc0` | #126 comment 7550274241 |
| Manager | `ghcr.io/cubrid-lab/cubrid-kubernetes-operator/manager@sha256:de615b277b68277073d27bf891e3ed632923da4bbbb424c5751524351993a5ac` | same |
| Instance Manager | `ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager@sha256:3a535594af2d6637116a7a8a74b82fd13ee4319670c511353ec1553f99d12d89` | same |
| Workload client | `ghcr.io/cubrid-lab/cubrid-kubernetes-operator/workload-client@sha256:81add6b151ad5dcb895f47333f75a68ac8527a70f9a8e9163397548cd21fdee2` | same (full digest; comment 7575024317 gives only `81add6b1…fdee2`) |
| Pre-release tag for VM-lab evidence assets | `evidence-v0.1-ae43ed43caa4` | contract, "Release evidence index" |

The repository names are those in `.github/workflows/test-e2e.yml` and
`docs/compatibility.md`. The lab already runs the candidate (identity check
19 of 19, #126 comment 7575624278); the harness checks the observed digests
again on every run.

### 0.2 Build the harness from a clean clone

The release-candidate verifier refuses a VM-lab run whose `harnessBuild`
`revision` is not the candidate's full commit or whose `modified` is not
`false` (`docs/testing/installed-smoke.md`, "Harness build"). Go does not
take a **linked worktree** as a checkout, so build in a plain clone.

```sh
git clone https://github.com/cubrid-lab/cubrid-kubernetes-operator.git cko-ae43ed43
cd cko-ae43ed43
git checkout --detach ae43ed43caa493c1b6c87beaf5d511de683e5bc0
git status --porcelain                       # must print nothing
go build -o bin/installed-ha ./test/installed/cmd/ha
go build -o bin/soak-sampler ./test/soak/cmd/sampler
go version -m bin/installed-ha | grep vcs    # vcs.revision=ae43ed43…, vcs.modified=false
```

`bin/` is in `.gitignore`, so the build does not mark the tree modified.
`make test-lab` builds `bin/lab` itself on every call.

### 0.3 Inputs as environment variables

`LAB_COMMAND` is passed to `sh -c` exactly as written, and the lab entry point
passes your environment through to it (`test/lab/cmd/lab/main.go`). Exporting
the inputs first keeps the quoting simple and keeps `$NODE` unexpanded for
the harness. Take every value from the lab's private inventory; never paste
one into an issue, PR or workflow (`docs/testing/lab-access.md`).

```sh
export LAB_KUBECONFIG=<path to the lab admin kubeconfig, chmod 600>
export LAB_CLUSTER_UID=<kube-system namespace UID from the lab's private inventory>
export OPERATOR_NAMESPACE=<namespace of the installed Operator>
export OPERATOR_DEPLOYMENT=<installed manager Deployment>
export LAB_STORAGE_CLASS=<StorageClass for the 2Gi volumes; local-path on the reference lab>
export SEED_ENDPOINT=<object store host:port>
export SEED_BUCKET=<seed bucket>
export SEED_SECRET_NAMESPACE=<namespace of the object store Secret>
export SEED_SECRET=<Secret with accessKey and secretKey>
export CANDIDATE=ae43ed43caa493c1b6c87beaf5d511de683e5bc0
export MANAGER_REF=ghcr.io/cubrid-lab/cubrid-kubernetes-operator/manager@sha256:de615b277b68277073d27bf891e3ed632923da4bbbb424c5751524351993a5ac
export IM_REF=ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager@sha256:3a535594af2d6637116a7a8a74b82fd13ee4319670c511353ec1553f99d12d89
export CLIENT_REF=ghcr.io/cubrid-lab/cubrid-kubernetes-operator/workload-client@sha256:81add6b151ad5dcb895f47333f75a68ac8527a70f9a8e9163397548cd21fdee2
```

Add `-seed-insecure` to the commands below only if the lab's object store is
reached over plain HTTP, as in earlier lab runs.

### 0.4 What every common flag means

These are the inputs of `docs/testing/installed-ha.md` ("Inputs"); each flag
exists in `test/installed/cmd/ha/main.go`.

| Flag | Meaning |
|---|---|
| `-kubeconfig "$KUBECONFIG"` | The private kubeconfig copy that `make test-lab` makes and pins to `LAB_CONTEXT` |
| `-context "$LAB_CONTEXT"` | The context the harness snapshots; set by the lab entry point |
| `-cluster-uid "$LAB_CLUSTER_UID"` | Refuses the run if the `kube-system` UID differs (wrong cluster) |
| `-namespace "cubrid-lab-$RUN_ID"` | A fresh run namespace (`cubrid-lab-*`) the harness creates and deletes |
| `-operator-namespace`, `-operator-deployment` | Where the installed manager runs |
| `-operator-image`, `-instance-manager-image` | The expected candidate digests; the harness compares them with the running Pods |
| `-workload-image` | The SQL workload client, pinned by digest; the verifier compares it with the index's `workloadImageDigest` |
| `-commit "$CANDIDATE"` | The installed Operator's full commit |
| `-storage-class` | StorageClass for the 2Gi data volumes |
| `-seed-endpoint`, `-seed-bucket`, `-seed-secret-namespace`, `-seed-secret` | Object store the slaves are seeded from; the Secret's values are redacted from evidence |
| `-level vm-lab` | Evidence level; required, no default |
| `-evidence-dir "$EVIDENCE_DIR"` | An **empty** directory outside the lab VMs |

Defaults kept on purpose (do not pass other values): `-member-spread Required`
(each member on its own worker), `-member-memory-request 640Mi`,
`-member-cpu-request 150m`, `-min-node-free-space 8Gi`,
`-min-node-free-memory 2Gi`, `-operations 200`, `-data-check-within 2m`,
`-stable-for 15s`, `-cleanup-timeout 5m`, `-poll 3s`.

### 0.5 How `make test-lab` holds the lab

```sh
KUBECONFIG="$LAB_KUBECONFIG" make test-lab LAB_CONTEXT=<context> LAB_TARGET=<lab name> LAB_COMMAND='...'
```

- `LAB_CONTEXT`: the kubectl context of the lab; `LAB_TARGET`: the lab name in
  the `cubrid-lab/lab` ConfigMap marker. A cluster without that marker is refused.
- `LAB_DURATION` (default `60s`): how long the `cubrid-lab/campaign` Lease
  lasts without a renewal; the run renews it every sixth of that. If no
  renewal succeeds for that long, the Lease is lost and the command is
  stopped (`docs/testing/lab-runs.md`).
- **Ctrl-C once only.** The first signal is passed to the harness so it can
  clean up; a second one escalates. A closed terminal (SIGHUP) also stops the
  run, so run long commands in a terminal that survives a disconnect.
- Exit code: the command's, `128 + signal`, or `1` when the Lease was lost.

### 0.6 Read-only checks used before and after runs

Plain `kubectl get` reads, with the kubeconfig given per command:

```sh
KUBECONFIG="$LAB_KUBECONFIG" kubectl --context <context> get nodes                       # server + 3 workers Ready, none SchedulingDisabled
KUBECONFIG="$LAB_KUBECONFIG" kubectl --context <context> -n cubrid-lab get lease          # no `campaign` Lease while idle
KUBECONFIG="$LAB_KUBECONFIG" kubectl --context <context> get namespaces | grep cubrid-lab- # no run namespace left
KUBECONFIG="$LAB_KUBECONFIG" kubectl --context <context> get nodes -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.taints}{"\n"}{end}'   # no out-of-service taint
KUBECONFIG="$LAB_KUBECONFIG" kubectl --context <context> get cubridclusters -A            # resident demo, ha, logsize Ready
```

Reading live lab state needs the lab owner's permission
(`docs/testing/lab-handoff.md`, "read-only lab inventory").

---

## (b) S04: power-off of the master's worker VM, 3 runs

Run these three before the soak. Each run is one independent run: its own
`make test-lab` call and Lease, its own run namespace and cluster, a new
empty evidence directory and its own plan-check output
(`docs/testing/candidate-campaign.md`, "Independent run").

### b.1 Prerequisites and authorizations (all needed before the first run)

| # | Prerequisite | Where it comes from |
|---|---|---|
| 1 | **Fault authority for S04 on `ae43ed43`.** The maintainer approval of 2026-12-10 covers "Power-off of the primary's worker VM (S04 `power-off`), 3 runs, workers only", on the frozen candidate only, with the Lease held and each run announced on #122 first. | #126 comment 7575024317 (plan, item 6) |
| 2 | **A fresh signature for each run.** The 2026-12-07 decision says: "each VM power run is announced separately and needs its own signing key". The 2026-12-08 decision amends that: "**Power-off signing key:** the same key may be used, with a fresh signature for each run." So: one key may sign all three runs, but each run needs its own new signature; a signature is not reused across runs. The 2026-12-10 approval does not include a signature, which is why no power-off run has been started (#126 comments 7575024317 and 7580506307). | #126 comment 7472755874 item 2; #126 comment 7502435346 item 2 |
| 3 | **How the signature is checked (lab repository).** The VM power commands, their signature check and the announcement rules belong to the lab repository and are not described in this public repository. Follow the lab repository's own VM power documentation for the signature step. **[Not confirmed]**: that procedure was not readable from here. | #546 comment 7118139298; #80 comment 7315779549 (rows 4 and A4, marked there as a record, not verified) |
| 4 | **The VM power announcement must be in the place the lab repository names.** On 2026-11-24 the VM power workflow refused a stop because the announcement was elsewhere; that attempt ended `blocked` before any VM was touched. On this candidate such a refusal is an indexed `blocked` attempt and makes S04 No-Go. | #122 comment 7117883476; contract, "Every attempt is indexed" |
| 5 | **A #122 announcement for each run, separately, before it starts**, naming the worker VM and what it touches outside the run namespace (see b.2). | #126 comments 7472755874 and 7575024317; candidate-campaign.md, "One run at a time on the lab" |
| 6 | **Worker VMs only, never the server.** The harness blocks S04 with no VM touched when the master's node carries a control-plane, master or etcd role label or serves the `kubernetes` Service. | #126 comment 7472755874; installed-ha.md, "S04 power-off" step 1 |
| 7 | **Master alone on its node.** S04 is blocked when another member, the workload client or the manager runs on the master's node, or when no manager Pod is known. The harness starts the workload client off the master's node itself. Earlier records say the manager runs on the server. | installed-ha.md step 1; #122 comment 7349936206 |
| 8 | **Harness host and evidence directory off the faulted node.** The VM commands run with `sh -c` on the harness host, and the evidence is written there: use a host outside the lab VMs. | installed-ha.md "S04 power-off"; installed-smoke.md "Inputs" |
| 9 | **Node clock offset at most 1 s.** The harness reads each node's clock and blocks S04 on an offset over one second (`maxClockOffset`, `test/installed/s06.go`). Check time sync on the nodes before the run so this does not become an indexed blocked attempt. | installed-ha.md step 3; candidate-campaign.md row 8 |
| 10 | **All three workers Ready, schedulable, untainted.** `-member-spread Required` refuses the run as blocked with fewer than three schedulable nodes. No node may carry `node.kubernetes.io/out-of-service:NoExecute` and no cluster may carry `database.cubrid.io/return-to-service` before the run. | installed-ha.md "Inputs" and step 4 |
| 11 | **Taint toleration bound.** `-failover-limit` + `-vm-down-for` + 2 min boot must be shorter than the member Pod's toleration (300 s by default). Defaults: 30 s + 1 min + 2 min = 210 s. Do not raise them. | installed-ha.md step 1 |
| 12 | **Resident clusters on the faulted worker.** `cubrid-test/ha` and `cubrid-test/logsize` have one member on each worker (`demo` is on worker-2). The run's out-of-service taint also fences their member there. Earlier S04 runs used a companion procedure, announced and authorized with the run: once the taint appears, set `database.cubrid.io/return-to-service` to that member on each affected resident cluster; the Operator's barrier must be enforced (`status.writeQuarantine.enforcedTime` on a `WriteQuarantinedMemberReturning` quarantine for that member) **before** the taint is removed; remove the annotation after the Operator released the return. The harness does this for its own cluster only and does **not** wait for the resident clusters' barriers before it removes its taint. The procedure is documented in `docs/observability.md`, "Return to service"; it is not scripted in this repository. Resident masters after the 2026-12-10 queue: `ha-1`, `logsize-1`. **Precondition for any later run of this procedure:** do not power off a worker that hosts a member of a resident database cluster unless a coordinator keeps the out-of-service taint on that node until every affected cluster's barrier is enforced. The companion procedure alone cannot ensure that order, because the harness removes the taint as soon as its own cluster's barrier is enforced. Without such a coordinator, run only on a worker with no resident database members, or do not start the run. If the taint is removed while a resident cluster's barrier is still not enforced, record that its member returned without the barrier and check that cluster's data before any further run. | #122 comments 7072089638, 7072589505, 7118143367, 7580508724; #80 comment 7315779549 row 4 |
| 13 | **Campaign Lease free; no other campaign.** | lab-runs.md; lab-handoff.md |
| 14 | **Harness built from a clean clone** (section 0.2). | installed-smoke.md "Harness build" |

**Which worker to announce.** The worker that will be powered off is the
node of the run's master, which is known only after the harness formed its
cluster. Earlier runs announced one worker (worker-3) and accepted that a
master elsewhere would end the run `blocked` with no VM touched. On this
candidate every such blocked attempt is indexed and makes S04 No-Go. Whether
the lab's VM power announcement may name all three workers for one run is
**[Not confirmed]**; decide this before the first run.

### b.2 Per-run announcement on #122 (text to adapt)

Post before each run, then the lab's VM power announcement with that run's
fresh signature (prerequisites 2 to 4).
Suggested content, following the earlier S04 announcements:

- Candidate `ae43ed43` qualification run `installed-ha-primary-vm-failure-power-off-runN`
  (N = 1, 2 or 3), one `make test-lab` call holding the `cubrid-lab/campaign`
  Lease for the run and its cleanup, about 15 to 30 minutes.
- Identity: manager `sha256:de615b27…a5ac`, Instance Manager `sha256:3a535594…9d89`,
  workload client `sha256:81add6b1…fdee2`; harness built from a plain clone of `ae43ed43`.
- Authority: the maintainer approval of 2026-12-10 UTC (#126 comment 7575024317),
  and this run's own signature as required by #126 comments 7472755874 and 7502435346.
- A new run namespace `cubrid-lab-<RUN_ID>` with a three-member HA cluster `ha`.
- **A worker VM is powered off without a shutdown**: the worker that runs the
  run's master, named here; never the server. Fenced with the out-of-service
  taint, powered on after about 1 to 3 minutes, returned in the ADR-0005 order.
- Resident clusters on that worker (`cubrid-test/ha`, `cubrid-test/logsize`
  members there; `demo` if it is worker-2) lose that member during the outage
  and are returned with the companion procedure (b.1 item 12). Their Broker
  Pods on that worker go down and are rescheduled.
- Previous run's exit status, evidence directory name, run namespaces left
  and Lease left, as in the 2026-12-10 announcements.

### b.3 Commands, in order, for each run

**1. Off-lab plan check.** Write the plan outside the evidence directory; the
directory must exist and be empty. `test/lab/cmd/prepare` checks the commit
against the clone's HEAD, the three digest-pinned images, that the lane and
keys are exactly the registered results of one VM-lab lane, and that the
directory is empty.

```sh
export RUN_ID=s04-power-off-run1-$(date -u +%Y%m%dt%H%Mz)    # run2, run3 for the next runs
export EVIDENCE_DIR=<off-lab evidence root>/candidate-ae43ed43/$RUN_ID
mkdir -p "$EVIDENCE_DIR"
cat > ../plan-$RUN_ID.json <<EOF
{
  "commit": "$CANDIDATE",
  "lane": "lab-installed-ha-s04",
  "scenarioKeys": ["installed-ha-sql-smoke", "installed-ha-primary-vm-failure-power-off"],
  "operatorImage": "$MANAGER_REF",
  "instanceManagerImage": "$IM_REF",
  "clientImage": "$CLIENT_REF",
  "evidenceDirectory": "$EVIDENCE_DIR"
}
EOF
go run ./test/lab/cmd/prepare -plan ../plan-$RUN_ID.json | tee ../prepare-$RUN_ID.txt
```

Expected output: `Offline inputs verified for lab-installed-ha-s04 at ae43ed43… (2 required results).`
Keep the output: it is part of the run's independence record. Earlier
candidate evidence used `<root>/candidate-ae43ed43/<run>/`
(#126 comment 7580506307); the root is your choice.

**2. Read-only preflight** (section 0.6): no Lease, no run namespace, four
nodes Ready and schedulable, no out-of-service taint, resident clusters Ready
with no `return-to-service` annotation and no write quarantine.

**3. The VM power commands.** The harness runs each with `sh -c` on its host,
with `NODE` set to the node's name. The status command must print `stopped`
while the VM is off and `running` while it runs.

```sh
export VM_STOP_CMD='<lab VM power command> stop'
export VM_START_CMD='<lab VM power command> start'
export VM_STATUS_CMD='<lab VM power command> status'
# plus whatever the lab procedure needs for this run's fresh signature (b.1 item 3)
```

**[Not confirmed]**: the command and its arguments come from the lab
repository, not from this repository. Check there whether the command reads
the node from `$NODE` or needs it as an argument (then write `... stop "$NODE"`,
still inside the single quotes so the harness, not your shell, expands it),
and give its absolute path: the harness runs the command from this clone's
directory.

**4. The run.**

```bash
KUBECONFIG="$LAB_KUBECONFIG" make test-lab LAB_CONTEXT=<context> LAB_TARGET=<lab name> LAB_COMMAND='bin/installed-ha \
  -kubeconfig "$KUBECONFIG" -context "$LAB_CONTEXT" \
  -cluster-uid "$LAB_CLUSTER_UID" -namespace "cubrid-lab-$RUN_ID" \
  -operator-namespace "$OPERATOR_NAMESPACE" -operator-deployment "$OPERATOR_DEPLOYMENT" \
  -operator-image "$MANAGER_REF" -instance-manager-image "$IM_REF" \
  -workload-image "$CLIENT_REF" -commit "$CANDIDATE" \
  -storage-class "$LAB_STORAGE_CLASS" \
  -seed-endpoint "$SEED_ENDPOINT" -seed-bucket "$SEED_BUCKET" \
  -seed-secret-namespace "$SEED_SECRET_NAMESPACE" -seed-secret "$SEED_SECRET" \
  -check installed-ha-primary-vm-failure-power-off \
  -vm-stop-command "$VM_STOP_CMD" -vm-start-command "$VM_START_CMD" -vm-status-command "$VM_STATUS_CMD" \
  -failover-limit 30s -vm-down-for 1m -vm-return-limit 10m -stable-period 30s -timeout 30m \
  -level vm-lab -evidence-dir "$EVIDENCE_DIR"' 2>&1 | tee ../console-$RUN_ID.log
echo "exit ${PIPESTATUS[0]}"
```

S04-specific flags (the values written out are the defaults; they are given
explicitly so the command shows what the run is judged by):

| Flag | Meaning |
|---|---|
| `-check installed-ha-primary-vm-failure-power-off` | Selects S04 `power-off` by its registry key; the same as `-fault vm-power-off`. The lane becomes `lab-installed-ha-s04` (LAB01 + S04) |
| `-vm-stop-command` | Powers off the VM of node `$NODE` without a shutdown |
| `-vm-start-command` | Powers that VM on again |
| `-vm-status-command` | Prints `stopped` or `running` for that VM; anything else is a state in between |
| `-failover-limit 30s` | `failover_limit`: from the taint until each client's first acknowledged write. For v0.1 S04 this is a historical comparison, not a pass/fail gate; an overrun alone is recorded as `timeLimitOnly` |
| `-vm-down-for 1m` | Minimum time the VM stays off after it is confirmed off (at least 1 min) |
| `-vm-return-limit 10m` | `vm_return_limit`. **Must be 10 minutes**: the verifier makes an S04 result No-Go for any other value (`vmLabLimits`, `test/evidence/cmd/candidate-matrix/limits.go`) |
| `-stable-period 30s` | `stable_period`: how long each client must stay acknowledged after the release |
| `-timeout 30m` | Whole-run deadline, as in earlier S04 runs |

**5. After the run, before the next one.** Read-only checks (section 0.6):

- the faulted VM is running and all four nodes are `Ready`; no node is
  cordoned; no `node.kubernetes.io/out-of-service` taint is left;
- no `database.cubrid.io/return-to-service` annotation and no write
  quarantine on `demo`, `ha`, `logsize`; all three `Ready`; note their
  masters (CUBRID may have moved a resident master);
- the run namespace is gone and no `cubrid-lab/campaign` Lease is left;
- in `S04/power-off/record.json`: no `fenceLeftInPlace` and no
  `annotationLeftInPlace`. If either is set, the node is still out of
  service: finish the return as the record's reason says (VM on and node
  `Ready`, set the annotation, wait for the barrier's `enforcedTime`, remove
  the taint, wait for `status.returnedToService`, remove the annotation) and
  do not start another run.

Post the result note on #122 (exit code, evidence directory, namespaces and
Lease left), then the per-run result on #126 and on the owning scenario issue
(the contract names #115 for S04's VM-lab validation) **[Not confirmed]**:
which issue the maintainer wants as the owner of S04 candidate results.

### b.4 Duration and stop conditions

- **Duration:** about 12.5 minutes of Lease per run (2026-11-24 record; not
  measured on this candidate), the run's `-timeout` caps it at 30 minutes
  plus cleanup. Allow 5 to 15 minutes of handoff between runs, plus the time
  to sign and announce each run.
- **Stop at once, make no further run, and report** (plan, #126 comment
  7575024317): the lab is not clean after a run (run namespace, Lease, taint,
  cordon or annotation left); a resident cluster or node is unhealthy after
  the fault; a safety condition was violated; any action outside the plan
  would be needed; a prerequisite is missing.
- **No retry for a pass.** A failed or blocked run is recorded and indexed.
  The next run goes ahead only if the lab is clean and the cause is not a
  shared-environment fault.
- The harness itself stops S04 as `blocked` before any VM action when a
  check of step 1, 2 or 4 fails (master on the control plane, another member,
  the client or the manager on the master's node, Brokers not moved, the
  read-write probe failed, clock offset over 1 s, a pre-existing taint or
  annotation). Each such attempt still has to be indexed.

### b.5 Evidence to keep

Per run, the whole evidence directory, unchanged:

- `summary.json`, `junit.xml`;
- `LAB01/record.json` (identities before and after, `harnessBuild`),
  `LAB01/history.jsonl`, `LAB01/data-check.json`;
- the files the verifier requires for S04: `S04/power-off/record.json`,
  `S04/power-off/timeline.jsonl`, `S04/power-off/data-check.json`;
- `S04/power-off/clients/<client>.jsonl` if the run ended before the clients
  were judged;
- off-lab beside it: the plan, the `prepare` output, the console log, links to
  the #122 announcement and the lab's VM power announcement, and the resident
  clusters' companion times (annotation set, barrier enforced, released,
  annotation removed);
- one handoff row per **attempt**, blocked preflights included
  (`docs/testing/lab-handoff.md`, "Measure before optimizing"): `run_id`,
  `scenario_key`, `source_sha`, `image_digests`, `lease_acquired_at`,
  `fault_started_at`, `fault_removed_at`, `cleanup_verified_at`,
  `lease_released_at`, `verdict`, `blocked_reason`, `evidence_url`, `retries`.

### b.6 How it feeds the release evidence index

- **Every attempt is indexed**, including one refused before it touched
  anything, and a later run never replaces an earlier one. A `blocked`,
  `fail` or `not_run` attempt makes the S04 variant No-Go whatever later
  attempts show. A run counts toward the three repetitions only when its
  record is Go. (contract, "Release evidence index"; candidate-campaign.md)
- For a VM-lab run the index `source` must be an asset of this repository's
  pre-release `evidence-v0.1-ae43ed43caa4`:
  `https://github.com/cubrid-lab/cubrid-kubernetes-operator/releases/download/evidence-v0.1-ae43ed43caa4/<asset>`,
  with `<asset>` a single name of letters, digits, `.`, `_`, `-`, not starting
  with `.`. **Creating that pre-release and uploading to it are separate
  publish actions that need the maintainer's own decision**; the contract
  rule does not authorize them, and no such pre-release exists yet.
- The index is written **once** per candidate and never edited. Build it
  after all attempts are in (S04 and every other VM-lab and Kind run of
  `ae43ed43`), with `indexVersion` `2` and `candidate.workloadImageDigest`
  set to the workload digest above.
- Sanitize bundles before they become public assets, without deleting the
  fault, SQL, timeline or identity evidence; take the index's SHA-256
  digests from the exact bytes given to the verifier. Retention and custody
  are still open on #94. (release-candidate-review.md, section 4)
- Put one unpacked bundle per run ID in a directory, then:

  ```sh
  go run ./test/evidence/cmd/candidate-matrix -index candidate-index.json -runs ./retained-runs > candidate-matrix.md
  go run ./test/evidence/cmd/candidate-matrix -verify -index candidate-index.json -runs ./retained-runs > candidate-verdict.md
  ```

  Every directory in `-runs` must be named in the index; one that is not
  makes the candidate No-Go. Listing every attempt stays a manual gate: the
  verifier cannot see a bundle it is not given.

### b.7 Pass and fail, stated plainly

What S04 must show for v0.1 (contract, "S04: primary VM failure" and "v0.1
candidate acceptance"): a confirmed real VM loss is fenced as ADR-0005 says,
CUBRID's roles settle, and the Operator-managed `-rw` path recovers, seen in
real client SQL. Recovery time is **measured and published, not bounded** by
the old 30 s.

**The fault must be confirmed:** the status command prints `stopped` and the
node is not `Ready`. Otherwise the run is `blocked` (`fault_not_confirmed`).

**Never-events (any one fails the run):** the Operator promotes a member, or
deletes or evicts a Pod itself (the force-deletion must come after, and from,
the taint); `PrimaryResolved=True` 30 s or more after the VM was confirmed
off while a member is unobserved; the taint seen gone before the barrier is
`enforced`; a barrier that becomes `WriteQuarantinedMasterChanged`; the
master moving again while the VM is off; a recreated member Pod with an
unexpected UID; a healthy claim without per-member SQL evidence.

**Raw `pass` requires:** LAB01 passes; the read-write probe before the
fault reads back; a slave is promoted and the node is fenced; every client
has an acknowledged write after the taint; within 10 minutes of the VM's
start the node is `Ready`, the return to service is done (barrier enforced,
taint removed, `status.returnedToService` names the member) and the cluster
converges to one master and two slaves with the starting conditions `True`;
after the release every client stays acknowledged for at least 30 s with no
interruption outside the two expected refusal windows (fault to taint, and
return barrier to release); and the data rules hold on every member and both
Services.

**Counts as Go for the candidate** (verifier, `test/evidence/cmd/candidate-matrix`):

- a raw `pass` that records the confirmed fault and every measurement:
  `confirmedOffAfter`, `fencedAfter`, `promotedWithin`, `failoverWithin`,
  `vmReturnWithin`, `returnWithin`, `returnWriteOutage`, `convergedWithin`,
  `shortestStableFor`, `finalMaster`, `operationsNotAcknowledged`,
  `acknowledgedMissing`, `outcomeUnknown`; with `vm_return_limit` exactly
  10 min, the three S04 files present and well-formed, the candidate commit
  and digests observed, and `harnessBuild` at the candidate commit and not
  modified. `acknowledgedMissing` and `outcomeUnknown` must be whole counts
  but **need not be 0** on a pass: a measured loss is disclosed, not hidden
  (#1035 is a documented engine exposure);
- or a raw `fail` marked **MEASURED, DISCLOSED** (`timeLimitOnly: true`):
  only `failover_limit` was exceeded, `exceededLimits` reads
  `"failover_limit": "<measured> > 30s"` matching `failoverWithin`, the fault
  confirmed, cleanup succeeded, no never-event, `shortestStableFor` at least
  30 s, and **`acknowledgedMissing` is 0**.

**No-Go:** any `blocked` (including the harness's preflight refusals and a
VM power workflow refusal), any other `fail` (a broken data rule, for example
the members' divergence seen on 2026-11-24, a never-event, no recovery within
`vm_return_limit`, a taint or annotation left in place), a missing or
`unknown` required measurement, a different `vm_return_limit`, or a missing,
stale or malformed required file. All three runs must be Go.

**Report per run and as a distribution** across the three runs (count, range,
median): fault to taint (`fencedAfter`), taint to first acknowledged write
(`failoverWithin`), return (`returnWithin`, `returnWriteOutage`), plus
`acknowledgedMissing`, `outcomeUnknown` and `finalMaster`.

---

## (a) 24-hour soak, 1 accepted run

The soak is a **manual gate outside the automated evidence index**: the
scenario registry does not hold its lane, so the verifier does not judge it;
a maintainer judges it by the ten criteria of
`docs/testing/soak-acceptance.md` (approved 2026-12-02, #126 comment
7332933723 item 5).

### a.1 Prerequisites and authorizations

| # | Prerequisite | Where it comes from |
|---|---|---|
| 1 | **Explicit maintainer approval of the soak on `ae43ed43`.** The 2026-12-07 candidate-week authority named "the 24-hour soak" (for 2026-12-08 to 2026-12-14 UTC), but the 2026-12-10 approval for `ae43ed43` lists eight items and does not name it, so the plan treats the soak as "not run without a separate" approval. | #126 comments 7472755874 and 7575024317 ("Not run under this approval") |
| 2 | **#122 announcement before the start**, naming the window (up to 26 h of Lease, sampler 27 h), that it is exclusive, and that no fault is made. | soak-acceptance.md "Running the soak"; lab-runs.md |
| 3 | **Lab owners' permission for the sampler's reads** (`get`/`list` on nodes, on Pods and PVCs in both namespaces, `get` on `nodes/proxy`). These reads all worked with the existing account in the 5-hour rehearsal. | soak-acceptance.md; lab-handoff.md; #126 comment 7370464008 |
| 4 | **Every fault's cleanup checked first** (S04's included), and **no other campaign on the lab for the whole soak.** The Lease keeps other `make test-lab` runs and the lab launcher out; nothing else that changes the lab may run either. | candidate-campaign.md Soak row and "One run at a time on the lab" |
| 5 | **Candidate on the lab and a clean harness build** (sections 0.1, 0.2). Criterion 7 compares the identities in `LAB01/record.json` before and after and `harnessBuild` with the candidate. | soak-acceptance.md criterion 7 |
| 6 | **A host that stays up for about 27 hours**, outside the lab VMs, for the harness and the sampler, with a terminal that survives a disconnect (section 0.5). Run both on the same host so the sampler's sample times and the soak record's window come from one clock **[recommendation, not a documented rule]**. | soak-acceptance.md; lab-runs.md |
| 7 | **Room to fit:** within the authority window, and the campaign page's note that a re-soak fits only if the first soak starts by about 2026-12-12. | candidate-campaign.md "Schedule" |

The off-lab plan check (`test/lab/cmd/prepare`) **cannot be used for the
soak**: it accepts only the registered results of a registered VM-lab lane,
and `lab-installed-ha-soak` is not registered.

### a.2 Commands, in order

Choose the run ID first: the sampler needs the run namespace.

```sh
export RUN_ID=soak-24h-$(date -u +%Y%m%dt%H%Mz)
export EVIDENCE_DIR=<off-lab evidence root>/candidate-ae43ed43/$RUN_ID/harness
export SAMPLER_DIR=<off-lab evidence root>/candidate-ae43ed43/$RUN_ID/sampler
mkdir -p "$EVIDENCE_DIR" "$SAMPLER_DIR"
```

The sampler, the soak and the size readings run in separate terminals, and a
new terminal does not inherit these exports. In this first `bash` terminal,
after the section 0.3 exports and the three above, save them to one file that
only you can read, outside the evidence root (it holds lab inventory values;
never attach it to an issue or PR):

```bash
( umask 077; set -o noclobber; export -p | grep -E '^declare -x (LAB_KUBECONFIG|LAB_CLUSTER_UID|OPERATOR_NAMESPACE|OPERATOR_DEPLOYMENT|LAB_STORAGE_CLASS|SEED_ENDPOINT|SEED_BUCKET|SEED_SECRET_NAMESPACE|SEED_SECRET|CANDIDATE|MANAGER_REF|IM_REF|CLIENT_REF|RUN_ID|EVIDENCE_DIR|SAMPLER_DIR)=' > ../soak-env.sh ) && ls -l ../soak-env.sh
echo "$RUN_ID"
```

The `umask` sets owner-only access only on a file it creates, so
`noclobber` refuses to write over an existing `../soak-env.sh`, which could
have wider access. If the command reports that the file exists, it is left
from an earlier run: delete it (`rm ../soak-env.sh`) and run the command
again. `ls -l` must show `-rw-------`.

In every other terminal, from the same harness clone, load that file instead
of running the `export` lines again; running `export RUN_ID=…$(date …)` a
second time would make a different run ID:

```bash
. ../soak-env.sh
echo "$RUN_ID"    # must print the same run ID as the first terminal
```

Before starting anything, check on that host that the `timeout` command
(GNU coreutils) is available. Step 3 limits each of its `kubectl` reads with
it; without it every read fails, the loop finds no start signal, and the
soak ends blocked for missing start readings (criterion 10) even if the
harness starts:

```bash
command -v timeout >/dev/null && timeout 5 true && echo "timeout is available" || echo "timeout is missing: do not start the soak on this host"
```

If it reports `missing`, install coreutils or use another host before step 1.

**1. Start the sampler first**, in its own terminal, outside `make test-lab`
(it is read-only and takes no Lease):

```sh
bin/soak-sampler -kubeconfig "$LAB_KUBECONFIG" -context <context> \
  -cluster-uid "$LAB_CLUSTER_UID" \
  -namespace "cubrid-lab-$RUN_ID" \
  -operator-namespace "$OPERATOR_NAMESPACE" \
  -duration 27h -evidence-dir "$SAMPLER_DIR"
```

| Flag | Meaning |
|---|---|
| `-kubeconfig`, `-context` | The lab kubeconfig and context (all required) |
| `-cluster-uid` | Refuses a context whose `kube-system` UID differs, before any other read |
| `-namespace` | The soak cluster's namespace, the same as the harness's `-namespace`; listed as empty until the harness creates it |
| `-operator-namespace` | The installed Operator's namespace, sampled for restarts too |
| `-duration 27h` | Longer than the soak and the harness's `-timeout`. A sampler stopped before its duration is blocked in its own `sampler.json`; only `-evaluate` decides criterion 9 |
| `-evidence-dir` | Empty off-lab directory for `samples.jsonl` and `sampler.json` |

It samples once a minute, `kubectl get` only.

**2. Run the soak** in a second terminal, after loading `../soak-env.sh`
as shown above:

```bash
KUBECONFIG="$LAB_KUBECONFIG" make test-lab LAB_CONTEXT=<context> LAB_TARGET=<lab name> LAB_COMMAND='bin/installed-ha \
  -kubeconfig "$KUBECONFIG" -context "$LAB_CONTEXT" \
  -cluster-uid "$LAB_CLUSTER_UID" -namespace "cubrid-lab-$RUN_ID" \
  -operator-namespace "$OPERATOR_NAMESPACE" -operator-deployment "$OPERATOR_DEPLOYMENT" \
  -operator-image "$MANAGER_REF" -instance-manager-image "$IM_REF" \
  -workload-image "$CLIENT_REF" -commit "$CANDIDATE" \
  -storage-class "$LAB_STORAGE_CLASS" \
  -seed-endpoint "$SEED_ENDPOINT" -seed-bucket "$SEED_BUCKET" \
  -seed-secret-namespace "$SEED_SECRET_NAMESPACE" -seed-secret "$SEED_SECRET" \
  -soak-duration 24h -soak-check-every 30m -timeout 26h \
  -level vm-lab -evidence-dir "$EVIDENCE_DIR"' 2>&1 | tee ../console-$RUN_ID.log
echo "exit ${PIPESTATUS[0]}"
```

| Flag | Meaning |
|---|---|
| `-soak-duration 24h` | Soak length after LAB01, no default; gives 86400 s only if the run is not stopped. Cannot be combined with `-fault`, `-check` or `-backup-bucket` |
| `-soak-check-every 30m` | Time between data checks; criterion 2 requires exactly `30m` |
| `-timeout 26h` | Whole-run deadline; must exceed the soak plus its own step bounds (2 min client start, 1 min stop, twice `-data-check-within` plus 30 s), with LAB01's ~10 min on top; the harness refuses a shorter one before it creates anything |

Do not pass `-check`, `-fault` or any S04 flag. `LAB_DURATION` stays at its
default `60s` unless the maintainer decides otherwise: with it, one minute
without a successful renewal loses the Lease and ends the soak as blocked
(lab-runs.md). A longer value would tolerate a longer network gap, but also
keeps a stale Lease longer if the host dies **[maintainer choice, no
documented value for the soak]**.

**3. Record each member's data size at the start** (criterion 10), in a
third terminal with `../soak-env.sh` loaded, as the reviewer, with read-only
commands. Do not wait for `SOAK/record.json`: the harness writes it for the
first time only after the first scheduled check, `-soak-check-every` (30 min)
after the soak starts (`test/installed/soak.go`).

Use the soak's own clients as the start signal. The harness starts the
clients `soak1` and then `soak2` in the `workload-client` Pod, waits until
`soak2` has 10 acknowledged operations in `/tmp/soak2.jsonl`, and records
`startedAt` right after that wait (`startBackgroundClientWith`,
`test/installed/s06.go`; `test/installed/soak.go`). Wait for that file to
reach 10 acknowledged operations, reading it every 30 seconds. The loop
stops without a start signal if the run namespace disappears after it was
seen (the harness ended and cleaned up, for example because a client did not
start and the soak ended as blocked), or after one hour. Each `kubectl` call
is limited to 60 seconds, so a request that hangs cannot hold the loop:

```bash
NS="cubrid-lab-$RUN_ID"
deadline=$(( $(date +%s) + 3600 ))
seen_ns=0
start_seen=0
while :; do
  n=$(KUBECONFIG="$LAB_KUBECONFIG" timeout 60 kubectl --context <context> -n "$NS" exec workload-client -c client -- sh -c 'grep -c "\"acknowledged\"" /tmp/soak2.jsonl 2>/dev/null' || true)
  if [ "${n:-0}" -ge 10 ] 2>/dev/null; then start_seen=1; break; fi
  # Empty output with exit 0 means the namespace does not exist; a failed read is not counted.
  if ns=$(KUBECONFIG="$LAB_KUBECONFIG" timeout 60 kubectl --context <context> get namespace "$NS" -o name --ignore-not-found); then
    if [ -n "$ns" ]; then seen_ns=1
    elif [ "$seen_ns" = 1 ]; then echo "the run namespace was removed before soak2 had 10 acknowledged operations"; break; fi
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then echo "no start signal within one hour"; break; fi
  sleep 30
done
if [ "$start_seen" = 1 ]; then
  date -u +%Y-%m-%dT%H:%M:%SZ | tee ../soak-started-seen-$RUN_ID.txt
else
  date -u +"%Y-%m-%dT%H:%M:%SZ start readings missing: no start signal" | tee ../soak-start-missing-$RUN_ID.txt
fi
```

The one-hour limit is a reviewer's choice, not a harness bound
**[recommendation, not a documented rule]**: the clients start after LAB01
(about 10 minutes on earlier runs), and the harness allows each client
2 minutes to start (`s06ClientStart`, `test/installed/s06.go`). Start the
loop right after starting the soak.

Only if `../soak-started-seen-$RUN_ID.txt` was written, read the sizes at
once:

```sh
for m in ha-0 ha-1 ha-2; do
  date -u +%Y-%m-%dT%H:%M:%SZ
  KUBECONFIG="$LAB_KUBECONFIG" kubectl --context <context> -n "cubrid-lab-$RUN_ID" exec "$m" -c cubrid -- du -sk /var/lib/cubrid/databases
done | tee ../du-start-$RUN_ID.txt
```

The harness names its cluster `ha` (`haClusterName`, `test/installed/ha.go`),
so the members are `ha-0` to `ha-2`.

After the first check, when `SOAK/record.json` exists, write its `startedAt`
next to these reading times in the review. The harness notices the same file
on its own poll (`-poll`, 3 s by default), so `startedAt` can be a few
seconds after the signal; the readings should otherwise come within a few
minutes of `startedAt`. **[Not confirmed]**: this start signal is read from
the harness code and has not been used on a lab run. If the loop ends
without a start signal (it then writes `soak-start-missing-$RUN_ID.txt`), or
the readings and `startedAt` are far apart, record that the start readings
are missing; the soak is then blocked
(criterion 10).

**4. Leave it running.** Do not stop the run to shorten it. Watch only with
read-only reads. If you must stop it (a resident cluster or node unhealthy,
the Lease about to be lost), press Ctrl-C **once** so the harness cleans up;
the soak is then blocked and a new soak is needed.

**5. Record the end sizes**, as close as possible before the final check
(the run deletes its namespace at the end, so a reading after the run is not
possible): repeat step 3 into `du-end-$RUN_ID.txt`. **[Not confirmed]**: the
acceptance page says "at the soak's end" but gives no exact moment; the
harness's final check starts at `-soak-duration` after the soak's start, so
take it in the last minutes before that. A missing reading leaves the soak
blocked.

**6. Judge the sampler against the soak's window** once the harness ended:

```bash
bin/soak-sampler -evaluate "$SAMPLER_DIR/samples.jsonl" -soak-record "$EVIDENCE_DIR/SOAK/record.json" | tee ../evaluate-$RUN_ID.json
echo "exit ${PIPESTATUS[0]}"
```

Exit 0: the samples cover the window (`complete`). Exit 1: blocked, or the
record has no `startedAt` or `endedAt`. Stop the sampler after this (it ends
by itself at 27 h).

**7. Cleanup checks** (section 0.6): no Lease, no run namespace, nodes
`Ready` and schedulable, resident clusters `Ready`.

**8. Write the review** of criterion 8 and post it with the outcome on #126.

### a.3 Duration and stop conditions

- About 10 minutes of LAB01, 24 hours of soak, the final check and cleanup:
  24.3 to 26 hours of exclusive Lease (the earlier 5-hour rehearsal held it
  5 h 4 min). The sampler runs 27 hours.
- The harness fails `SOAK` at once on a broken data rule at any check and
  stops the clients. A check that cannot read its rows within 2 minutes is
  `unread`, and the soak goes on but ends blocked. A timeout, a signal or a
  lost Lease before the final check ends it blocked.
- Stop by hand only for an unexpected lab state; report it on #122 and #126.

### a.4 Evidence to keep

- Harness: `summary.json`, `junit.xml`, `SOAK/record.json` (rewritten after
  every check), every `SOAK/check-<n>.json`, `LAB01/record.json`,
  `LAB01/history.jsonl`, `LAB01/data-check.json`.
- Sampler: `samples.jsonl`, `sampler.json`, and the `-evaluate` output.
- The two `du` tables with their UTC times, the console logs, the #122
  announcement link and a handoff row (lab-handoff.md).
- The written review (criterion 8).

**How it feeds the release evidence:** the soak is not judged by the
verifier and does not go into the automated index's runs. Do **not** put the
soak bundle in the verifier's `-runs` directory: every directory there that
the index does not name makes the candidate No-Go, and an indexed run must
belong to a registered lane, which the soak lane is not. Its outcome is
recorded by the review on #126 as a manual gate (the verifier lists manual
gates it does not check). Where the soak bundle is retained durably is
**[Not confirmed]** (#94 is open); publishing it as an asset would again be a
separate publish action for the maintainer to decide.

### a.5 Pass and fail, stated plainly

The soak is **accepted** only when all ten hold and the review of criterion 8
is posted:

1. One uninterrupted run made the whole soak: one `startedAt`, one `endedAt`;
   not restarted, resumed or stitched together.
2. `checkEvery` is `30m0s`.
3. The harness's own `SOAK` result in `summary.json` is `pass`, as recorded.
4. `soakSeconds` is at least 86400.
5. `checksUnread` is 0 and no check has the verdict `unread`.
6. Every check's `acknowledgedMissing` is 0.
7. The identities before and after in `LAB01/record.json`, and `harnessBuild`,
   are the candidate's commit and manager and Instance Manager digests.
8. Every master change, restart and failed or unknown operation is listed
   with its UTC time, what was observed and its cause (or "not known"); the
   review also states the storage figures, every pressure or not-Ready
   interval and the members' keepalive sysctls.
9. The sampler has a complete sample at least every 5 minutes over the soak
   window (`-evaluate` exits 0; a gap of exactly 5 minutes is allowed).
10. Each member's `du -sk /var/lib/cubrid/databases` is recorded at the start
    and at the end, with times. No growth limit is set.

**Failed:** `SOAK` is a failure, or a check found an acknowledged write
missing (criteria 3 and 6). A review never turns a failure into a pass.

**Blocked** (not accepted; a new soak is needed): any other criterion unmet,
for example an unread check, less than 86400 s, a stop before the final
check, a sampler gap over 5 minutes or no sampler record, a missing `du`
reading, a criterion that cannot be read, or no review.

**Not candidate evidence:** identities that differ from the candidate.

A master change, a restart, or a failed or unknown operation does **not**
fail the soak by itself; each must be listed and reviewed. Two notes for the
review, from the acceptance page and the 5-hour rehearsal: each check's
`operations` counts include LAB01's clients, so `failed` reads 1 from the
first check on (the deliberate write refused with -581 through the
read-only Service), while `summary.json` counts the soak's clients alone;
and the kubelet's volume figures on `local-path` are the node file system's,
not a member's own size, so use the `du` table for member sizes.

### a.6 Review aid: check the sampler's Pod identities for criterion 9

The frozen sampler counts a sample as complete when it holds any Pod entry,
even one with an empty namespace, name or UID (#126 comment 7679021822).
`-evaluate` therefore cannot show that every counted sample really read a
Pod. As that comment asks, the review checks the identities itself and
recomputes the gaps from the samples that pass. This aid does not replace
`-evaluate`, which still decides criterion 9; when the two disagree, the
review records both results and treats criterion 9 as not shown.

The script below uses only the Python standard library and reads two files.
It flags each sample in the soak window that is not complete by the
sampler's own rule, or
that has a Pod with an empty namespace, name or UID, or a Pod outside the
two sampled namespaces. It then measures the longest stretch of the soak
window (`startedAt` to `endedAt` in `SOAK/record.json`) without a sample
that passes, against the same 300 s limit. It exits 1 when that stretch is
over the limit, or when the record has no complete window to check (run it with `set -o pipefail` when its output goes through `tee`). Save it outside the evidence directory, for example as
`/tmp/soak-identity-check.py`, and run it with `python3 -I`:

```python
import json, re, sys
from datetime import datetime

def ts(v):
    if not v or v.startswith("0001-01-01"):
        return None
    m = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)", v)
    if not m:
        raise ValueError("not an RFC 3339 time: " + v)
    frac = (m.group(2) or "").ljust(6, "0")[:6]
    zone = "+00:00" if m.group(3) == "Z" else m.group(3)
    return datetime.fromisoformat(m.group(1) + "." + frac + zone)

samples_path, record_path, ns1, ns2 = sys.argv[1:5]
namespaces = {ns1, ns2}
rec = json.load(open(record_path))
start, end = ts(rec.get("startedAt")), ts(rec.get("endedAt"))
if start is None or end is None or end <= start:
    sys.exit("cannot check: the record has no complete window (startedAt before endedAt)")

usable, flagged = [], []
for line_no, line in enumerate(open(samples_path), 1):
    if not line.strip():
        continue
    s = json.loads(line)
    at, fin = ts(s.get("at")), ts(s.get("finishedAt"))
    nodes = [n for n in (s.get("nodes") or []) if isinstance(n, dict)]
    pods = s.get("pods") or []
    storage = {st.get("node") for st in (s.get("storage") or []) if isinstance(st, dict)}
    problems = []
    if s.get("errors"):
        problems.append("read errors")
    if at is None or fin is None or fin < at:
        problems.append("times")
    if not nodes or any(not n.get("name") or n["name"] not in storage for n in nodes):
        problems.append("nodes or storage")
    if not pods:
        problems.append("no Pod")
    for p in pods:
        if not isinstance(p, dict) or not p.get("namespace") or not p.get("name") or not p.get("uid"):
            problems.append("Pod without namespace, name or UID")
            break
        if p["namespace"] not in namespaces:
            problems.append("Pod outside the two namespaces: " + p["namespace"])
            break
    if at is not None and not start <= at <= end:
        continue
    if problems:
        flagged.append((line_no, s.get("at"), problems))
    else:
        usable.append(at)

usable.sort()
points = [start] + usable + [end]
gaps = [(b - a).total_seconds() for a, b in zip(points, points[1:])]
longest = max(gaps)
print(f"window {start.isoformat()} to {end.isoformat()}")
print(f"usable samples in the window: {len(usable)}; flagged samples: {len(flagged)}")
for line_no, at, problems in flagged:
    print(f"  line {line_no} at {at}: {'; '.join(problems)}")
print(f"longest stretch without a usable sample: {longest:.0f} s (limit 300 s)")
sys.exit(0 if longest <= 300 else 1)
```

```bash
python3 -I /tmp/soak-identity-check.py \
  "$SAMPLER_DIR/samples.jsonl" "$EVIDENCE_DIR/SOAK/record.json" \
  "cubrid-lab-$RUN_ID" "$OPERATOR_NAMESPACE" \
  | tee ../identity-check-$RUN_ID.txt
```

Put its full output in the review with the `-evaluate` output. Before the
review relies on a restart list, check that every Pod it names has a
namespace, name and UID in the samples on both sides of the restart; do not
infer a missing restart from the summary alone.

---

## (c) Slave-node drain with no spare node: no rerun on this candidate

The three runs of the node drain scenario for a slave with no spare node
(S15, `drain-slave-node`) on 2026-12-10 UTC failed by the expectation in force
at `ae43ed43`: writes through `-rw` were expected to continue, and the write
quarantine closed them for the drain instead
([#126 results](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7580506307),
[analysis](../reviews/vm-lab-failure-analysis-2026-12-11.md)). On 2026-12-12
UTC the maintainer chose to keep the write-quarantine rule, to amend the
expectation in draft PR #1231, and to accept the three failed runs as a known
issue of v0.1.0 ([disposition on #126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7644359115)).

**Do not rerun this variant on `ae43ed43` with either harness.**

- **With the candidate's own harness:** it still applies the old expectation,
  so a run judges the same quarantine as a failure again. Rerunning until a
  pass is against the repository rules, and a new failure adds nothing.
- **With the harness of #1231:** it is built from a later commit. The
  candidate verifier refuses a VM-lab record whose `harnessBuild.revision`
  is not the candidate's commit (section 0.2, and
  [release-candidate review](release-candidate-review.md)), and every
  attempt on the candidate must be indexed (scenario contract, "Every attempt
  is indexed"). Such a run could not count, and its refused record would be
  one more No-Go input for the candidate.

The three runs keep their `fail` records in the release evidence index, and
the release decision for `ae43ed43` names them with the maintainer's
disposition. Lab time goes to the power-off runs (section (b)) and the soak
(section (a)).

**On the next candidate**, after #1231 is merged: run both variants with the
harness built at that candidate's commit. Record the first runs that take the
quarantine path without `-failover-limit`, as baselines for recovery measured
from the uncordon (`failoverFrom: uncordon`), before a judged run with a
limit counts (scenario contract, S15).

## 5. What this runbook could not confirm

1. **The VM power commands.** The command, its arguments and the
   variables it reads come from the lab repository and earlier run notes
   (#80 comment 7315779549), not from this repository, and could not be read
   from here. Not confirmed: the exact arguments, whether the node is read
   from `$NODE`, the absolute path on the harness host, and what the status
   command prints.
2. **What the "fresh signature" is mechanically.** The decisions require a
   fresh signature for each power-off run with the same key allowed
   (#126 comments 7472755874 and 7502435346). How a signature is made and
   checked is defined by the lab repository's VM power documentation and
   must be checked there.
3. **Naming the worker in advance.** Whether one VM power announcement may
   name all three workers. If it can name only one and the run's master is
   elsewhere, the attempt ends blocked and, being indexed, makes S04 No-Go.
4. **Resident-cluster companion procedure.** It is described in #122 records
   and in `docs/observability.md` ("Return to service"), but not scripted
   here, and the harness does not wait for the resident clusters' barriers
   before removing its own taint. Who runs it, and its announcement for each
   run, need the maintainer's confirmation. No coordinator exists that keeps
   the taint until every resident cluster's barrier is enforced, so row 12 of
   b.1 limits any later run to workers with no resident database members
   until one does.
5. **Soak authorization.** The 2026-12-10 approval for `ae43ed43` does not
   name the soak; a separate explicit approval is needed. Whether the
   backup and restore rows must run before it is also open.
6. **Timing of the end-of-soak `du` reading.** The acceptance page says "at
   the soak's end" without an exact moment; the namespace is deleted when the
   run ends.
7. **`LAB_DURATION` for a 26-hour run.** No documented value beyond the
   default `60s`.
8. **Same host for sampler and harness.** A recommendation of this runbook,
   not a documented rule.
9. **Durable evidence location and the pre-release.** The pre-release
   `evidence-v0.1-ae43ed43caa4` does not exist; creating it and uploading
   assets are separate publish actions for the maintainer. Retention and
   custody are open on #94. How sanitized public assets and the index's
   SHA-256 digests are kept consistent is not specified beyond section 4 of
   `docs/testing/release-candidate-review.md`.
10. **Owning issue for S04 results.** The contract names #115 for S04's
    VM-lab validation; earlier S04 results went to #546 and #110. Which one
    the maintainer wants, besides #126, is not confirmed.
11. **Lab-hour estimates.** All durations are estimates from earlier runs on
    older builds; none was measured on this candidate.
