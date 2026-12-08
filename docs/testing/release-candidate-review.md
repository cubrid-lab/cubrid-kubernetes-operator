# Release candidate evidence review — preparation worksheet

> [!IMPORTANT]
> **Not a release verdict or a new test contract.** This page is a review
> worksheet for [candidate qualification #126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126).
> No candidate was installed, faulted, validated, or approved by creating it.
> The [scenario contract](scenario-contract.md) defines the oracles,
> required variants, result vocabulary and file formats; [ROADMAP.md](../../ROADMAP.md)
> owns implementation and validation status. If this worksheet disagrees with
> either source, correct the worksheet rather than weakening the source.

This page helps reviewers move from a set of scattered CI and laboratory runs
to **one candidate-specific acceptance decision**. It does not add a release
gate, copy historical results into the new candidate, or replace the
[immutable release evidence index](scenario-contract.md#release-evidence-index).
The actual run records belong in their scenario-owning issue and retained
artifact bundle, not in this prose.

## 1. Freeze the identity being judged

Before choosing a result, fill in the actual values, and keep this worksheet
with the review. An unknown digest or missing observation is **unknown**, not
an empty string that happens to compare equal.

| Candidate identity | Exact value / source to record |
|---|---|
| Reviewed source commit (full 40-character SHA) | _Not assessed_ |
| Candidate install manifest + SHA-256 | _Not assessed_ |
| Operator image repository and observed digest | _Not assessed_ |
| Derived Instance Manager image and observed digest | _Not assessed_ |
| Workload client image digest (the `workload-client` image of the same `dev-images.yml` run; the VM-lab runs' `-workload-image`) | _Not assessed_ |
| CUBRID base image identity and observed engine build | _Not assessed_ |
| Kubernetes distribution/version, architecture, StorageClass (CSI untested) | _Not assessed_ |
| Storage and object-store scope, including retention | _Not assessed_ |
| Release-PR identity and non-publishing #124 dry-run link | _Not assessed_ |
| Approved VM-lab reservation, context/ownership and fault authority | _Not assessed_ |
| Evidence destination, custodian, access and retention/expiry policy | _Not assessed_ |

The candidate images are the manager and Instance Manager images that
`dev-images.yml` pushed as `main-<full sha>` for the frozen commit, the
merge commit of the release PR (maintainer decision of 2026-12-02 UTC on
#126). Record both digests from the job summary of the successful
`dev-images.yml` run on `main` for that commit, and that run's URL; never
read them from the registry, where another workflow could have pushed the
tag first. If that run failed, or found the tag already present, there is
no candidate. Never re-run that run once it succeeded: the rerun fails on
the existing tags and the commit loses its candidate. Publication copies exactly those digests and builds nothing
(promote mode, described in
[release-version-check.md](release-version-check.md#promote-mode-the-candidate-images-copied-by-digest)),
and refuses digests that the run's `dev-image-digests-<sha>` artifact does
not name; a rebuild, or any other digest, is a new candidate.

Before approving the `production` environment, reviewers also confirm that
the `manager` and `instance-manager` packages on GHCR are public: the
release is read back without credentials after the push. The publishing
workflow checks this before the push as well, but a package made private
after that check would still stop the read-back only after the images were
pushed.

The tag requested in a manifest is not proof of the image the Pod ran.
The derived Instance Manager digest does not identify the CUBRID base
image on its own. Record both intended and **observed** identities.
Use the [compatibility limits](../compatibility.md) and
[controlled lab instructions](lab-runs.md); do not treat a local-path,
single-node or emulated run as the three-VM k3s `local-path` reference
environment, and do not read any run as evidence of CSI behavior.

### Running the Kind suite on the candidate's images

By default the Kind suite builds the manager and Instance Manager images
from the checkout and loads them with `kind load`, which imports them under
digests no registry holds. To test the candidate's own registry images, set
both `E2E_CANDIDATE_MANAGER_IMAGE` and
`E2E_CANDIDATE_INSTANCE_MANAGER_IMAGE` to an image pinned by digest
(`<registry/repository>@sha256:<64 lowercase hex>`), or give the
`candidate-manager-image` and `candidate-instance-manager-image` inputs of a
manual `test-e2e.yml` run, which accepts only this repository's GHCR images.
Then:

- Only one of the two, a tag, or any other form stops the run before
  anything is built. Nothing falls back to a local build.
- The Kind nodes pull both images by digest with `crictl pull`. A pull that
  fails after its retries is an environment failure (`blocked`), as a failed
  image load is.
- `summary.json` records `operatorImageDigest` and `cubridImageDigest` from
  the Pods' `imageID`, never from the requested reference. A Pod that ran
  another digest, or a used image that no Pod was seen running, fails the run.
- The test-only images, the fake Instance Manager and the SQL workload
  client, are still built locally and are never recorded as candidate images.
- The run's commit is still the checkout's `git rev-parse HEAD`. Check out
  the candidate commit; the suite does not compare the images' revision label
  with it.

Pulling from GHCR needs the packages to be readable without credentials,
or registry credentials configured on the Kind nodes.

## 2. Expand v0.1 required and measured scenarios by variant

The table below is **only a navigation list of scenario families**. It has
no results and does not enumerate variants. Expand the v0.1 must-pass and
measured/safety-reviewed families into their exact variants using
[Required scenarios](scenario-contract.md#required-scenarios) and the
[2026-11-21 v0.1 release scope](../../ROADMAP.md#current-execution-gates--2026-11-21-scope-decision).
S09 automatic retained-data rejoin is deferred to v0.2; S10 explicit rebuild
remains required. Historical raw failures and scenario contracts are not
reclassified by that release-scope decision. A result from another lane or
a lower level cannot fill a higher-level requirement.

| Scenario | What its evidence must establish | Contract level / boundary |
|---|---|---|
| S00 | Install, write/read and Pod recovery | Real database on Kind |
| S01 | Three-member HA and RW/RO access | Real database on Kind |
| S02 | Replication under acknowledged writes | Real database on Kind |
| S03 | Primary Pod failure, reconnect, recovery and timing | Real database on Kind; abrupt must-pass, graceful measure + safety review |
| S04 | Primary VM power failure and return | VM lab; role/routing recovery required, timing and acknowledged-loss measured; Kind is not a substitute |
| S05 | Broker failure, client results and HA stability | Real database on Kind; expand variants |
| S06 | Operator interruption and continuity | Real database on Kind; expand variants |
| S07 | Network partition and safe write-path behavior | VM lab; measure closure and prove no managed `-rw` acknowledgements after closure |
| S08 | Replication lag followed by repeated failures | VM lab; not a separate required result: counted through repeated S04 and S07 runs (maintainer decision 2026-11-23, #126) |
| S09 | Automatic rejoin of retained data (v0.2) | Deferred; not a v0.1 release acceptance gate. The Kind S03 steps record S09 `clean` (`ha-former-primary-rejoin-clean`) separately; it is not counted, and a `fail` or `blocked` one is reviewed |
| S10 | Rebuild after PVC loss without overwriting source | Real database on Kind |
| S11 | Backup, interrupted/failed operations and artifact verification | Real database on Kind contract level; use required installed-lab paths |
| S12 | Restore into a new cluster and dataset/convergence checks | Real database on Kind contract level; use required installed-lab paths |
| S13 | Cluster deletion and PVC retention | Real database on Kind; expand variants |
| S14 | Authentication, credential handling and token changes | Real database on Kind; expand variants |
| S15 | Node drain, PDB behavior and SQL | Multi-node Kind; VM lab for real node behavior |

**Important distinction:** an unfiltered `make test-e2e` run has the
particular required `kind` lane described in the contract. It does **not**
run every S00–S15 family or independently establish the mandatory VM and
installed-HA recovery requirements. A successful `lab-installed-smoke`
or `lab-installed-ha` baseline likewise is not a blanket S00–S15 pass.
Check the exact lane and the variant in the original result. Do not mark
an unexecuted fault `not_applicable` because a command did not select it.

## 3. Review one observed result at a time

For **each in-scope required or measured lane, scenario and variant**, the reviewer records
the following alongside its run identity. Blank fields mean **not assessed**,
not `pass`. Do not paste example run IDs or assume the test met its limits.

| Field | Required observation |
|---|---|
| Lane / scenario / variant | Exact canonical values as recorded in `summary.json` |
| Original run | Immutable run ID, UTC start/end, original CI or lab URL |
| Environment | Source commit, observed images, engine, node and storage details |
| Recorded verdict | One of the contract's actual recorded results |
| Independently judged verdict | Recomputed from the evidence, with reviewer and UTC date |
| Fault and recovery | Confirmed start/stop boundaries, affected member and client path |
| SQL / data | Attempt, acknowledgement, failure or unknown history; per-member keys and values |
| Timings | Observed recovery duration, limit and sampling/clock uncertainty |
| Original artifacts | Exact `summary.json`, `junit.xml`, history, timeline and required scenario files |
| Diagnostics and limits | Missing, truncated or stale data, failed collection and unverified hypotheses |
| Reproduction / follow-up | Original negative run, linked correction and later rerun, if any |

The canonical [release evidence index](scenario-contract.md#release-evidence-index)
already defines `recorded` versus `judged`, candidate versus observed
`environment`, and the file states `archived`, `listed`, and
`unavailable`. **Use that schema rather than inventing another JSON
manifest.** A recorded `pass` whose mandatory raw evidence is absent cannot
be independently accepted as `pass`.

To generate a read-only Markdown inventory, place the unpacked bundles in a
directory named for their respective run IDs. Pass the immutable release
evidence index and the parent directory to the reporter:

```sh
go run ./test/evidence/cmd/candidate-matrix \
  -index candidate-index.json -runs ./retained-runs > candidate-matrix.md
```

The reporter matches each local summary to the index, checks SHA-256
digests for the summary, JUnit and listed scenario files, and shows the
recorded verdict alongside the verdict supported by the local evidence.
Rows retain their run's lane and level. The run table identifies filtered
and unfinished runs, missing bundles or files, mismatched revisions and
images, and lanes the evidence reader could not validate. The separate
**v0.1 scope** column labels requirements as mandatory pass, mandatory
measurement and safety review, v0.2 deferred, conditional or unmapped.
It **does not** change any raw or independently judged result, nor does
a measured-only classification make a failed S04/S07 or graceful S03
run eligible for release automatically. A reviewer must establish the
scenario's required safety, recovery, identity and SQL evidence by hand,
and only then record the separate release-scope verdict in the indexed
candidate review. Unknown/unmapped variants need a maintainer decision,
not a default pass. Related evidence stays in its original run directory.

Use GitHub Actions run or artifact URLs in this repository for `source`,
or, for a VM-lab run, an asset of this repository's pre-release
`evidence-v0.1-<commit12>` of the candidate, as the
[release evidence index](scenario-contract.md#release-evidence-index)
defines it.
The report omits raw log content, archive locations, and local paths. The
[generated sample](../../test/evidence/cmd/candidate-matrix/testdata/sample.md)
uses synthetic inputs and a placeholder Actions link. Keep manual judgement
of SQL, repetitions, soak results, and release approval in the candidate
review. The runs and repetitions the campaign makes are fixed in the
[candidate campaign table](candidate-campaign.md).

### v0.1 Go/No-Go verifier

The same command with `-verify` judges the indexed runs against the
[v0.1 candidate acceptance](scenario-contract.md#v01-candidate-acceptance--2026-11-21-decision)
table. It exits `0` only for **AUTOMATED CHECKS GO — manual gates
pending**; **NO-GO** and **REVIEW REQUIRED** exit `1`. Even the first is
not release approval: the report lists the manual gates it does not check.

```sh
go run ./test/evidence/cmd/candidate-matrix -verify \
  -index candidate-index.json -runs ./retained-runs > candidate-verdict.md
```

The report lists each run's check, one row per required variant and one
row per recorded result with its raw recorded verdict, the verdict its
evidence supports now and the separate v0.1 verdict. It writes nothing
into the bundles. The rules, failing closed:

- Every run must be the indexed bundle: `summary.json`, `junit.xml` and
  every file the index lists or archives must be present, non-empty and
  match its SHA-256 digest. The run must have finished, belong to a
  registered lane (not `kind-filtered`), and record the candidate's full
  commit and both image digests. A run records each image either as the Pod
  image ID `<registry/repository>@sha256:<64 lowercase hex>` (installed
  VM-lab runs, and Kind runs on the candidate images of section 1) or as a
  bare `sha256:<64 lowercase hex>` (a Kind run on locally built images,
  which records the local image ID and so never matches a registry
  digest); a tag, a missing or short digest, uppercase, text after the hex
  or a second `@` records no digest. The candidate's digests stay bare, and
  the verifier compares only the digest part with them: the repository is
  not compared, because the digest alone identifies the image content. A
  refusal names the image that differs, manager or Instance Manager, with
  the expected and the recorded digest. The
  index `environment` still repeats `summary.json` verbatim. It must have
  passed its lane, or every
  problem it or the evidence reader records must belong to a result the
  verifier judged as not Go; any other problem, such as a credential in
  the evidence, a step without its label or a suite deadline, blocks the
  run. A run that fails any of these makes the candidate No-Go and
  qualifies none of its results.
- A Kind run's image digests are also checked against what ran, because
  `summary.json` and the index could be rewritten together. Every Pod
  snapshot an indexed `<scenario>/cluster/index.json` names
  (`operator-pods.json`, `pods.json`) must be in the bundle. In it, the
  `manager` container of each Operator Pod must report the candidate's
  manager digest, and every container of each database Pod the candidate's
  Instance Manager digest, as the digest part of its `imageID`. A container
  that had not started when the snapshot was taken reports no image ID and
  is skipped; one that had started and reports none, or reports another
  form, is No-Go. The run must show at least one started container of each
  image. These snapshots are not themselves indexed by digest, so a bundle
  rewritten together with them is still detected only by comparing the
  bundle with its Actions artifact digest. VM-lab runs are checked from
  their own record instead (next item).
- A VM-lab run is also checked against what its harness recorded of itself
  and of what ran, in its `LAB01/record.json`; the two smoke lanes
  (`lab-installed-smoke`, `lab-preallocated-component-smoke`) record
  `LAB00/record.json` instead, where the same checks apply except the workload
  client one. The record must be indexed with a digest and readable, and a run
  none of whose results could count as Go (for example an attempt the lab
  refused before it created anything) is judged by its results alone. Each
  refusal names the value that differs:
  - **Workload client image.** The candidate's `workloadImageDigest` must be
    the digest of `expectedWorkloadImage`, the digest-pinned image the run was
    given. A tag, a missing value or another digest is refused.
  - **Harness build.** `harnessBuild.revision` must be the candidate's full
    commit and `harnessBuild.modified` must be `false`. A different commit,
    `modified: true`, and `unknown` or a missing value for either are refused.
    The harness is built from a clean clone at the candidate commit
    ([harness build](installed-smoke.md#harness-build)); a harness built from
    another commit is not accepted.
  - **Observed images.** The manager Pods of `operator` and `operatorAfter`
    must each report the candidate's manager digest as their `imageID`, and
    the member Pods of `members` and `membersAfter` (the database Pod
    `database` for a smoke lane) the candidate's Instance Manager digest. An
    observation that is missing or empty, a Pod with no image ID, or an image
    ID in no digest form is refused, and so is another digest. Only the digest
    part is compared, so a bare digest and `<repository>@sha256:<hex>` are the
    same, as for `summary.json`; the repository grammar is the one the
    harness accepts for a digest pin, so a pin without a path is read, and a
    tag is not. The `members` and `membersAfter` observations must name the
    same Pods (by name and UID). A record that holds one key twice, or two
    keys that differ only in case, is refused as unreadable.
  - **What this covers.** The base cluster and the manager as LAB01 saw them
    before and after its own steps. It does not cover Pods created later in a
    run (a rebuilt member, a restored cluster, or the replacement manager
    after an Operator restart); their images are not read from this record.
- A required variant is every registered result, at the Kind and VM-lab
  levels, of S00–S07 and S10–S15 whose v0.1 scope is must-pass or
  must-measure. It is Go only when it has at least one record and every
  record of it is Go; a missing variant is No-Go.
- A must-pass record is Go only when its evidence supports a `pass` and
  its cleanup did not fail. `fail`, `blocked`, `not_run`,
  `not_applicable` or a pass without its evidence is No-Go.
- A record that could count as Go (a `pass`, or a must-measure record
  marked `timeLimitOnly`, `noPromotion` or `noTriggerMasterKept`) must
  list every file the
  [minimum evidence table](scenario-contract.md#minimum-evidence-of-each-required-result)
  names for its result, and each must be well formed: one JSON object in a
  `.json` file, a JSON object on every line of a `.jsonl` file and at
  least one in it, every `timeline.jsonl` line (and on Kind every
  `history.jsonl` line) timed within the run, and every S10
  `rebuilt-member-health.jsonl` step started and ended within the run. A missing, malformed, truncated or stale file is No-Go,
  named in the reason. Logs, cluster snapshots, the manager's memory and
  the optional files are not required of a result, though a Kind run needs
  its Pod snapshots for the image check above. Any other record keeps its raw
  verdict as its reason.
- A must-measure record (S03 `graceful`, S04 `power-off`, the S07
  variants) must also record a confirmed fault and every measurement its
  rule lists, each of its kind: a duration or number of seconds, a whole
  count, a non-empty name, or a non-empty map of counts; `unknown`, an
  empty value or another type is No-Go. Acknowledged writes on the
  established S07 session after the managed `-rw` path was observed closed
  must be `0`, every S07 variant must miss no acknowledged write
  (`acknowledgedMissing`) and hold no rows that differ between members
  (`membersDiverged`), and S03 `graceful` must miss no acknowledged write.
  S04 `power-off` must record `acknowledgedMissing` and `outcomeUnknown`
  as whole counts, which need not be `0`. The raw verdict is always shown
  as recorded.
- The registered S07 variants cut network traffic both ways. An S07 record
  whose `partitionDirection` measurement is `inbound`, `outbound` or any
  value other than the name `both` (an empty or non-string value included)
  is No-Go, whatever its verdict or marker; a record without the
  measurement predates one-way cuts and is judged as a both-ways cut.
- A must-measure record whose raw `fail` the runner recorded as caused by
  time limits alone (`timeLimitOnly: true` with `exceededLimits` in
  `summary.json`) is **MEASURED, DISCLOSED** and counts as Go for the
  candidate (decision 2 on #126, 2026-11-23 UTC). It qualifies only when
  the raw and judged verdicts are `fail`, the fault is recorded as
  confirmed, the cleanup is recorded as succeeded, no never-event is
  recorded, every limit the runner records for the variant is recorded
  with a set duration (a baseline run never qualifies), each
  `exceededLimits` entry names a must-not-exceed limit of the variant
  (`failover_limit` for S03 `graceful`, or `rejoin_limit` in an S03
  record written before S03 stopped being judged by it; `failover_limit`
  for S04, `quarantine_limit` for S07 `master-isolated` and
  `higher-rank-isolated`; none for S07 `slave-isolated`, which since the
  decision of 2026-12-08 UTC on ADR-0005 section 8 must stop new-connection
  writes within `quarantine_limit` and have its path seen closed earlier than
  60 s after the cut, so the marker on it is No-Go) and reads
  `<measured> > <limit>`
  with the recorded limit and a measured value over it, that measured
  value equals, to the millisecond the runners round to, the measurement
  the limit judges (`recoveryTime` for `failover_limit` and
  `allMembersBackWithin` for `rejoin_limit` in S03, `failoverWithin` in
  S04, `quarantineWithin` in S07), each limit a measurement must reach is
  reached by its recorded measurement (`stableFor` for `stable_period` in
  S03, `shortestStableFor` for `stable_period` in S04, `partitionHeldFor`
  for `partition_duration` in S07), every measurement
  and safety rule of the item above holds, and no acknowledged write is
  missing (S04 and S07) and no rows differ between members (S07). The
  verifier checks these measurements itself instead of trusting the
  runner's marker; a measurement that is missing or unreadable is No-Go. The report shows
  each exceeded limit with its measured value. Without the field, or with
  any of these missing, the raw `fail` is No-Go. A must-pass record with
  the field stays No-Go.
- A blocked S07 `master-isolated` record that the runner recorded as the
  end of a run in which CUBRID promoted no member (`noPromotion: true`) is
  **MEASURED, DISCLOSED — no promotion** and counts as Go for the candidate
  (decision 3 on #126). It qualifies only with a raw and judged `blocked`,
  a confirmed fault, a succeeded cleanup, no never-event, `quarantine_limit`
  and `partition_duration` recorded with set durations, `partitionHeldFor`
  at least `partition_duration`, the managed `-rw`
  path's closure measured and no acknowledged write after it, no
  acknowledged write missing, no rows differing between members, and
  every other measurement of the item above. The report says it is not a
  failover pass. The marker on another variant or result, both markers on
  one record, or any missing proof is No-Go.
- A blocked S07 `master-isolated` record that the runner recorded as the
  end of a run in which no quarantine trigger fired and the cut-off master
  stayed the only active master (`noTriggerMasterKept: true`) is
  **MEASURED, DISCLOSED — cut-off master kept, no trigger** and counts as
  Go for the candidate (decision of 2026-12-02 UTC on #126, item 7). This
  accepts a run that was No-Go before; the managed `-rw` path stayed open,
  so no closure is proven. It qualifies only with the proof the
  [scenario contract](scenario-contract.md#v01-candidate-acceptance--2026-11-21-decision)
  lists: a raw and judged `blocked`, no other marker, a confirmed fault
  held for `partition_duration`, no trigger observed, no other member
  unread or an active master in any role sweep, the cluster settled on the
  cut-off master, no acknowledged write missing and no rows differing. The
  marker on any other result, or any missing proof, is No-Go. When the
  runners set the three markers is described in
  [installed HA](installed-ha.md#time-limit-only-failures-and-runs-without-a-promotion)
  and in the [scenario contract](scenario-contract.md#v01-candidate-acceptance--2026-11-21-decision).
- S08 is counted through repeated S04 and S07 runs on the candidate
  (maintainer decision 2026-11-23, #126), so it is not a required variant.
  A recorded S08 result is **NOT COUNTED** with that reason, and a `fail`,
  `blocked` or failed cleanup of it is **REVIEW REQUIRED**. The report lists
  the S08 coverage among the manual gates; the number of repetitions is not
  yet decided. S10 has two registered must-pass results, `ha-pvc-loss-rebuild`
  (Kind) and `installed-ha-pvc-loss-rebuild` (VM lab). Each is judged by
  `rebuild_limit`, 5 minutes on Kind and on the VM lab since the
  [maintainer decision of 2026-11-23](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7096254639),
  and like any other must-pass result: a `blocked` result, such as one
  recorded with the limit explicitly unset, is No-Go, and each stays No-Go
  until a run on the candidate passes it.
- S08, S09, S16 and S17 results are never required. A `pass` or `not_run` is
  **NOT COUNTED**; a `fail`, `blocked` or failed cleanup is **REVIEW
  REQUIRED**, because the contract keeps S09's held-member safety behavior.
  A result the registry or the scope cannot map is **REVIEW REQUIRED**.

Every attempt on the candidate is indexed, including one refused before it
created anything; such a refusal makes its variant No-Go
([release evidence index](scenario-contract.md#release-evidence-index)).
The verifier refuses an indexed attempt that recorded no result, and a
bundle under `-runs` that the index does not name, so `-runs` holds this
candidate's attempts only. It cannot detect an attempt whose bundle it was
not given. Index completeness, with every attempt of the candidate linked
as #126 requires, therefore remains a manual review item, as do
Conditions/Events/metrics as separate requirements, repetitions (including
the S08 coverage), the
24-hour soak, the real-fault review of VM runs, independent reproduction
(#127) and release approval. The
[sample report](../../test/evidence/cmd/candidate-matrix/testdata/verify-sample.md)
comes from synthetic runs, records a synthetic S10 pass, and is Go for the
automated checks.

Review the original bundle and the scenario-specific
[oracle](scenario-contract.md#oracle-correctness), not the green status
of a wrapper workflow. A fault that did not occur, untrusted role evidence,
a connection failure in place of a server rejection, a missing acknowledged
write or an exceeded time limit must retain its contract-defined outcome.
A retry that later passes does not erase the original failing run.

Report actual recovery time and observed missing acknowledged operations
separately from any formally chosen **RTO/RPO targets**; do not infer zero
loss or invent a numeric objective. Unknown commit outcomes must not be
silently retried as successful writes.

## 4. Preserve the proof, not merely its name

For the [release evidence index](scenario-contract.md#release-evidence-index)
and #94's retention review, verify all of these before using an `archived`
claim:

1. The reviewed original bytes exist and can be read from the stated durable
   location **independently of expiring CI artifacts**.
2. Each retained file's SHA-256 matches the recorded digest after it is
   downloaded again; both failing and passing traces remain available.
3. The retained bundle is sanitized without deleting the critical fault,
   SQL, timeline or process-identity evidence needed for the oracle.
4. Storage custodian, permitted access, retention term, expiry-monitoring
   owner and retrieval procedure are recorded.
5. Missing or unreadable files remain `unavailable`; a digest computed
   before copying is only `listed`, not proof of archival.

Do not place Secrets, tokens, kubeconfigs or unredacted user data in the
review, issue, PR or public archive.

## 5. Reconcile a changed candidate and hand off

- If the candidate commit, CRDs, manifests, image digest or relevant
  configuration changes, identify which existing results no longer apply.
  Record a fresh candidate-specific index and rerun all affected required
  tests; do not overwrite the prior index or edit historical evidence.
- Preserve the complete failure, its owning issue and the verification
  after a fix. `blocked`, `not_run`, `not_applicable` and `fail` must
  retain their meanings. For a required scenario only a fully evidenced
  contractually valid result can support release acceptance.
- Check the #124 non-publishing release dry-run separately from the
  authorization to publish. Ordinary `main` commits must not publish a
  release, and a successful artifact build is not the scenario verdict.
- Hand the candidate identity and exact procedure/evidence URLs to the
  independent reviewer in
  [#127](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/127).
  They must reproduce using the documented procedures, not undocumented
  author knowledge. Shared VM campaigns must be serialized.
- Give the reviewed index, verified retention and all outstanding gaps to
  [#94](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/94)
  and [#95](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/95).
  Neither this worksheet nor a completed Kind run authorizes publication.

## Review disposition (fill only after observing the candidate)

| Decision field | Reviewer record |
|---|---|
| Candidate and evidence index URL | _Not assessed_ |
| Required lanes / variants independently judged | _Not assessed_ |
| Failed, blocked, missing or out-of-candidate evidence | _Not assessed_ |
| Repeat-fault and initial 24-hour workload results | _Not assessed_ |
| Independent installation and recovery reproduction | _Not assessed_ |
| Evidence retrieval and long-term retention check | _Not assessed_ |
| Maintainer's release decision, UTC timestamp and link | _Not assessed_ |

**No release decision has been made by this document.** Keep each actual
validation status in `ROADMAP.md`; this is only a handoff/review aid.
