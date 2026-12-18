# v0.1 candidate campaign table

This page fixes, before the run, which runs the v0.1 release candidate's
qualification campaign makes on the VM lab and on Kind, how many of each, and
in what order (#126). The maintainer approved the run counts on 2026-12-02 UTC
as items 4 and 6 of the
[decision record on #126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7332933723),
answering the
[approval request](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7315822811).

This page adds no scenario, limit or verdict rule. The
[scenario contract](scenario-contract.md) defines the results, oracles and
evidence files; the
[v0.1 candidate acceptance](scenario-contract.md#v01-candidate-acceptance--2026-11-21-decision)
and the [release-candidate review](release-candidate-review.md) say how the
indexed runs are judged; the [24-hour soak acceptance](soak-acceptance.md)
says how the soak is judged. If this table disagrees with any of them, the
table is corrected, never the source. Run results go on the owning scenario
issue and in the candidate's evidence index, not on this page.

## Rules that apply to every row

- **All 29 registered VM-lab results stay mandatory.** These are every
  VM-lab result of the power-off, Operator restart, network partition,
  rebuild, backup, restore and node drain scenarios (S04, S06, S07, S10, S11,
  S12 and S15) in the scenario registry (`test/evidence/registry.go`), one
  lane each. No variant is dropped, merged or replaced by another.
- **Every attempt on the candidate is indexed**, including one refused
  before it created anything, a run that failed or was blocked, and every
  run made for a count in this table
  ([release evidence index](scenario-contract.md#release-evidence-index)).
  A later run never replaces an earlier one.
- **Every indexed record must be Go.** A variant is Go only when it has at
  least one record and every record of it is Go. Each extra run in this
  table is more evidence, and is also one more way for the candidate to be
  No-Go.
- **A run counts toward a repetition only when its record is Go.** A failed,
  blocked or otherwise not-Go run stays in the index as a No-Go input; it is
  not a repetition and is not discounted.
- **Independent run** means a separate `make test-lab` invocation with its own
  campaign Lease, a new run namespace and cluster created by the harness, a
  new empty evidence directory and its own output of the off-lab plan check
  (`go run ./test/lab/cmd/prepare`). This is the definition of the
  [draft plan on #126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7314948267).
- **Every lane also runs the installed HA baseline** (LAB01) and its own
  records. Each backup lane also records a complete backup (S11 `complete`),
  and each restore lane records a complete backup and an exact restore (S11
  `complete` and S12 `exact`). Each of those extra records must be Go too.
- **The Operator's shipped keepalive settings are tested.** No partition
  row sets `-partition-keepalive`, which changes the members' TCP keepalive
  from the shipped values.

## Lab hours: what the estimates are

The lab-hour column comes from the
[draft plan on #126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7314948267),
section 2.3. Each figure is an **estimate, not a measurement** of the
candidate: it is the campaign Lease time of an earlier run on an older harness
and Operator build, or an announced or unmeasured figure where the draft says
so. It excludes the 5 to 15 minutes of handoff between runs, which is not
measured either. The draft totals the campaign at **37 to 48 hours of
exclusive lab time with the soak**; that total was not re-measured and does
not include the partition-repeat run. Item 6 adds about one lab hour.

## Kind runs

| Scenario and variant | Runs required | Time estimate | Prerequisite | Evidence expected |
|---|---|---|---|---|
| Full, unfiltered Kind suite on the candidate (`make test-e2e`, lane `kind`) | 3 full runs, each a separate workflow run | About 64 minutes of GitHub runner time each, from an earlier run; no lab time | Candidate frozen; the run pulls the candidate's manager and Instance Manager images by digest ([Running the Kind suite on the candidate's images](release-candidate-review.md#running-the-kind-suite-on-the-candidates-images)); the candidate commit checked out | Each run's Actions artifact: `summary.json` with the Pods' observed image digests, `junit.xml` and every file the [minimum evidence table](scenario-contract.md#minimum-evidence-of-each-required-result) names. A locally built run is not candidate evidence |

## VM-lab runs

The order column follows the draft plan: faults confined to the run's
namespace first, so environment problems show before shared faults; then the
shared manager restarts; then node drain, network and VM power faults, which
also affect resident clusters; the soak last, after every fault's cleanup is
checked.

### Install, upgrade check and baseline

| Order | Scenario and variant | Runs required | Lab-hour estimate (not measured) | Prerequisite | Evidence expected |
|---|---|---|---|---|---|
| 1 | Install the candidate on the lab and check the upgrade from the lab's current build (#982) | 1 | At least 0.25 h; never run as a whole | Both lab owners agree; the lab repository change is merged by explicit decision; candidate identity frozen | Record on #982: members replaced slaves first, the master last, and how resident clusters reported the pending master update; the observed manager and Instance Manager digests |
| 2 | Installed standalone smoke (LAB00) and installed HA baseline (LAB01) | 1 each | About 0.2 h | Order 1 done; members' keepalive values read back as shipped | Indexed bundles of `lab-installed-smoke` and `lab-installed-ha` |

### Fault runs with three independent runs each

| Order | Scenario and variant (registered result) | Runs required | Lab-hour estimate (not measured) | Prerequisite | Evidence expected |
|---|---|---|---|---|---|
| 4 | Rebuild of a slave after its claim and Pod are lost (S10, `installed-ha-pvc-loss-rebuild`) | 3 | 4.5 min each before the manual release became a step of every run, not measured since; 0.25 h in all | `privileged` run namespace; `-rebuild-limit 5m` | Each run: indexed bundle with the files the minimum evidence table names for S10, judged by the 5-minute rebuild limit, with the target's write quarantine released manually before the rebuild was requested (`writeQuarantineReleasedManually` `true`), whatever the target's rank |
| 5 | Restart of the installed Operator (S06 `restart`, `installed-operator-failure-recovery-restart`) | 3 | About 13 min each, unmeasured; 0.65 h in all | Authority to delete the shared manager Pod, announced on #122; resync limit 2 minutes | Each run: indexed bundle with the files the minimum evidence table names for S06 |
| 6 | Drain of a slave's node, no spare node (S15 `drain-slave-node`, `installed-node-drain-slave-node`) | 3 | 5.6 min each; 0.3 h in all | All workers schedulable; cordon and eviction authority | Each run: indexed bundle with the files the minimum evidence table names for S15 |
| 6 | Drain of the master's node, no spare node (S15 `drain-master-node`, `installed-node-drain-master-node`) | 3 | 5.8 min each; 0.3 h in all | As above | As above |
| 7 | Slave ranked below the master cut off, which must quarantine since the decision of 2026-12-08 UTC (S07 `slave-isolated`, `installed-ha-network-partition-slave-isolated`); also the run #982 lists as its control run | 3 | 12 min each when it was a control, not measured since; 0.6 h in all | `privileged` run namespace; no `-partition-keepalive` | Each run: indexed bundle with the S07 files the minimum evidence table names, a confirmed cut both ways (`partitionDirection` `both`) and every measurement its rule lists: a first quarantine `WriteQuarantinedMemberUnverified`, new-connection writes to the managed `-rw` path stopped within the quarantine limit (`quarantineWithin`), the path seen closed earlier than 60 s after the cut (`rwPathClosedWithin`), and no acknowledged write after it; an overrun of the quarantine limit is never disclosed as caused by time limits alone |
| 7 | Master cut off from the other members and the Operator (S07 `master-isolated`, `installed-ha-network-partition-master-isolated`) | 3 | 11.3 min each; 0.6 h in all | `privileged` run namespace; no `-partition-keepalive` | As above, with the managed `-rw` path's closure measured and no acknowledged write after it |
| 7 | Slave ranked above the master cut off, with manual release (S07 `higher-rank-isolated`, `installed-ha-network-partition-higher-rank-isolated`, `-partition-manual-release`) | At least 3 (item 6) | 13.3 min each with the earlier keepalive override; up to the run's 75-minute timeout without it; 0.7 to 3.75 h in all | `privileged` run namespace; **no `-partition-keepalive`**: shipped keepalive settings | As for the other S07 variants, and whether the release was accepted (see item 6 below) |
| 7 | Slave ranked above the master cut off, without manual release (same result, without `-partition-manual-release`) | At least 3 (item 6) | 11 to 13 min each with the earlier keepalive override; up to 36 min in earlier runs on default keepalive that never settled; 0.55 to 1.8 h in all | As above | As above |
| 7 | Second cut after a released quarantine (S07 `higher-rank-isolated` with `-partition-manual-release -partition-repeat`) | 1, in addition to the six runs above | Not estimated in the draft; bounded by the run's timeout | As above; refused with `slave-isolated` and with `-partition-operator-restart` | As for the other S07 variants, and the second cut's files under `repeat/`: a new quarantine generation closes the path within the quarantine limit, a token of the first quarantine does not release it, no write acknowledged after the second closure |
| 8 | Power-off of the primary's worker VM (S04 `power-off`, `installed-ha-primary-vm-failure-power-off`) | 3 | 12.5 min each; 0.6 h in all | VM power commands and their permission, each run announced on #122; worker VMs only; master not on the control-plane node; client off the faulted node; node clock offset at most 1 s | Each run: indexed bundle with the S04 files the minimum evidence table names, a confirmed fault and every measurement its rule lists |

The repeated power-off and partition runs are also how the replication-lag
scenario (S08) is covered (maintainer decision of 2026-11-23 on #126); S08 is
not a separate required result.

### Availability costs a release states

Since the maintainer's decision of 2026-12-08 UTC on ADR-0005 section 8, a
write quarantine starts for any unverified member beside the one active
master, whatever its rank. The decision lists what that costs: writes
refused through the managed `-rw` path in events where none were refused
before, most of them estimates. Its acceptance criteria require that **each
availability cost a release states is measured**, including a drain held
longer than 90 seconds and the first start of an HA cluster.

These measurements are missing from the lanes of this campaign; the work to
add them is tracked on
[#126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126):

- the drain lane has no option to hold a slave's node drained for longer
  than 90 seconds after the member's Pod ended, and does not record how long
  writes were refused through the `-rw` path;
- no row measures the refusal after a slave's container restart, after an
  unanswered probe of a healthy slave, on the first start of an HA cluster
  or of a cluster restored from a backup, during a backup from a slave, a
  rolling update or an Operator restart;
- the rebuild rows record the manual release, not how long writes were
  refused before it;
- the cut of a slave ranked below the master records when the path was
  seen closed and reopened (`rwPathClosedWithin`, `rwReopenedWithin`), the
  only one of these costs a run records.

Until a lane measures a cost, a release must not state it as measured; the
estimates stay estimates.

### Backup and restore variants, one run each

Each of these is one independent run. Each row is a registered result of
its own lane. The estimate is the draft's, per run.

| Order | Scenario and variant (registered result) | Runs required | Lab-hour estimate (not measured) | Prerequisite | Evidence expected |
|---|---|---|---|---|---|
| 3 | Complete backup (S11 `complete`, `installed-backup-complete`, lane `lab-installed-ha-s11`) | 1 | Up to 7 min | Object store and bucket | Indexed bundle with the files the minimum evidence table names for S11 `complete` |
| 3 | Backup to a missing destination (S11 `missing-destination`) | 1 | 5 min | A bucket name that does not exist | As above |
| 3 | Backup with denied credentials (S11 `denied-credentials`) | 1 | 8 min | — | As above |
| 3 | Backup with a signature mismatch (S11 `signature-mismatch`) | 1 | 8 min | — | As above |
| 3 | Exact restore into a new cluster (S12 `exact`, lane `lab-installed-ha-s12`) | 1 | 8 min | Free memory for six members | S11 `complete` and S12 `exact` records |
| 3 | Restore of a tampered artifact (S12 `tampered`) | 1 | About 15 min, announced only | — | As above, plus the variant's record |
| 3 | Restore into the wrong target (S12 `wrong-target`) | 1 | About 13 min | Memory for nine members | As above |
| 4 | Backup with an interrupted upload (S11 `interrupted-upload`) | 1 | 3 min | `privileged` run namespace | S11 `complete` and the variant's record |
| 4 | Backup through an Instance Manager restart (S11 `instance-manager-restart`) | 1 | 7 min | `privileged` | As above |
| 4 | Overlapping backups (S11 `overlapping`) | 1 | Up to 15 min | `privileged` | As above |
| 4 | Backup after the operation store is lost (S11 `operation-store-loss`) | 1 | 38 min | `privileged`; backup limit 40 minutes | As above |
| 4 | Backup through a graceful stop (S11 `graceful-stop`) | 1 | Up to 12 min | `privileged`; 2 GiB volume with 1 GiB filler | As above |
| 4 | Restore through an Instance Manager restart while restoring (S12 `instance-manager-restart`) | 1 | 12 min | — | S11 `complete`, S12 `exact` and the variant's record |
| 4 | Same, while preparing (S12 `instance-manager-restart-preparing`) | 1 | 12 min | — | As above |
| 4 | Same, while seeding (S12 `instance-manager-restart-seeding`) | 1 | 11 min | — | As above |
| 4 | Same, while starting (S12 `instance-manager-restart-starting`) | 1 | 11 min | — | As above |
| 4 | Same, during the seed backup (S12 `instance-manager-restart-seed-backup`) | 1 | 13 min | `privileged` | As above |
| 4 | Restore through a graceful stop (S12 `graceful-stop`) | 1 | 14 min | — | As above |
| 4 | Restore through a graceful stop while seeding (S12 `graceful-stop-seeding`) | 1 | 11 min | — | As above |
| 5 | Backup through an Operator restart (S11 `operator-restart`) | 1 | 7 min | Authority to delete the shared manager Pod | S11 `complete` and the variant's record |
| 5 | Restore through an Operator restart (S12 `operator-restart`) | 1 | 10 min | As above | S11 `complete`, S12 `exact` and the variant's record |

The backup rows add up to about 1.8 hours and the restore rows to about
2.2 hours, as estimated in the draft.

### Soak

| Order | Scenario | Runs required | Lab-hour estimate (not measured) | Prerequisite | Evidence expected |
|---|---|---|---|---|---|
| 9 | 24-hour soak, a manual gate outside the automated index ([24-hour soak acceptance](soak-acceptance.md)) | 1 accepted soak | 24.3 to 26 h, exclusive | Every fault's cleanup checked; no other campaign on the lab for the whole soak | The harness run and the read-only sampler's record, judged by the soak acceptance criteria |

## Item 6: the keepalive acceptance runs (#982)

The higher-rank partition rows above carry item 6:

- at least three runs with `-partition-manual-release` and three without,
  all on the shipped keepalive settings, with no harness override;
- the run of the slave ranked below the master (`slave-isolated`), which
  #982 lists as its control run; since the decision of 2026-12-08 UTC it
  must quarantine like the other cuts; and the upgrade check of order 1.

**An accepted release must be shown on the shipped settings.** If no run
with `-partition-manual-release` shows the release accepted on the shipped
settings, that is recorded as a No-Go input for the candidate. It is not
satisfied by a run with a keepalive override, by a development build or by a
run before the freeze.

### Do these runs also count as candidate repetitions?

Item 6 leaves this to item 4. This table reads the two together as
follows:

- The six runs are attempts on the candidate, so they are indexed like every
  other attempt. They are the higher-rank partition repetitions of this
  table; no other runs of that variant are planned.
- A run counts as a repetition **only if its record is Go when indexed.**
- #982 expects these runs still to report missing acknowledged writes when
  they occur. A run that reports a missing acknowledged write cannot be Go if
  indexed. Such a run is not a repetition, stays in the index and makes the
  higher-rank partition variant No-Go. It is not left out of the index to keep
  the candidate Go.

The maintainer confirmed this reading on 2026-12-04 UTC
([#126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7396713855),
item 3); the verifier refuses such a run of every S07 variant, also when
its raw verdict is `pass`. Running the item 6
runs outside the candidate index, for example on a build that is not the
candidate, is not decided here and is not part of this table.

## Schedule

All dates are UTC, from [ROADMAP.md](../../ROADMAP.md).

| Dates | Step |
|---|---|
| 2026-12-07 | Candidate freeze: one exact source commit, images, engine and lab |
| 2026-12-08 to 2026-12-16 | Qualification: the runs in this table and the 24-hour soak (extended by #126 on Dec 15) |
| 2026-12-17 to 2026-12-20 | Independent reproduction by a maintainer who did not write the procedures (#127) |
| 2026-12-21 to 2026-12-27 | Conditional release review: evidence-based Go or No-Go, no forced publication |

The times above describe the original frozen candidate. The [minimum-scope delivery reset](../../ROADMAP.md#minimum-scope-delivery-reset--2026-12-16-utc) is a prospective planning direction; it does not modify this campaign's counts, original verdicts or acceptance rules. A replacement profile requires a reviewed contract and verifier change.

The original draft plan expects one clean pass of this table to finish by about
2026-12-10 or 2026-12-11 if the lab is operated two long days. One re-soak
fits only if the first soak starts by about 2026-12-12 (item 5). If the qualification window closes without every record
Go, the candidate is No-Go; moving the dates is a maintainer decision.

## One run at a time on the lab

- Only one campaign run holds the lab at a time, under the campaign Lease
  that `make test-lab` takes ([lab handoff](lab-handoff.md)). Two fault runs
  never run at once, and nothing else runs during the soak.
- Off-lab work, such as the plan check, evidence review and index
  preparation, may go on while a run holds the lab.
- Each run is announced on #122 before it starts, and a run that touches the
  shared manager, a node or a worker VM names that in its announcement. VM
  power faults are made on worker VMs only.
- Fault authority for the candidate week is a separate maintainer decision;
  this table grants none.
