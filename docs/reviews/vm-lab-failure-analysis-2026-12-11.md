# Root-cause analysis: two VM-lab failures of candidate `ae43ed43`

Written 2026-12-11 UTC from the code at commit `ae43ed43`, the scenario contract, ADR-0005, PR #1220 and the run report in #126 (comment 7580506307, 2026-12-10 08:50 UTC). No raw run bundle was read. Nothing on GitHub or in the repository was changed.

**Summary**

1. **Slave drain with no spare node (3 of 3 fail):** the code behaves as ADR-0005 now says it must. Since PR #1220 (merged 2026-12-09 UTC) a lower-ranked slave whose replacement Pod stays Pending is named unverified, and its quarantine cannot be released automatically while the Pod stays Pending. The ADR's own cost table predicts this outcome and the maintainer accepted it. #1220 did not update the S15 expectation ("SQL continues"). This is a contract-versus-adopted-rule conflict, not a controller defect (high confidence).
2. **Lower-ranked slave cut off, run 1 (1 of 3 fail):** in the code, `-rw` cannot reopen before the release is decided and written, and the release needs the cut-off slave verified. The harness judges against the time it first saw the release, not the release time the Operator recorded. Its loop is slow enough to explain a few seconds of lag. A late observation is the likeliest explanation, but it is not proven from this record (medium confidence).
3. Neither finding is a reason to change the oracle silently. Each needs a maintainer decision, and the options are listed below.

---

## Failure 1: slave node drain with no spare node

### Confirmed from the code

**(a) The code path that names a Pending replacement Pod's member and closes `-rw`**

1. **What the Operator reads.** Each pass reads every member's Pod past the cache. A Pod with no IP gets `NoPodIP` (`internal/controller/quarantine.go:1788`), and an unscheduled one has an empty `NodeName`.
2. **No probe for a Pod with no IP.** Such a member is not asked its role. It is recorded at once as "did not answer" (`internal/controller/haresolve.go:102-104`, reason `reasonPodHasNoIP`).
3. **No usable answer.** That observation is not a non-master answer (`nonMasterAnswer`, `quarantine.go:564-567`), so `answered` is false (`quarantine.go:728`).
4. **The 90-second cover.** The only thing that keeps such a member from counting as unverified is a kubelet-confirmed termination of its old Pod, recorded in `status.memberTerminations` (`quarantine.go:730-736`, `confirmedDown` at `812-841`).
   - `confirmedDown` returns false once more than `quarantineStartBound` (90 s, `quarantine.go:86`) has passed since the confirmed end (`quarantine.go:815`).
   - Before that, it returns true for the first next Pod while that Pod has not answered (`return !t.Answered`, `quarantine.go:840`).
5. **Named unverified.** Once the cover ends, the member falls through to `d.Unverified` (`quarantine.go:745-746`). It is not "pending", because it never answered (`pendingMember`, `quarantine.go:770-781`).
6. **Quarantine starts.** With one active master, `namedMembers` names every unverified member that a manual release does not exempt, whatever its rank (`quarantine.go:1001`). `startQuarantine` then starts a `WriteQuarantinedMemberUnverified` quarantine (`quarantine.go:1027`).
7. **`-rw` closes.** The quarantine goes into the status (`quarantine.go:1898`). `enforceWriteQuarantine` scales the read-write Broker Deployment to 0 (`quarantine.go:1713`), and the Broker tier keeps it there (`broker.go:106-112`). Each pass enforces this first (`cubridcluster_controller.go:464-467`).
8. **No automatic release while the Pod stays Pending.**
   - `releaseCheck` lets a non-master member count only when it is verified, or when it is covered by a confirmed termination *and* its next Pod has answered (`answeredConfirmed`, `quarantine.go:1445-1449`).
   - A next Pod that never started never answers, so the check falls to `releasable = false` (`quarantine.go:1461-1462`).
   - Fencing by the out-of-service taint is the only other way the check can count such a member, and the taint asserts that the node is powered off.

**A second path to the same result.** A quarantine can also start *before* the kubelet confirms the old Pod's end:

- Eviction runs the preStop `instance-manager shutdown` (`cubridcluster_controller.go:1192-1200`), so the member can stop answering as a slave while its Pod is only `Deleting`.
- A `deletionTimestamp` alone gives no cover (`quarantine.go:51-54`).
- One unanswered probe in that window names the member at once.
- Once started, the same release rule keeps the quarantine in force while the replacement is Pending. Test `TestQuarantineReleasedOnAConfirmedTermination` (`internal/controller/quarantine_test.go`) pins this on purpose.

The ADR cost row "Slave node drained and back within 90 s … unless a role probe of the slave is missed before the Pod's end is confirmed" describes this path.

**Reproduced with a throwaway unit test** (not kept). The tests used `decideWriteQuarantine` with `qc-0` as master and the lower-ranked `qc-2` drained:

| Path | What the test did | Result at `ae43ed43` |
|---|---|---|
| Cover ends | Confirmed end, then a `NoPodIP` replacement that is never asked | Quarantine started 1 min 31 s after the confirmed end; no release in 5 minutes |
| Missed probe | One missed probe while the old Pod was `Deleting`, then a confirmed end and a Pending replacement | Quarantine started at once; no release in 5 minutes |
| Earlier rule | Both tests with `namedMembers` patched back to the pre-#1220 rule | **No quarantine at all** in either case |

The existing tests `TestQuarantineLowerRankedMemberAwaitingRebuild` and `TestQuarantineConfirmedTerminationTimeBound` already pin the cover-ends path.

**(b) Can the Operator tell that the member is not serving?**

What the code has:

- the kubelet-confirmed end of the old Pod (`terminatedAt`, `quarantine.go:117-136`; recorded by `recordTerminations`);
- the next Pod's UID and creation time, `NodeName` and `NoPodIP`.

What it does not have or use:

- whether the next Pod was ever scheduled (`PodScheduled`);
- whether any container of it ever started (container statuses empty or `Waiting`).

`NoPodIP` is used only to skip the probe. It is not treated as evidence that nothing serves. After 90 s, a never-started Pod is treated exactly like a running member that cannot be reached.

This is deliberate and documented. ADR-0005 section 8 (lines 530-547) says "a next Pod that stays Pending, crash-loops or cannot be reached is unverified as any member". The 90 s bound also limits the window in which a next Pod could have been created and force-deleted unseen while the Pod watch was disconnected or the Operator was restarting. The ADR also rejected excepting a rebuild target, "after a forced Pod deletion the old database process may still run elsewhere" (ADR line ~845).

So the code lacks the distinction "next Pod provably never ran", and the ADR chose not to have it.

**(c) Why the 2026-11-17 baseline kept writing**

PR #1220 (`579a80fa`, merged 2026-12-09 09:01 UTC) changed `namedMembers` from

`!exempt[u] && (ordinal[u] < ordinal[m] || u == in.LastResolvedPrimary)`

to `!exempt[u]`. Before it, a slave ranked below the master that was not the last resolved primary never started a quarantine, Pending or not. The 2026-11-17 drain runs (#936 lane, 8 runs) ran on that earlier rule.

#1220 also added two rows to the ADR cost table:

- "Slave node drained and back within 90 s of the Pod's end: none, unless a role probe … is missed";
- "Slave node in maintenance longer than that, with no node to move to: the maintenance, less 90 s, plus about 17 s".

#1220 did not touch the S15 sections of `docs/testing/scenario-contract.md` (lines 3966-4012) or `docs/testing/installed-ha.md` (lines 870-1010), checked against its diff. Both still expect "SQL continues on the remaining members" for the no-spare-node layout. The contract and the adopted rule have disagreed since #1220.

### Hypotheses (not established)

- **H1-a. Which path happened.** No write at all was acknowledged in the 5-minute window (`s15OutcomeBound`, `test/installed/s15.go:93`). If only the cover-ends path had applied, writes should have resumed for up to 90 s after the eviction, as they did on 2026-11-17 (7.7 s to 14.3 s). This fits a quarantine that started during the eviction, before or without a recorded confirmed end, better than one that started 90 s later. This is inference from one summary line.
- **H1-b. Rank of the drained slave.** The 2026-11-17 runs passing implies the drained slave ranked below the master. A higher-ranked one would have been named 90 s after its Pod's end even under the earlier rule. The lane picks "the first slave whose node does not run the workload client" (`installed-ha.md`, step 1), so the rank depends on the run.

### Evidence that would settle the hypotheses

- **`S15/<variant>/record.json`:**
  - `podDeletedAt` and `evictions[].` times;
  - `degradedAt` with `degradedConditions` (the first `Ready` reason seen: `WriteQuarantinedMemberUnverified` within seconds of the eviction points to the missed-probe path);
  - `endpoints[]` (when `-rw` went to 0);
  - `newConnectionProbes[]` (times and errors);
  - the target and the master before the drain (H1-b).
- **The CubridCluster status at any point during the drain**, if any snapshot was kept:
  - `status.writeQuarantine.startTime`, compared with the eviction time and with `status.memberTerminations[].confirmedAt`: a start within seconds of the eviction points to the missed-probe path, and a start about 90 s after the confirmed end points to the cover-ends path. `startTime` is set when the quarantine starts and kept when its members are revised (`newQuarantine`, `internal/controller/quarantine.go`);
  - `members[].podUID`, only together with the time the snapshot was taken. The controller rewrites a member's recorded Pod UID when that member's Pod changes (`reviseQuarantine`, `internal/controller/quarantine.go`), so a snapshot taken after the replacement Pod appeared shows the replacement's UID on either path and does not tell them apart. A snapshot that still records the evicted Pod's UID shows that the quarantine started before the replacement, which fits the missed-probe path. Without time-stamped observations like these, the path stays unresolved;
  - `status.memberTerminations[]` (`confirmedAt`, `nextPodUID`, `answered`).
- **Operator log lines**, if the lab kept them:
  - `Quarantined the read-write path` (`event=write_quarantine_started`, `members=…`);
  - `Recorded the confirmed termination of a member's Pod`.

  The contract says VM-lab runs keep `logs/` and `cluster/` only when LAB01 fails (contract `logs/` section, lines 2085-2092), so these may not exist.
- **Note:** the S15 record itself stores no quarantine field. `test/installed/s15.go` reads the cluster only for conditions.

### Options for the maintainer (no recommendation to change the safety contract)

1. **Amend S15's no-spare-node expectation to the adopted rule, as a disclosed limitation.**
   - Expected: the replacement stays Pending, the cluster is degraded, a second eviction is refused, no acknowledged row is missing, and writes through `-rw` are refused by `WriteQuarantinedMemberUnverified` while the member is missing, as the ADR cost row states. Also judge the release and the write-path return after the uncordon.
   - Safety: unchanged; ADR-0005 is not touched.
   - Cost: planned maintenance of a slave's node with no spare node stops writes through the managed path. This must appear in the release notes' known limitations.
   - It narrows a release acceptance condition, so it needs your explicit decision (AGENTS.md "Release scope").
2. **Keep the rule and document an operator procedure.** Two existing mechanisms apply:
   - **Manual release with the token annotation.** That the old Pod is gone is Kubernetes evidence, not a process fence (ADR-0005), so it is not enough on its own. ADR-0005's manual-release rule (section 8) first needs independent evidence that the member was actually fenced and a review of possible divergent data, and the person releasing accepts in writing that acknowledged writes may be lost; the checklist is in `docs/observability.md`. The release then exempts that member while the same Pod and container start persist and the release's master stays the only active master.
   - **The out-of-service taint**, only when the node really is powered off for the maintenance. It asserts a fence and needs the manual return-to-service procedure, so it must not be used for a node that stays up.

   S15 would then judge the procedure, not "SQL continues".
3. **Change the rule's effect for a never-started replacement.** This is an ADR-0005 amendment first, under AGENTS.md "Safety contract". One example: keep the cover beyond 90 s while the same recorded next Pod has no node, no IP and no started container. A matching change would be needed in `releaseCheck` for the missed-probe path.
   - **Safety implication:** the 90 s bound is what limits the risk of a Pod of the member that ran and was force-deleted unseen. A Pending Pod does not prove that no such Pod existed, and ADR-0005 states that Kubernetes evidence is not a process fence. This weakens the write-safety rule adopted with #1220 ("prefer write safety over availability").
   - It also needs new tests and VM-lab reruns, and it is new safety behaviour during the v0.1 intake freeze.
4. **Leave both as they are.** S15 `drain-slave-node` stays No-Go. ROADMAP says "S13–S15 must pass", so this blocks v0.1 unless you decide otherwise.

---

## Failure 2: lower-ranked slave cut off, run 1

### Confirmed from the code

**(a) What must be true before the release, and in what order things are written**

- **Conditions for a release.** An automatic release of `WriteQuarantinedMemberUnverified` needs:
  - two releasable passes at least `quarantineReleaseInterval` (10 s) apart (`quarantine.go:1484`);
  - in each, the recorded master in the same Pod is the only active master, and every other member is verified (two non-master answers from the same Pod and container start at least 2 s apart, `verifiedAnswer`, `quarantine.go:845-858`), confirmed-and-answered, or fenced (`quarantine.go:1440-1463`);
  - no member verified anew since the first of the two passes; such a verification resets the check (`quarantine.go:1471-1483`).

  So the cut-off slave's current verification is at least 10 s old when the release is decided.
- **What the release time means.** `ReleaseTime` is `in.Now` (`quarantine.go:1493`). That is the observation time taken right after the role probes returned (`haresolve.go:114`, passed through `cubridcluster_controller.go:1395-1398`).
  - It is the *decision* time. It comes before the status write and before any Broker exists.
  - It is stored at whole-second precision: `metav1.Time` serializes as RFC 3339 without fractions, so `06:26:53` means 06:26:53.000 to 06:26:53.999 on the Operator's clock.
- **Order within the releasing pass:**
  1. The decision is made and `status.writeQuarantine` becomes nil. `status.lastWriteQuarantineRelease` is set and `releasedQuarantine` is noted (`quarantine.go:1934-1941`).
  2. In this pass, `writesHeld` stays true until the release is written (`quarantine.go:1524-1530`), so the Broker tier keeps `-rw` at 0 (`broker.go:106-112`).
  3. The status is written. Only on success is `releaseWritten` set (`cubridcluster_controller.go:354-373`, line 372).
  4. Then the Broker tier scales `-rw` up in the same pass (`cubridcluster_controller.go:1449-1453`, PR #1011).
  5. Then the Pod is created, the container starts, readiness passes (no initial delay, 2 s period, PR #1007) and the endpoint is added.

  In a later pass, `storedQuarantine` reads past the cache, so a stored quarantine keeps the Brokers at zero (`quarantine.go:1666-1695`).
- **Conclusion for (a):** through the Operator, `-rw` cannot reopen before the release is decided with the member verified, and written. A write acknowledged at 06:26:58 needed a Ready Broker. By the code, that Broker can exist only after the release was written, unless something other than the Operator scaled the Deployment up during the quarantine.

**(b) How the harness observes the release**

- **The loop.** `settleS07` loops (`test/installed/s07.go:2120-2158`):
  - it stamps `now` at the start of each pass (line 2123);
  - it reads every member's heartbeat one after another through the kubelet (`sweepS07`, lines 1639-1660, three `kubectl exec` calls);
  - only then does it read the CubridCluster (`observeS07Path`, lines 1687-1697) and the `-rw` Deployment, Pods and EndpointSlices;
  - it sleeps `-poll` (default 3 s, `test/installed/cmd/ha/main.go:313`).
- **What gets recorded.** `releaseSeenAt` is set to the pass's starting `now` when `status.lastWriteQuarantineRelease` names a generation the run saw (`s07.go:1806-1810`). It is not set to the time of the read.
- **What the lag consists of.** The observed lag (`releaseSeenAt` − `releaseTime`) is (status write − decision) plus (next pass start − status write). The second part is less than one loop period, which is the sleep plus the path reads (with the release time cut to whole seconds, `06:26:59` minus `06:26:53` means 5 to 7 s).
- **Arithmetic, not a measurement.** If the loop period is about 4 to 7 s, the 6 s is explained by the loop period plus a status write that came 1 to 3 s after the decision. Other steps run in the Operator's pass between the probes and the status write. The lag could be longer still if the release came while the harness was in the fault flow's cleanup, before the first settle pass, when it observes nothing.

**(d) Is the judgment rule consistent with the recorded status time?**

- **What the harness does.** `judgeS07Probes` (`s07.go:2477-2495`) counts as a violation any new-connection write that took effect, started after the path was seen closed (plus 2 s for kube-proxy), and started *before `releaseSeenAt`* (line 2484). It does not use the Operator's `releaseTime`.
- **What the contract says.** It says "until an accepted release" (S07 "Expected, new connections"). `installed-ha.md` (lines 2377-2384) says "while the quarantine is still in force".
- **The gap.** A write started between the recorded release and the harness's next observation is counted as during the quarantine. That is a false positive by construction, of up to one loop period, **provided only the Operator scales the `-rw` Broker**. `releaseTime` is the decision, taken before the status write, and the Operator keeps `-rw` at zero until that write succeeds (steps 2 to 4 above). A write in that part of the interval therefore needs something other than the Operator to have scaled the Deployment, which is hypothesis H2-b below and stays open.
- **The harness is inconsistent with itself.** For the already-open session, it treats the same timing ambiguity as inconclusive rather than as a fail (`s07.go:349-354` and `906-919`, PR #1081). For new-connection writes, it does not.
- **Clocks.** `releaseTime` is on the Operator's clock and the probes are on the run's clock (`s07release.go:112`). A comparison needs the manager node's offset from `clockOffsetsSeconds`, and the second-truncated `releaseTime` rounded up.

### Hypotheses (not established)

- **H2-a. The harness observed late.** The 06:26:58 write came after a real release and Broker start. This fits the code order above and the 5 s from decision to acknowledged write (PR #1003 measured about 7 s before #1007 and #1011 shortened it). It is unconfirmed.
- **H2-b. Something reopened `-rw` during the quarantine.** No code path in the Operator does this. It would take a third party scaling the Deployment, or a defect not found in this reading.

### Evidence that would settle it (`S07/slave-isolated/` run 1)

- **`record.json`:**
  - `releaseTime`, `releaseSeenAt`, `releaseMethod`;
  - `readWritePath[]`: each entry's `t`, `desiredReplicas`, `pods`, `readyPods`, `endpoints` and `readyEndpoints`. An entry with desired replicas or Pods above 0 before `releaseSeenAt` would support H2-b. The first entry with replicas above 0 in the same pass as `releaseSeenAt` supports H2-a;
  - `rwReopenedAt` and `reopenedWhileQuarantined[]` (whether the "endpoints again while in force" never-event fired, or only the probe one);
  - `sweeps[].t` around 06:26:4x to 06:27:0x (the actual loop period);
  - `faultRemovedAt` and `settledAt`;
  - `newConnectionProbes[]` from 06:26:50 to 06:27:00 (the last refusal and its error);
  - `clockOffsetsSeconds` (the manager node and the client node).
- **`timeline.jsonl` and `history.jsonl`:** the probe that started at 06:26:58 and its acknowledgement time.
- **Kubernetes objects, if any were kept** (unlikely on the VM lab after LAB01 passed, per the contract):
  - the `-rw` Broker Pod's `creationTimestamp` and its `Ready` condition's `lastTransitionTime`;
  - the Deployment's `managedFields` time for `spec.replicas`;
  - the Event `WriteQuarantineReleased`, which is emitted only after the status write;
  - the Operator log line `Released the write quarantine` (`event=write_quarantine_released`).

  A Broker Pod created after `releaseTime` does not by itself confirm H2-a. `releaseTime` is the decision time, taken before the status write, on the Operator's clock and cut to whole seconds, so a third party scaling the Deployment between the decision and the write would look the same. H2-a needs evidence that the release was persisted before the serving Broker became available: for example a record of the release's status write, or the Operator's `spec.replicas` change on the `-rw` Deployment, earlier than the Broker Pod's creation and `Ready` times. Compare the times on one clock, or allow for the clock offsets and the whole-second rounding; a later write can replace a `managedFields` time, so check that the time belongs to the release. Without such evidence the boundary stays unresolved.
- **The member's verification:** `status.memberVerifications[]` for the cut-off slave (`nonMasterSince` at least 10 s before `releaseTime`), if a status snapshot exists. Otherwise the harness's own sweeps showing that slave as `slave` for at least 12 s before 06:26:53 are indirect support.

### Options for the maintainer

1. **Keep the record as failed and disclose it.** State that the boundary is unproven and that 0 acknowledged rows are missing and 0 diverged. Runs 2 and 3 do not cancel run 1. Re-running until a pass is against AGENTS.md.
2. **Settle it from the existing record.** Use `readWritePath`, the probes and the clock offsets listed above. If they show the Broker absent until after the release was persisted, as described in the evidence above and allowing for the clock uncertainty, record run 1 as a measurement-boundary false positive by your decision. The record and its raw evidence stay as they are.
3. **Change the harness judgment (test-only, needs your decision during the freeze).** Measure against the Operator's `releaseTime`, corrected by the manager's clock offset and rounded up. Classify writes between it and `releaseSeenAt` as inconclusive, as #1081 does for the open session, or require the Broker Pod's creation and Ready times. Optionally stamp the read time rather than the pass start, and read the cluster before the sweeps. Any such change must keep failing a write that is acknowledged before the recorded release.
4. **Change nothing in the Operator.** The code gives no sign of a pre-verification reopen, so a product change is not indicated by this evidence.

---

## Confidence

| Conclusion | Confidence |
|---|---|
| Failure 1 is the #1220 rule working as designed (code traced, behavior reproduced in a throwaway test, ADR cost row predicts it) | High |
| The S15 contract and installed-ha text were not updated by #1220 and now contradict ADR-0005 section 8 | High |
| Which of the two paths started the drain quarantine (missed probe during eviction more likely) | Low to medium; needs the bundle |
| The Operator cannot reopen `-rw` before a verified, written release | High (code reading; not run against a live cluster) |
| Failure 2 is a late observation by the harness | Medium; consistent with the loop structure, not proven |
