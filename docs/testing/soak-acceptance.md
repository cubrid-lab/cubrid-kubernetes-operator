# 24-hour soak acceptance

This page says how the release candidate's 24-hour soak (#126) is accepted.
The maintainer approved these criteria on 2026-12-02 UTC (item 5 of the
[decision record on #126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7332933723)).

The soak is a **manual gate**, outside the automated evidence index. The
scenario registry does not hold the soak lane, so the release-candidate
verifier does not judge it ([Soak](installed-ha.md#soak)). A maintainer judges
it by hand, with the criteria below. This procedure is not a scenario of
[the scenario contract](scenario-contract.md) and sets no limit there.

Two records make up the soak:
- the installed harness's soak run, `bin/installed-ha` with
  `-soak-duration` ([Soak](installed-ha.md#soak));
- the read-only sampler `bin/soak-sampler`, described [below](#the-sampler),
  which records what the harness does not read.

## Acceptance criteria

The soak is accepted only when every one of these holds. Each is read from
the evidence named beside it.

| # | Criterion | Where it is read |
|---|---|---|
| 1 | **One uninterrupted 24-hour run.** One harness run made the whole soak. It was not restarted, resumed or put together from several runs. | `SOAK/record.json`: one `startedAt` and one `endedAt`; `summary.json` of that run |
| 2 | **A check every 30 minutes.** The run was given `-soak-check-every 30m`. | `SOAK/record.json`: `checkEvery` is `30m0s`; the checks' `scheduledAt` |
| 3 | **Raw pass.** The harness's own result for `SOAK` is a pass, as recorded. Nothing is re-judged or rounded up. | `summary.json`: the `SOAK` result |
| 4 | **At least 86400 s.** The soak lasted at least 86400 seconds. | `summary.json`: `soakSeconds` |
| 5 | **No unread check.** Every check read its rows. | `summary.json`: `checksUnread` is 0; no check with the verdict `unread` in `SOAK/record.json` |
| 6 | **No missing acknowledged write.** No check found an acknowledged write missing from a member or a Service. | `SOAK/record.json`: every check's `acknowledgedMissing` is 0; `SOAK/check-<n>.json` |
| 7 | **Identities equal to the candidate.** The identities the run recorded before and after are the candidate's: the source commit, and the manager and Instance Manager images by their observed digests. | `LAB01/record.json`: the identities before and after, and `harnessBuild`; the candidate identity of [section 1 of the release-candidate review](release-candidate-review.md#1-freeze-the-identity-being-judged) |
| 8 | **Every master change, restart and failed or unknown operation is listed, each with a written review.** | the roles of each check in `SOAK/record.json`; the sampler's `restarts`; the clients' operations by outcome in `LAB01/history.jsonl` and `summary.json` |
| 9 | **No sampler gap over 5 minutes.** The sampler has a complete sample at least every 5 minutes across the soak's window. | `bin/soak-sampler -evaluate` against `SOAK/record.json` |
| 10 | **Each member's own data size recorded at both ends.** For every member the review records the size of its own database directory, read with `du` inside the member's Pod at the soak's start and again at its end. | the review's table of sizes, next to the sampler's `storage` figures ([Volume use on `local-path`](#the-sampler)) |

### How the outcome reads

- **Accepted:** all ten criteria hold, and the written review of criterion 8
  is posted.
- **Failed:** the harness's `SOAK` result is a failure, or a check found an
  acknowledged write missing (criteria 3 and 6). A failure is never turned
  into a pass by a review.
- **Blocked:** any other criterion is not met. Examples:
  - an unread check;
  - a soak shorter than 86400 s, or one that stopped before its final check;
  - a sampler gap over 5 minutes, or no sampler record;
  - a member's data size missing at the start or at the end (criterion 10);
  - a criterion that cannot be read from the evidence;
  - a missing review.

  A blocked soak is not accepted. A new soak is needed.
- **Not candidate evidence:** the identities differ from the candidate
  (criterion 7). The run may still be a rehearsal. It is not the candidate's
  soak.

A master change, a restart, a failed operation or an operation with an
unknown outcome does not fail the soak by itself. The harness does not judge
the roles, and it counts operations without judging them
([Soak](installed-ha.md#soak)). Each one must still be listed and reviewed
under criterion 8.

### The written review (criterion 8)

The review is posted on #126 with links to the raw evidence. It lists each of
these, with its UTC time, and gives for each what was observed and what is
known about its cause. A cause that is not known is written as not known.

- **Master changes:** each check whose roles name another master than the
  check before it.
- **Restarts:** each entry of the sampler's `restarts`. That covers every
  container restart and every Pod replaced under the same name, in the soak
  cluster's namespace and in the Operator's.
- **Failed and unknown operations:** each client operation whose outcome is
  failed or unknown, from `LAB01/history.jsonl`.

The review also states:
- the storage the sampler recorded: each node's lowest available bytes and
  the highest use of each volume figure the kubelet reported. On the lab's
  `local-path` volumes that figure is the node file system's, not the member's
  own data (see Limits), so the review does not call it a member volume's use;
  a member's own data size, where the review needs one, comes from `du` inside
  the Pod as in #666;
- each interval of node pressure, and each interval in which a node was not
  `Ready` (the sampler's `pressure`);
- the keepalive sysctls of the member Pods.

## Running the soak

The lab rules apply: the campaign Lease and the announcement on #122
([lab runs](lab-runs.md)), and the lab owners' permission for the sampler's
reads ([lab handoff](lab-handoff.md)).

1. **Start the sampler first**, from a host outside the lab VMs. Give it a
   `-duration` longer than the soak and the harness's `-timeout`, for example
   `27h`:

   ```sh
   go build -o bin/soak-sampler ./test/soak/cmd/sampler
   bin/soak-sampler -kubeconfig "$KUBECONFIG" -context <context> \
     -cluster-uid <kube-system UID from the lab's private inventory> \
     -namespace <namespace of the soak cluster> \
     -operator-namespace <namespace of the installed Operator> \
     -duration 27h -evidence-dir <empty directory outside the lab>
   ```

   `-namespace` is the run namespace the harness is given with its own
   `-namespace` (`cubrid-lab-$RUN_ID`), so choose the run ID first. Until the
   harness creates that namespace, the sampler reads no Pod or claim in it.
   kubectl lists a namespace that does not exist yet as empty. Only the soak's
   window counts for the gap rule.
2. **Run the soak** with the candidate's images and at least these options:

   ```sh
   go build -o bin/installed-ha ./test/installed/cmd/ha
   make test-lab LAB_CONTEXT=<context> LAB_TARGET=<lab> LAB_COMMAND='bin/installed-ha \
     <the inputs of installed-ha.md> \
     -soak-duration 24h -soak-check-every 30m -timeout 26h \
     -level vm-lab -evidence-dir <empty directory outside the lab>'
   ```

   `-soak-duration 24h` gives 86400 s only if the run is not stopped. Do not
   stop the run to shorten it.
3. **Judge the sampler against the soak's window** once the harness has
   ended:

   ```sh
   bin/soak-sampler -evaluate <sampler evidence>/samples.jsonl \
     -soak-record <harness evidence>/SOAK/record.json
   ```

   It prints the evaluation as JSON. It exits 0 when the samples cover the
   window (`complete`). It exits 1 when they leave the soak `blocked`, and
   also when the record has no `startedAt` or `endedAt`.
4. **Write the review** of criterion 8, and post it with the outcome on #126.

## The sampler

`bin/soak-sampler` (`test/soak/cmd/sampler`, logic in `test/soak`) records,
once a minute, what the harness does not read during a soak.

**Read only.** Every call is `kubectl get`. The code refuses any other verb
before kubectl runs: no `exec`, `port-forward`, `describe`, `top`, `patch`,
`delete` or `apply`. It also refuses a watch, a file input, and a `--raw`
path outside `/api/v1/nodes/`. `TestCheckReadOnlyRefusesEverythingButGet`
and `TestReadOnlyDoesNotRunARefusedCommand` pin this. Like the
[observer](lab-observer.md), the sampler refuses a context whose
`kube-system` namespace UID differs from `-cluster-uid`. It reads nothing
else before that check.

The account needs `get` and `list` on nodes, and on Pods and
PersistentVolumeClaims in both namespaces. It also needs `get` on the
`nodes/proxy` subresource for the kubelet's summary.

**Each sample** is one JSON line in `samples.jsonl`, written as soon as it is
taken:

| Field | Content | Read with |
|---|---|---|
| `at`, `finishedAt` | When the sample began and ended, on this host's clock | |
| `nodes` | Each node's conditions, including `Ready`, `MemoryPressure`, `DiskPressure` and `PIDPressure`, whether it is cordoned, and its taints | `kubectl get nodes` |
| `pods` | Each Pod of the two namespaces: its UID, node, phase, whether it is being deleted, and for each container its readiness, restart count, start and last termination. Also its `spec.securityContext.sysctls`, which include the keepalive sysctls `net.ipv4.tcp_keepalive_time`, `tcp_keepalive_intvl` and `tcp_keepalive_probes` | `kubectl get pods` |
| `claims` | Each PersistentVolumeClaim of the two namespaces: its request, capacity, StorageClass, volume and phase | `kubectl get persistentvolumeclaims` |
| `storage` | Each node's file system (capacity, available, used) and each volume of the two namespaces' Pods as the kubelet reports them | `kubectl get --raw /api/v1/nodes/<node>/proxy/stats/summary` |
| `errors` | Each read that failed | |

A figure the kubelet did not report is left out, never written as 0. A
sample is **complete** when none of its reads failed, its `finishedAt`
is present and not before its `at`, and it holds what was read: at least one
named node, a `storage` entry for each of those nodes (the kubelet's summary
was read; its per-volume and file system figures may be absent) and at least
one Pod of the two namespaces. A record with only timestamps never counts. kubectl's error output
goes to the sampler's terminal only, because it can name the API server.
The evidence names only the command that failed.

**The gap rule.** The soak is blocked when its window goes more than
5 minutes without a complete sample. The window runs from the soak record's
`startedAt` to its `endedAt`. The rule counts the stretch from the start to
the first complete sample, the stretches between complete samples, and the
stretch from the last complete sample to the end. A stretch of exactly
5 minutes is not over the limit. Samples outside the window do not count.
`TestEvaluateBlocksTheSoakOnAGapOverFiveMinutes` and the other tests in
`test/soak/evaluate_test.go` pin the rule.

**`sampler.json`**, written when the sampler ends, holds:
- the run: start and end, namespaces, interval, read timeout and the
  expected cluster UID;
- the same evaluation over the sampler's own run, not over the soak's
  window.

A sampler stopped before its `-duration` is blocked there. Only
`-evaluate` against `SOAK/record.json` decides criterion 9.

The evaluation reports `maxGapSeconds`, the allowed limit (300), and
`longestGapSeconds`, the longest stretch without a complete sample that it
observed. It also lists, and always prints, empty when there is none:
- `restarts`: each rise of a container's restart count, and each Pod
  replaced under the same name, between two samples that read it;
- `pressure`: each interval in which a node reported a pressure condition
  `True`, or `Ready` not `True` or absent.

**Limits.**
- **Volume use on `local-path`.** The lab's kubelet reports a figure for
  these volumes (checked in the 5-hour development rehearsal on #126), but it
  is not a per-member reading. The member volumes are directories on the
  node's file system, and the kubelet reports that file system for each of
  them: members on one node show the same used and capacity figures, and the
  capacity differs from the node file system's own. The sampler's `storage`
  volume entries are therefore recorded as the kubelet's figures for the
  volume's file system, not as the member's data size. A member volume's own
  size, as `du` measures it in #666, needs a command inside the Pod, which
  this sampler does not run. The soak review therefore records that size
  itself (criterion 10):
  - For each member, read `du -sk /var/lib/cubrid/databases` inside the
    member's `cubrid` container, once at the soak's start and once at its
    end. The harness reads the same directory the same way in the
    [graceful-stop variant](installed-ha.md). Use `kubectl exec`, a
    read-only command, run by the person who reviews the soak. The sampler
    still never runs it.
  - Write the sizes in the review as a table of member, start size, end
    size and the time of each reading, beside the sampler's node figures.
    Do not use the node figures in place of them.
  - A member with either reading missing, or a reading that failed, leaves
    the soak **blocked**, not accepted. Do not estimate a size from the node
    figures.
  - This criterion only requires the record. It sets no limit on growth: a
    bound on member data growth is still judged by the maintainer from these
    sizes.
- **Operation counts in the checks.** Each check's `operations` counts include
  the clients of the cluster setup, so they include the deliberate write
  through the read-only Service that is refused with code -581, and `failed`
  reads 1 from the first check on. `summary.json` counts the soak's clients
  alone. The written review of failed operations uses `summary.json` and
  `LAB01/history.jsonl` and explains the difference.
- **Sysctls as declared.** The sysctls are what each Pod's specification
  asks the kubelet to set. They are not read from inside the Pod's network
  namespace.
- **Not checked on the lab.** The sampler was not run against the lab
  before this page was written. Its unit tests use recorded answers only.
  The first lab run with the sampler is its rehearsal. Check there that every
  read is permitted and that the node summary is reachable through the API
  server.
- **No database reading.** The sampler reads no role, row or Condition. The
  harness's checks and the [observer](lab-observer.md) do that.
