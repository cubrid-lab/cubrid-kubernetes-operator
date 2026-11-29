# ADR-0003: Instance Manager architecture

## Status

Accepted (POC-gated) — tracked in issue #10

The deployment model and API shape are accepted; the CUBRID command
mechanics (role parsing, shutdown ordering) are confirmed by the POC
checklist below.

## Context

The operator must perform database-local operations (role discovery, HA
status, safe shutdown, backup invocation, restore preparation, config
inspection) **without** relying on `pods/exec`, and recovery must not
depend on in-memory controller state. A per-instance manager provides
this interface.

## Constraints

- Local CUBRID operations are CLI-based against the local server:
  `cubrid heartbeat status`, `cubrid changemode`, `cubrid service`,
  `cubrid server`, `cubrid backupdb`, applylogdb/copylogdb, and reading
  `cubrid_ha.conf` / `databases.txt`. These need the same installation,
  environment (`$CUBRID`, `$CUBRID_DATABASES`), hostname, OS user, DB
  volumes, logs, and helper scripts as the server.
- Master is runtime-decided (ADR-0001); the operator must discover role
  per instance to build status and observe failover (ADR-0005).
- Design principles: minimize `pods/exec`; idempotent operations;
  reconstruct state from durable facts, not RAM.
- The official CUBRID image ships helper scripts (`operator_conf.sh`,
  `backupdb.sh`) intended for operator use.

## Options

- **A — Integrated process supervisor.** A small manager binary is PID 1
  (under `tini`) in a thin image built `FROM` the official CUBRID image;
  it starts/supervises CUBRID and serves the manager API. Full lifecycle
  control; requires a derivative image.
- **B — Sidecar.** Manager in a sidecar beside the official image.
  Reuses the image but the sidecar cannot cleanly run the local CUBRID
  CLIs: `shareProcessNamespace` only shares process visibility, not the
  filesystem/env/socket/helper-script contract; CS-mode over localhost
  covers SQL but not `heartbeat status`/`backupdb`/config/shutdown.

## Decision

```mermaid
sequenceDiagram
    participant C as Controller
    participant M as Instance Manager
    participant D as Local CUBRID
    C->>M: Request operation
    M->>D: Run local CUBRID command
    M-->>C: Return operation identity or outcome
```

Selected: **Option A — integrated process supervisor** in a thin
derivative CUBRID 11.4 image.

A single DB container runs an image built `FROM` the official
CUBRID/operator image (preserving `operator_conf.sh`, `backupdb.sh`), with
a small `cubrid-instance-manager` binary as the main process. **An init
process is PID 1 and forwards `SIGTERM` to the manager** (so zombie reaping
is handled by PID 1, not the manager). The image's entrypoint shell is that
init process; `tini` is not in the official image and is not added. See
"Pod runtime contract" for why reaping matters. The manager: starts CUBRID via the
official entrypoint/helpers; supervises the CUBRID server + HA processes;
serves a small HTTP/JSON API; runs all local CUBRID commands from
**inside the same container** (same user, hostname, env, volumes,
scripts); and handles `SIGTERM`/preStop shutdown ordering.

The DB-pod manager does **not** own broker health — brokers are a
separate tier (ADR-0002). This manager's `/readyz` reflects DB-instance
readiness only and must **not** gate ADR-0002 broker Endpoints.

Sidecar is rejected for v1alpha1 (a POC closes the decision: a sidecar
without a duplicated CUBRID install cannot run the required CLIs).

### API / transport / auth

**HTTP/JSON** (not gRPC in v1alpha1 — easier to probe/curl/version).
Container port **`instance-manager: 9090`**, pod/cluster-internal only,
never exposed outside the cluster.

The HTTP server allows 5 seconds for request headers, 10 seconds for the
complete request including its body, and 60 seconds between keep-alive
requests. A complete body does not shorten an operation's execution budget.
The write deadline covers the longest synchronous work: the greater of the
configured backup budget, shutdown budget and 10 seconds, plus 10 seconds
for body reading and 5 seconds for the response. With default operation
budgets it is 2 hours and 15 seconds, preserving the store-less synchronous
backup as well as shutdown responses. These are transport I/O deadlines;
they do not introduce a new cancellation rule for background operations.

Kubelet endpoints (unauthenticated — probes are awkward with strong auth):

- `GET /livez` — manager process alive.
- `GET /readyz` — instance safe to serve/participate; **not-ready** during
  startup, shutdown, restore prep, ambiguous HA state, or local CUBRID
  unavailability. As implemented it follows the engine only: a standalone
  member is ready while its server runs, an HA member while heartbeat
  reports it in a confirmed role (master, slave or replica). A requested
  stop or a running operation does not turn it false by itself. A member
  whose operation store keeps an operation's end that it could not write
  (#299) is not ready, with the logged reason `OperationStoreWriteFailed`,
  until a check writes that end (#473): its starts and lookups answer 500
  meanwhile, and the Pod shows it. Peers and the Broker still reach it (the
  member Services publish not-ready addresses), and `/v1/role` still
  answers its role. `/livez` does not restart it for that: the restarted
  manager would fail the operation whose end was kept (reconcileOnStart),
  and an unwritable store stays unwritable.

Only one local status command runs for `/readyz` at a time. A request that
arrives while a check runs waits for that check and gets its answer, so a
caller beside the kubelet never turns a healthy member's probe into a 503
(#494). A request that leaves does not cancel the check while another request
still waits for it; the check is cancelled once none does, and the next
request starts a new one after that command has ended. No result is kept past
its check: a request that arrives after a check ended reads the engine again.
`/livez` stays independent of the readiness check.

Because anyone who reaches the port can ask them, their bodies carry nothing
but the answer: `{"status":"ok"}` for `/livez`, `{"ready":true}` or
`{"ready":false}` for `/readyz`. The member's role, which `/v1/role` gives
only with the token, and the text of a failed command are not in them; why a
member is not ready is written to the manager's log (#333).

Operator endpoints (bearer-token authenticated, `/v1/`):

- `GET /v1/role`, `GET /v1/ha/status`, `GET /v1/ha/convergence` (the
  `GET /v1/config` of the first version of this ADR is not provided)
- `POST /v1/ha/bootstrap`, `POST /v1/shutdown`, `POST /v1/backup`,
  `POST /v1/restore/prepare`
- `POST /v1/rebuild/release`: releases a database held by a completed
  restore for a member rebuild (see "The restore for an accepted member
  rebuild" below)
- `GET /v1/operations/{operationID}`
- `GET /v1/dba-password`: whether the value of the DBA password file is the
  running standalone database's DBA password, as
  `{"state":"Matches"|"Differs"|"Unknown","reason":"..."}`. It logs in as
  `dba` in client mode on a pseudo-terminal and changes nothing; the answer
  never holds the value or what csql printed (#824)
- `GET /v1/operations?idempotencyKey=<key>`: the operations recorded under
  the key, as `{"operations": [...]}`; an empty list means none. It only
  reads the operation store and starts nothing. A manager without a store
  answers 503, and a store with a record it cannot read 500, not an empty
  list (#365). That includes a record of another operation kind or key:
  the operator then cannot say that none exists and ends the wait as
  `RecordedTargetUnverified`, the outcome that assumes a backup may run.

Auth for v1alpha1: bearer token on all `/v1/*`, mounted read-only from a
Secret into both operator and DB pods; NetworkPolicy restricts the
manager port to operator pods (and the CNI's probe path). **Not** mTLS in
v1alpha1 (future hardening). The auth boundary is the **pod network
endpoint** (not localhost-only — the operator must reach it without
`pods/exec`). The manager holds **no Kubernetes RBAC credentials**; it is
a local CUBRID control plane, not a second controller.

Error answers (#302): a refused `/v1` request answers with an HTTP status and
the JSON body `{"error": "<message>", "code": "<Code>"}`. `error` is the
message every manager version sends, and its text for a given refusal is not
changed. `code` is additive and optional: it names the cause where a caller
acts on it, and is left out where the status says all there is (for example
a malformed request, 400). The codes and the class a caller derives from
each:

| Status | `code` | Cause | Class |
|---|---|---|---|
| 401 | `Unauthorized` | the bearer token is missing or not the manager's | unauthorized: nothing was done; the operator reports `InstanceManagerTokenRefused` |
| 409 | `OperationInProgress` | another operation that has not ended holds the database | retryable: the same request is sent again later |
| 409 | `StagingDestinationInUse` | a running operation of another request owns the backup's staging destination (#275), or a process still holds a file that a failed backup left in it (#469) | retryable |
| 409 | `IdempotencyConflict` | the manager holds an operation of this kind under the `Idempotency-Key` for another request body | terminal for the key: the request is never sent in its place; the operation the key names is read with `GET /v1/operations?idempotencyKey=` and followed |
| 409 | `NotAnHAMember` | an HA request reached a standalone member | terminal for the member until its Pod runs as an HA member: the operator does not look the key up, reports `InstanceManagerNotAnHAMember` and asks again later without using up an attempt |
| 409 | `WrongMember` | a restore names a member (`expectedMember`) other than the one it reached, or the manager could not read its own member name, its host name (#117) | terminal for the member: nothing was recorded, staged or restored; the operator does not look the key up, reports `InstanceManagerWrongMember` and asks again later without using up an attempt |
| 412 | `ObjectStorageNotApplied` | the manager was started without object storage (#290) | terminal until the Pod is restarted with it; the operator waits, bounded (ADR-0007) |
| 500 | `OperationRecordUnreadable` | a start, and the manager's operation store holds a record it cannot read or decode, which may be the operation the key names (#427) | retryable once the record is readable or removed by hand; nothing was started. The operator reports `InstanceManagerOperationRecordUnreadable`, with a message that points at the runbook, waits and uses up no attempt (#481) |
| 400 | `UnknownRequestField` | the request body has a field the manager does not know, which it names; a check that field carries would otherwise not run (ADR-0013) | terminal for the request, as any 400 below; the Operator sends no field its own build's manager lacks, and holds a request that relies on a check the manager does not report before it is sent |
| 400, 413, 422 | none | the request is malformed or invalid (400), too large (413) or cannot be processed (422) | terminal for the request: the same request is refused again, so the operator counts a refused start as a failed attempt (`InstanceManagerRequestRefused` for a `CubridBackup`, which ends unless the target holds an operation of it) |
| 404, 405, 408, 429 and any other 4xx | none | the manager could not be asked: an earlier image without the route (404 or 405 from its mux), a timeout (408), load shedding (429) | retryable, like an unavailable manager: the operator waits and uses up no attempt (`InstanceManagerUnavailable`, `RestoreStartFailed` at a recovery start) |

An operation recorded under a key conflicts with every other request body
under that key, also once the operation has ended (`Completed` or `Failed`).

The operator keeps at most 4 KiB of an error body (it discards up to 64 KiB
more so the connection can be used again), takes `error` only as text (cut
to 256 characters, without control characters) and never as an
instruction, and acts on the status and `code` alone. A `code` it does not
know, or an answer without one, as an earlier manager sends it, is judged by
the status as before codes existed: 401 and 403 refuse the token, 412 means
no object storage, 400, 413 and 422 refuse the request, another 4xx is
waited on like an unavailable manager, and any other 409 is a
conflict of no named cause (`InstanceManagerConflict`) after which the key
is looked up. What the Operator does today when it and an Instance Manager
are of different versions is recorded in
[ADR-0013](./0013-operator-instance-manager-compatibility.md) (#322); this change only adds a
field and keeps every earlier answer readable.

### Role discovery

`GET /v1/role` returns:

```json
{ "role": "master|slave|replica|unknown",
  "source": "changemode|heartbeat|config|combined",
  "hostname": "<pod name>", "database": "<db>",
  "reason": "human-readable" }
```

As implemented, the answer is `{current, role, serverActive, nodes, source,
reason, engineVersion, replication, appliers, unfinished, capabilities}` (`internal/instancemanager/role.go`);
`capabilities` names the request checks the manager enforces, which the
Operator reads before it sends a request that relies on one (ADR-0013),
the role is derived from `cubrid heartbeat status` alone, and `source` is
always `heartbeat`. The manager does not run `changemode` and does not
cross-check the configuration.

As implemented, the manager watches the CUBRID processes the member needs
(`cub_master` and `cub_server`; `cub_server` alone for a standalone member).
Once it has seen them running, it ends itself with an error when one of them
has been missing for longer than a grace of 30 seconds (`IM_PROCESS_GRACE`),
unless a shutdown was requested through it or it is running an operation
that stops and starts CUBRID itself (a restore, an HA bootstrap). A backup
is not such an operation: a process that disappears while one runs ends the
manager like at any other time. The manager is a child of the container's entrypoint, which exits
with it, so Kubernetes restarts the container and the member starts in the
ordinary way. Nothing restarts a CUBRID process in place: a repeated
`cubrid heartbeat start` can leave a node unusable (POC-7), and a new
container starts without the applier's lock file, which lets a returning
slave catch up (POC-21). `/livez` stays a check of the manager alone.

As implemented, the manager writes a structured log to stdout: JSON lines
that each carry `component` (`instance-manager`), `member` and `database`
(docs/observability.md). It logs each request with a request ID, which is
the caller's `X-Request-ID` or one it makes and returns; each refused caller
with the reason; each CUBRID command with its exit code and duration, and
the end of its output when it failed; and each change of an operation's
state. What is asked at every probe is logged below info unless its answer
changes. The token and the object-storage keys are removed from everything
that is written.

As implemented, a slave's answer also carries `replication`: what its log
applier reports for the master's log (`cubrid applyinfo`), or the reason it
could not be read. ADR-0006 describes its use. The answer as a whole is
bounded at four seconds, below the operator's five-second probe timeout,
and `applyinfo` at two seconds within it: an applier that does not answer
in time leaves `replication` unavailable with that reason, and the role is
still returned.

Algorithm: run `cubrid heartbeat status` and `cubrid changemode <db>`
(exact form POC-validated) with bounded timeout; read `cubrid_ha.conf` /
`databases.txt` as supporting evidence; map local hostname to the HA
member. Return `master`/`slave`/`replica` only when unambiguous;
otherwise **`unknown`** (timeout, command failure, conflicting
heartbeat-vs-changemode, missing config, startup/shutdown transition).
The operator treats `unknown` as non-authoritative (never declares a new
primary from unknown data; never auto-failbacks; surfaces `reason` in
status). No transient pseudo-roles (`starting`/`stopping`) — those are
`unknown` + `reason`.

### Shutdown model

Both `preStop` (calls `POST http://127.0.0.1:9090/v1/shutdown`) and the
`SIGTERM` handler run the same path. `POST /v1/shutdown` is bearer-token
authenticated for every caller. A request from loopback (`127.0.0.1`) is not
an exception: the `instance-manager shutdown` command runs in the same
container as the manager, reads the same `IM_TOKEN` and sends it (#271). The
first version of this ADR let a loopback shutdown in without a token; the
manager cannot tell which process of the Pod's network namespace is calling,
so that exemption was removed. A manager without a token does not start, and
its handler refuses every `/v1` request, so an unset token never means "open":

```text
1. flip /readyz false
2. persist a shutdown marker/operation record
3. withdraw HA/heartbeat participation first
4. stop the DB server cleanly (cubrid server stop / validated helper)
5. verify processes exited via CUBRID status
6. if past deadline → fail; let terminationGracePeriodSeconds finalize
```

As implemented, the stop of a member exists in one place: the manager's stop
procedure (step 3, then step 4). Every trigger runs the same command,
`instance-manager shutdown`:

- the `preStop` hook;
- the container's entrypoint when it receives `SIGTERM` or `SIGINT`, before
  it ends the manager. The entrypoint stops nothing itself, and it installs
  its handler before it creates or starts anything, so a termination during
  `createdb` or a start is handled when that step returns.

The command asks the manager of the Pod over loopback, with the Pod's token,
so that the manager knows the stop is intended and its process watch does not
treat it as a failure. When no manager listens yet, the command runs the same
procedure itself. When the manager answers and refuses the request, the
command reports the refusal and stops nothing itself. A stop that succeeded is not run again, however often it is asked for,
so the hook followed by the signal stops CUBRID once. Steps 1, 2 and 5 are not
implemented.

Operations and the stop are serialized. Once a stop is asked for, the manager
admits no new backup, restore or HA bootstrap (`503`), cancels the commands
of the running ones, and refuses any `cubrid server start` or
`cubrid heartbeat start` they would issue next; such an operation ends
`Failed` with the reason that the member is stopping. A cancelled or
failed backup ends only once no process holds a file in its staging
directory, or 30 s have passed: `cub_server`, which writes the file of
`backupdb -C`, is outside the utility's process group and kept it open for
up to about 2 s after the group ended (POC-27). The stop's wait for the
operations covers that, before CUBRID is stopped; `cub_server` is never
signalled for it. A directory still held after 30 s is kept, unused, and
the failure reason says so (ADR-0007, #469). The start of a
completed restore's database when the manager starts (ADR-0008) is held to
the same rule: the manager listens before it starts that database, so a
stop asked for meanwhile reaches the manager and not the command's own
fallback, and until that start has ended the manager refuses every other
backup, restore or HA bootstrap (`503`, "the manager is starting").

A shutdown can also arrive after the entrypoint has launched the manager
but before the manager listens; the command then finds nobody and stops
CUBRID itself, in its own process, unordered with the manager (#323). So the
command first records the stop in a file on the container's own file system,
the fixed path `/tmp/instance-manager-stop-requested`, and only then asks the
manager. The path is not configurable and must stay off every volume: a
record that outlived its container would keep every later container of the
member from starting CUBRID. The command dials the manager at `127.0.0.1` on
the port of `IM_ADDR`, so `IM_ADDR` must include the loopback address (`:9090`
or `0.0.0.0:9090`, not a Pod IP alone). The manager looks for that record right after it
listens, and again before every `cubrid server start` and
`cubrid heartbeat start`. When it is there, the manager behaves as a member
that is stopping: it reclaims nothing, starts no completed restore's
database, admits no operation (`503`), and treats the absence of CUBRID as
intended; it does not run the shutdown itself, which the command ran.
A
record that cannot be examined counts as one, and is logged as
`stop_file_unreadable` rather than as a recorded stop (`stop_recorded`). The order closes both races: a
record written before the manager's look is found, and one written after it
was written after the listen, so the command's request reaches the manager,
which orders the stop after its start. A manager that died before it
listened starts nothing at all. Nothing removes the record: a stop is final
for the container, and a restarted container starts from the image's file
system without it. A command that cannot write the record still stops
CUBRID and logs the failure; the manager is then not kept from a start.
The entrypoint reads the same record before it starts CUBRID and before it
launches the manager. The preStop hook runs the command in a process of its
own, and the entrypoint gets no signal until the hook has returned, so a
recorded stop counts there as its own termination: nothing more is started,
and what it had already started is stopped. Unlike the manager, the script
takes a record it cannot examine (`[ -e ]` fails) as absent; the record is
written by the same user in `/tmp`. Its `IM_STOP_FILE` exists only for the
script's tests and defaults to the fixed path; the Operator sets nothing
there.
Alternatives not taken: a lock shared by the command and the manager still
needs a record for a command that takes the lock before the manager does;
and making only the entrypoint wait for the listener leaves the `preStop`
hook, which runs the command directly, open.

The stop waits for the
running operations to end before it withdraws HA and stops the server, so no
operation starts CUBRID after the final shutdown. The wait never takes the
last 30 seconds of the stop's budget (half of a budget shorter than 60
seconds), which stay for the ordered shutdown: when the operations have not
ended by then, the shutdown still runs, the stop reports the error, and the
next stop runs again. A cancelled operation never removes data it restored.

Time budget: the stop may take 100 seconds (`IM_SHUTDOWN_TIMEOUT`), and the
Pod's `terminationGracePeriodSeconds` is 120, which leaves 20 seconds for the
manager and the container to end. Both are fixed values today.

`terminationGracePeriodSeconds` is generous (≥120s). It is a fixed 120s;
no POC has measured a shutdown against it (Validation item 5). For
StatefulSet rolling updates the operator updates one DB pod at a time,
observes role via the manager, waits for `PrimaryResolved`, and does not
voluntarily terminate the current master unless failover is intended.
This requires an **operator-controlled update strategy** (StatefulSet
`OnDelete`, or a partitioned rolling update) so Kubernetes cannot race
ahead of database-aware sequencing — the exact strategy is decided in
ADR-0009.

### Idempotency / state

Mutating requests carry an `operationID` / `Idempotency-Key`. The manager
persists operation records on the DB PVC (e.g.
`$CUBRID_DATABASES/.instance-manager/operations/`). On startup it
reconstructs state from durable facts (CUBRID process state + command
output + config + backup manifests + operation/shutdown markers), never
RAM. Operation records, `databases.txt` and ownership markers are each
replaced whole: written to a temporary file beside them, synced, renamed over
the earlier file, and their directory synced, so that a crash leaves either
the earlier content or the new one, never a truncated file that drops another
database's registration or an unreadable marker (#298). The manager's own
writes of `databases.txt` run one at a time, and undoing a registration
removes only its own line. No durable shutdown marker is written (step 2 of
the shutdown model);
the stop record of the shutdown command is container-local and does not
outlive the container. Long operations return `202 Accepted` + operation ID; the operator
polls `GET /v1/operations/{id}` and never assumes completion from an HTTP
return/timeout — it reconciles from durable manager-reported state.

As implemented, an operation does nothing that is not on record (#299). When
the record of its next state cannot be written, the operation goes no further
and ends `Failed` with that reason: no upload after `backupdb`, no start of a
database or of heartbeat. A recorded backup staging claim does not authorize
`backupdb` before `RunningBackup` is persisted. Restore's `Downloading` state
precedes artifact reads and ownership adoption/reclaim, and its `Restoring`
state is persisted after the artifact is verified and staged and before the
target is registered and `restoredb` runs (#598); HA bootstrap persists
`Creating` before creating a database.
A restore records its restored artifact before `Starting`, and records
`Starting` before it starts the server or heartbeat. A takeover records the
previous artifact under the new operation before changing the ownership marker
or starting the database. A failed metadata write authorizes neither a later
state transition nor a change of ownership. When the record of how an operation
ended cannot be written, the manager keeps the end in memory, logs the failed write as an
error (`event` `operation_store_write_failed`; its retries at debug level) and
tries again at the next poll of the operation or the next request for an
operation. Until it is written, `GET /v1/operations/{id}`,
`GET /v1/operations?idempotencyKey=` and a repeat of the same request answer
`500` and not the stored record, which still says that the operation runs, and
no other operation is started on that database. A backup whose staging directory
cannot be claimed, and whose failure cannot be recorded either, is answered
`500`, not `202` with an operation that never runs. An end that was only in
memory does not count: a manager that restarts first finds the operation
unfinished and records it as `Failed`, and the same idempotency key still
names that operation.

Operation records are kept for an idempotency horizon of 30 days (#369),
counted from the latest of three times: when the operation ended, when a
caller last read the record (`GET /v1/operations/{id}`,
`GET /v1/operations?idempotencyKey=`, the role answer, or a repeat of the
request), and when the manager last started. Within it, a repeat of the same
idempotency key is answered with the recorded operation and never runs it
again, and a read by operation ID finds the record, also after a restart.
The Operator reads a finished record by its ID for as long as it waits for
the next step: the seed backup of an HA bootstrap and the backup of a member
rebuild are read on every pass while their restore may be held for any time.
Each such read starts the horizon again, so the record is kept for as long as
that wait lasts. Reads before a restart are not known, so a restart starts the
horizon again for every record. The Operator stops sending a key, or waiting
for an operation it cannot find, after 30 minutes. A record that nobody read
for the whole horizon is removed at the next start request, so a request
under its key would start a new operation. A record is never removed while its
operation has not ended, while its end is kept in memory only, while it cannot
be read, or while an ownership marker below the database root names it.
Nothing is removed while a marker cannot be read, or while the clock is
earlier than the last change of any record (the clock went back). A clock
that jumps forward is not detected; it shortens the horizon by the size of
the jump. Each record is removed with one unlink followed by a directory
sync, so a crash leaves every record whole or absent. Every start request
still reads every record, so that a record damaged on disk keeps blocking
admission (#427).

Counting a restart as a read of every record is a deliberate trade-off: reads
by the Operator before a restart are not recorded on disk, and assuming none
happened could remove a record the Operator still polls. Its cost is that the
store is bounded only while the manager stays up for at least one horizon. A
manager restarted at least every 30 days, by rolling upgrades, node
maintenance or a crash loop, never prunes, and its store grows as before. Keeping the
last-read times on disk, so that a restart does not reset them, would remove
that cost and is a possible later improvement.

A request is checked before anything is done for it (#301). A body larger
than 16 KiB is answered with 413 without being read to its end. `POST
/v1/backup` is answered with 400, and no directory, operation or command is
created for it, unless the database name is a plain identifier, the level is
0 (only full backups are supported, ADR-0007) and, with an upload, every
field of the upload is present, its prefix is a clean relative key prefix and
its source is a host name with a known role (`master`, `slave`, `replica`,
`unknown` or none; `unknown` is the only member of a single-instance cluster,
ADR-0007). `POST /v1/restore/prepare` is answered with 400, before it is
admitted and before an operation is recorded, unless the database name is a
plain identifier, every field is present, the staging and target directories
are clean absolute paths that do not contain each other and a master to seed
from is a host name. On a standalone member the requested database must also
match the database the manager is configured to start; a mismatch is answered
with 400 before admission, operation recording, artifact reads or filesystem
changes. The same check applies before starting restored data internally:
resuming a completed restore under a different standalone database
configuration returns an error and keeps the ownership marker and restored
data. `GET /v1/ha/convergence` runs
`applyinfo` only on `<databases directory>/<database>_<host>`, the place of
a copied log below the directory the manager was started with; any other
path is answered with 400.

As implemented, a record the store cannot read or decode (an I/O or
permission error, a truncated file) is never taken for an absent one where
that would start work (#427). A record's file is named by its random
operation ID; its idempotency key, kind and database are only inside it, so
the key of a record that cannot be read is never known, and it may be the
operation a request names or one that holds the database. While the store
holds such a record, a request that would create an operation (`POST
/v1/backup`, `POST /v1/restore/prepare`, `POST /v1/ha/bootstrap`), of any key,
kind or database, is answered `500` with the code `OperationRecordUnreadable`
and starts nothing. A repeat whose key names a record that can be read is
still answered with it, since that starts nothing. The rule trades
availability for safety: one unreadable record stops every new mutating
operation on that member until the record is readable again or removed by
hand, rather than risk a second `backupdb` or restore writer beside one that
may run. Reads by ID and the read-only key lookup already answer `500` for a
record they cannot read. A record that decodes but names another operation
ID, has no kind or idempotency key, or has no database or one that is not a
plain database name (the form a request's `database` must have), counts as
one that cannot be read: admission keeps one operation at a time per
database, so such a record may hold any database (#865). A
backup whose staging destination holds an entry of such a record gets the
same answer, not `StagingDestinationInUse`. At start the manager fails every
readable record that has not ended and leaves an unreadable one as it is: it
cannot fail it, and it admits nothing beside it. It remembers it, and the
first successful read of it after a repair fails it with the same reason
when it has not ended, since nothing in this process runs it. Each unreadable record is logged once, as an
error with `event` `operation_record_unreadable` and its `operationID`, and
again only after it was readable or gone in between. Making the condition
visible in `/readyz` is #473.

### Security

Run DB container + manager as the non-root CUBRID user:
`runAsNonRoot: true`, `allowPrivilegeEscalation: false`, drop
capabilities, no hostPID/hostNetwork/privileged; writable only where
CUBRID needs it. No `pods/exec` in normal operation; operator RBAC does
not need `pods/exec`. Token in a read-only Secret; NetworkPolicy limits
the manager API.

## Consequences

### Positive

- Local CLIs run in the correct CUBRID context; no `pods/exec`.
- Clean graceful-shutdown ordering; durable idempotent operations survive
  operator/manager restart.
- Feeds ADR-0001 role status and ADR-0005 failover observation directly.

### Negative

- Requires an operator-provided derivative image (users cannot run
  arbitrary upstream CUBRID images).
- A manager binary to build/maintain.

## Validation (POC checklist)

1. **Image** — derivative `FROM` official CUBRID 11.4; helper scripts
   present/executable; manager runs as the non-root CUBRID user.
2. **Local CLI** — from the manager, run `heartbeat status`, `changemode`,
   `service status`, `server status`, `backupdb` without `kubectl exec`.
3. **Role parsing** — record real outputs for master/slave/replica/
   startup/stopped/failover; finalize parser from observed output;
   ambiguous → `unknown`.
4. **Failover** — kill the master pod; confirm CUBRID auto-failover, the
   operator rebuilds `PrimaryResolved` by polling managers only, and no
   auto-failback.
5. **Shutdown** — preStop and SIGTERM paths; `/readyz` false before stop;
   HA stops before server exit; measure `terminationGracePeriodSeconds`.
6. **Backup idempotency** — `POST /v1/backup` with a key; force
   timeout/operator restart; retry returns the same operation; duplicates
   coalesced.
7. **Manager restart recovery** — restart manager/pod; role, HA, backup,
   operation state reconstructed from disk; `/readyz` conservative.
8. **Security** — restricted PSS as far as CUBRID permits; NetworkPolicy
   limits `/v1/*` to the operator; kubelet probes still work.
9. **Sidecar negative POC** — confirm a sidecar without duplicated CUBRID
   install cannot run required CLIs; document as the rejection reason.

### Backup artifact identity

An ordinary asynchronous backup uploads below a fresh `attempt-<upload-id>`
directory and reports the exact manifest URI in its operation's artifact.
The upload ID is generated independently of the durable operation ID, so an
empty/reset operation store cannot reuse a completed ordinary artifact's keys.
The internal HA bootstrap explicitly sends `upload.seed: true` for the stable
seed-location exception in ADR-0007. That purpose is refused before work unless
the master source metadata and `<clusterUID>/seed[-artifact]/<database>` suffix
match. Ordinary callers omit it. The new seed field can change a recorded
backup request's hash; the existing lookup by idempotency key follows the old
operation rather than starting a second one. Restore requests are unchanged.
See [ADR-0007](0007-backup-execution.md#artifact-and-upload-model) for retention,
compatibility and the distinction between requested prefix and returned URI.

### Restore for an accepted member rebuild

A seed backup and a restore can name the accepted member rebuild they run
for, as `rebuild: {"operationID": "...", "token": "..."}` (`upload.rebuild`
on the backup, `rebuild` on the restore): the rebuild's operation ID and the
one-time token its request consumed (`status.memberRebuild`). Both are plain
identifiers of at most 128 characters. Without the field a backup or restore
works as it does for the HA bootstrap seed and a recovery restore.

- `upload.rebuild` needs `upload.seed` and the location
  `<clusterUID>/rebuild-<operationID>/<database>` of that rebuild; the
  manifest records it as `rebuild`. The HA bootstrap's seed locations
  (`seed`, `seed-<artifact>`) and another rebuild's location are refused, at
  the request and again at the upload, so a rebuild's backup never replaces
  the bootstrap's seed.
- `rebuild` on a restore needs `seedFromMaster`, the rebuild's source, and
  `expectedMember`, the member being rebuilt, and the two must differ;
  otherwise the request is answered 400 before it is recorded.
- Before the restore touches the target or reads the artifact (before it
  takes over or removes what an earlier restore left), the manager asks the
  source's Instance Manager for `GET /v1/role`, at
  `http://<seedFromMaster>.<namespace>.svc:9090/v1/role`, the source's
  per-member Service (ADR-0004) in the namespace `POD_NAMESPACE` names. A
  name qualified this way is not completed by the DNS search list into
  another host. A manager without `POD_NAMESPACE` asks nobody and refuses
  the restore with `RebuildSourceUnconfirmed`. It asks with its own
  bearer token, the cluster's token, within 5 seconds and without following
  a redirect. It goes on only when the answer names that member as current,
  with role `master` and an active server. Any other answer ends the
  operation `Failed` with `failureCode: RebuildSourceNotMaster`; no answer,
  an error status, an unreadable answer or a timeout ends it with
  `RebuildSourceUnconfirmed`. Either leaves nothing staged, no ownership
  marker, no `databases.txt` entry, and what an earlier failed restore left
  in the target as it was. The question reaches the source
  only where the NetworkPolicy admits the cluster's member Pods to the
  manager port; where it does not, the restore is refused with
  `RebuildSourceUnconfirmed`.
- The artifact's manifest must then carry the same operation ID and token,
  or the restore fails before any object is staged, so a restore for one
  request cannot take the copy of another.
- The wrong-target guard (ADR-0008) runs after the source check, as for
  every restore: a target that holds the database, or files of it the
  Operator has no record of, is refused with `TargetHoldsDatabase` and left
  untouched.

The source is asked when the restore starts and again right before the
restored member is started (`cubrid heartbeat start`), also when a retry
of the same request takes over data an earlier attempt restored. A source
that no longer answers as the active master then ends the operation
`Failed` with the same codes, after restoredb: the restored data and the
ownership marker are kept, and nothing is started. A member that
restoreslave copied across a change of master can lack acknowledged writes
without showing it (docs/poc/RESULTS.md, POC-57). A change of master
between that second question and the start is not detected here, and
neither is a change from the source to another member and back during the
copy: both questions then find the source the active master. From
`heartbeat start` on, the member runs as a slave that CUBRID can promote,
until the Operator's verdict on the rebuild; the Operator detects such a
change from its own readings and stops the member, but a master failure
inside that window can promote a member that lacks acknowledged rows. The write
quarantine is not checked here either: re-checking it and the source
immediately before the restore is sent is the Operator's part (#117).

The operation record keeps the rebuild's operation ID and the SHA-256
digest of its token (`rebuild`), never the token. A completed restore for a
member rebuild keeps its ownership marker, so neither the entrypoint nor
`ResumeCompletedRestores` starts the member again after a restart, until
the Operator releases it with `POST /v1/rebuild/release`
(`{"database": ..., "rebuild": {"operationID": ..., "token": ...}}`). The
Operator asks for the release only once it judged the member caught up with
its source (ADR-0006). The release clears the marker only when it names a
completed restore of that rebuild under that token, and is answered 409
otherwise, 503 once the member is stopping, and 200 for a database without
the marker. The manager reports this behaviour as the `rebuild-restore`
capability (ADR-0013).

## Revisit When

- mTLS/cert rotation infrastructure exists → upgrade `/v1/*` auth.
- The manager needs Kubernetes API access for a new feature (reconsider
  the "no RBAC in pod" rule deliberately).

## Frozen contracts (compatibility-sensitive)

Image extension contract (env vars, helper paths, DB volume paths, manager
binary path); the `/v1/` API surface (endpoint names, role enum, operation
status enum, error schema); the named port `instance-manager: 9090`; the
durable state directory; strict `unknown` role semantics.

### Pod runtime contract (#97, #98)

What the operator puts in the DB Pod and the Instance Manager image's
entrypoint reads. Changing any of these needs both sides changed together.

| Item | Value |
|---|---|
| Image | `spec.image` if set, else the operator's `--instance-manager-image` (default `ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager:dev`). `spec.image` is `repository`, `repository` with `tag`, or a `repository` pinned by digest (`repository@sha256:...`); the API refuses a `tag` without a `repository` and a `tag` next to a digest (#305). On an existing cluster a change takes effect only after it is accepted with the `database.cubrid.io/accept-image` annotation (ADR-0009) |
| User | UID/GID 1000 (the official image's `cubrid` user), `fsGroup` 1000 so the data PVC is writable |
| Data volume | the `data` PVC at `/var/lib/cubrid` |
| `CUBRID_DATABASES` | `/var/lib/cubrid/databases`, on the PVC (the image's own default is an anonymous volume) |
| `CUBRID_DB` | the cluster's first database |
| `CUBRID_COMPONENTS` | `SERVER` for one member; `HA` otherwise, refined by the HA bootstrap (#106) |
| `CUBRID_HA_CONF` | `/etc/cubrid-ha/cubrid_ha.conf`, the read-only mount of the `<cluster>-ha-config` ConfigMap in an HA cluster. The entrypoint copies it into `$CUBRID/conf` and sets `ha_mode=on` at every start. An HA member starts heartbeat only when its database is on the volume; without one it runs only the manager and waits for the HA bootstrap. An HA member whose file is absent starts nothing either |
| `IM_BOOTSTRAP_TIMEOUT` | optional; the deadline of the HA bootstrap operation (`createdb` and the HA start), default 15m. The operator does not set it |
| `CUBRID_BOOTSTRAP` | `new`, or `recovery` when `spec.bootstrap.recovery` is set: the entrypoint must not create an empty database in recovery (ADR-0008) |
| `CUBRID_LOG_VOLUME_SIZE` | a 32nd of `spec.storage.data.size` in whole MiB, between `20M` and `512M`: the `--log-volume-size` of the database the entrypoint (one member) or the HA bootstrap (the first HA member) creates. Unset leaves the image's `log_volume_size` (512M). It counts only when a database is created (DESIGN.md, "Log Volume Size"; #666) |
| `IM_TOKEN` | from Secret `<cluster>-im-token`, key `token` |
| `POD_NAMESPACE` | the namespace of the member's Pod, set by the Operator through the downward API (`metadata.namespace`); it qualifies the address of the source's Instance Manager that a restore for a member rebuild asks. Without it such a restore is refused |
| `IM_OPERATIONS_DIR` | `/var/lib/cubrid/operations`, on the PVC: the durable operation records. Without it the manager serves no asynchronous backup or restore |
| `IM_LOG_LEVEL` | optional: `debug`, `info`, `warn` or `error`; `info` when unset |
| `IM_PROCESS_GRACE` | optional: how long a CUBRID process may be missing before the manager ends itself; `30s` when unset |
| `IM_BACKUP_STAGING_ROOT`, `IM_RESTORE_STAGING_ROOT` | `/var/lib/cubrid/backup-staging` and `/var/lib/cubrid/restore-staging`: the roots the operator builds its requests with |
| `IM_S3_ENDPOINT`, `IM_S3_REGION`, `IM_S3_INSECURE`, `IM_S3_ACCESS_KEY`, `IM_S3_SECRET_KEY` | from `spec.objectStorage` when set; the two keys are references to the Secret it names (`accessKey`, `secretKey`) |
| `IM_BACKUP_TIMEOUT`, `IM_RESTORE_TIMEOUT`, `IM_SHUTDOWN_TIMEOUT` | optional Go durations read by the manager; defaults 2h, 2h and 100s. The shutdown deadline stays below the Pod's `terminationGracePeriodSeconds` (120s), which also bounds the preStop hook. The operator sets the first two on the DB Pods when it is started with `--instance-manager-backup-timeout` or `--instance-manager-restore-timeout` (#341); otherwise it sets none of them. |
| PID 1 | the entrypoint shell, running as UID 1000 with no capabilities; the Instance Manager is its child. It keeps the descriptor of `<CUBRID_DATABASES>/.member-lock` that holds the member lock for the container's whole life (#475) |
| Termination | on `SIGTERM` or `SIGINT` the shell runs `instance-manager shutdown` (the manager's stop procedure, see "Shutdown model"), then sends `SIGTERM` to the manager, and exits with the manager's status. During the wait for the member lock and the data volume (`instance-manager wait-volume-free`, #472, #475) it ends the wait and exits 0 without starting anything |

Observed with the real 11.4 image (#97): the CUBRID daemons are orphans
adopted by PID 1, and `cubrid server stop` waits for the server process to
disappear. With the manager as PID 1 the stopped `cub_server` stayed a zombie
and the stop command never returned; with the shell as PID 1 it returns in
about a second. The entrypoint needs no root: it does not call `gosu` or
`chown`, and the image sets `hosts: files dns` in `/etc/nsswitch.conf` at build
time because a non-root process cannot edit that file. In a recovery bootstrap
the entrypoint creates no database and starts no server until a restore has
registered one; it installs an HA member's mounted configuration, because the
restore starts heartbeat (#350). A database whose directory carries the manager's ownership
marker (`<db>/.im-operation`, an interrupted `createdb` or `restoredb`) is
neither created over nor started: the entrypoint runs only the manager, after
installing an HA member's configuration, and leaves the marker in place.
The manager reports that database in its role answer (`unfinished`), with
whether its next operation takes it up (`WaitingForOperation`) or no
operation of it does now (`Refused`). Reporting it changes nothing on disk:
the operation record is read without being written (`OperationStore.Peek`),
and the marker of an operation that runs now is not reported. The
Operator shows it in `status.instances[].unfinishedDatabase` and an Event
(docs/observability.md, "Unfinished databases").

A standalone member (`SERVER`, bootstrap `new`) creates its database in the
entrypoint, and the entrypoint writes the same file around that `createdb`,
with the value `entrypoint-createdb` instead of an operation ID. The file is
synced to the volume before `createdb` starts and removed only when
`createdb` exited 0 (#312). On the pinned image an interrupted `createdb`
leaves volumes behind. Before it registered the database in
`databases.txt`, a second `createdb` refuses them with exit 1; shortly after
the registration, `cubrid server start` fails with a fatal log recovery
error (docs/poc/RESULTS.md, POC-25). Either ended the entrypoint and
crash-looped the container. The entrypoint now refuses two states, in both
cases creating and starting nothing and running only the manager:

- **Unfinished `createdb`.** The marker is there with the entrypoint's value,
  because `createdb` was interrupted or failed. On a standalone member the
  same applies to a marker that names no operation of the manager (empty,
  unreadable, a dangling link): the manager resolves only its own. The log
  says the database is unfinished and how to create it again: remove `<db>`
  and its `databases.txt` line (no CUBRID process uses them), then restart
  the member, or, in a recovery bootstrap, run the restore again.
  With the entrypoint's value the server was never started on that data, so
  no client wrote to it; a marker of unknown origin is worth a look before
  anything is removed. The manager never removes such a directory: the value
  is not an operation ID, so it is never its own unfinished work.
- **Files without a registration and without a marker.** This may be an
  interrupted `createdb` of an earlier build, or someone's data, so nothing
  in it is called unfinished. The log says that the directory holds files
  while the database is not registered; the way out is to move the files
  out of `<db>` and restart the member.

When the marker or the directory cannot be written, or the marker cannot be
synced, `createdb` is not run, the log says it could not be prepared, and a
marker that start wrote is removed again. A termination that arrives
during that `createdb` is handled when it returns, and nothing more is
started; one handled just before the server start, which then still runs,
stops that server before the script exits.

Not covered: a registered database without the marker — left by an
interrupted `createdb` of a build from before #312, or a database whose
marker was lost — is started like any other, and a start that fails ends
the entrypoint and can still crash-loop the container. Whether such a
database is complete cannot be told from its files (POC-25).

**One running CUBRID per volume (#472, #475).** The old container of a Pod
deleted with `--grace-period=0 --force` can still run when its replacement
starts on the same volume (Kind, #357), and
CUBRID does not reliably refuse a second server on a running database
(POC-28, POC-29 part C). Under forced conditions, two servers diverged the
log: the returning master lacked acknowledged writes and its slaves applied
nothing more (POC-28). So each container of a member holds a lock on its
volume for its whole life, and a container starts nothing while another
holds it.

- **The member lock.** After the entrypoint installed its termination
  handler, and before anything writes to the volume except creating
  `CUBRID_DATABASES` itself (`mkdir -p`), it opens
  `<CUBRID_DATABASES>/.member-lock` (read and write, created when missing)
  on a descriptor it keeps until it exits, and runs
  `instance-manager wait-volume-free` with that descriptor as its
  descriptor 3. The command checks that the descriptor is that file and
  takes an exclusive open file description lock (`fcntl(F_OFD_SETLK)`, a
  write lock over the whole file) on it. Such a lock belongs to the open
  file description, not to the process: it stays held after the command
  has exited, for as long as the entrypoint (PID 1) or any child that
  inherited the descriptor runs (the manager, the CUBRID daemons), and the
  kernel drops it when the last of them ends, also on a SIGKILL. Closing
  another descriptor of the file does not drop it, as it would a POSIX
  lock. Another container on the volume sees it (POC-31). The lock is
  therefore held through every stage of the container's life: its
  `createdb`, its `cubrid server start` or `cubrid heartbeat start` before
  `cub_server` has taken its own lock, the manager's restores
  (`restoredb`, `restoreslave`) and HA bootstrap, and any utility the
  container runs. If PID 1 ends, the container ends, and with it the lock.
- **The wait.** While another container of the member holds the member
  lock, the command waits without a time limit and logs
  `member_lock_busy` (file, seconds waited) at once and then every 10
  seconds; it never breaks, removes or takes over the other holder's lock.
  Once it holds the lock it logs `member_lock_acquired`, then also waits
  while a CUBRID process holds its own lock on the volume: it asks the
  kernel (`fcntl(F_GETLK)`) about the files a running CUBRID holds a POSIX
  write lock on, `<db>_lgat` (the server; on an HA member also the log
  copier, in `<db>_<peer>`) and `<db>_lgla__lock` (the log applier), in
  every directory directly below `CUBRID_DATABASES` and every log
  directory registered in `databases.txt` (POC-29), and logs `volume_in_use`
  (file, PID, seconds waited) at once and then every 10 seconds, and
  `volume_free` when it returns. This second check covers a process of a
  container that took no member lock, such as one of an image from before
  #475 during an upgrade. The PID in `<db>_lgat__lock` is not used: it is
  left behind after a kill and names another PID namespace.
- **Failures.** Everything fails closed. A member lock file that cannot be
  opened for writing ends the container with nothing started. A descriptor
  that is not that file, or a lock that fails other than by being held,
  ends the command with exit 1 (`volume_wait_stopped`), and the container
  with nothing started. For the CUBRID locks, a missing file is free and any
  other failure counts as held (`volume_check_failed`). A `SIGTERM` or
  `SIGINT` to the entrypoint during the wait runs the shutdown command as
  at any other time (which records the stop, #464), ends the wait, and
  exits 0 with nothing started.

Why a lock held for the container's life, rather than a check: a check is
made once, and bash runs a trap only after the current foreground command
has returned, so a start the old container has begun completes after its
`SIGTERM`; until its `cub_server` has booted far enough to take its
`<db>_lgat` lock, a check finds the volume free. The member lock is taken
before the old container's first write and held until its last process
ends, whatever that process is. Why the lock is taken by the manager and
held by PID 1's descriptor rather than by a process that holds it: a POSIX
lock (the only kind the shell or a plain `fcntl(F_SETLK)` helper could
take) belongs to a process and would be dropped when that process exits,
or when any of its descriptors of the file is closed; a holder process
next to PID 1 would have to be watched, and its death would have to end
the container. With an open file description lock on PID 1's descriptor,
the holder is PID 1 itself, whose end is the container's end. Taking the
member lock, polled every second, is itself the wait, and the CUBRID-lock
check stays as the second step.

The command itself has no time limit, but the container's startup probe
(`/livez`, ten minutes) runs during the wait, because nothing listens
before the manager is launched. A volume held for longer than that gets the
container restarted by the kubelet, which sends `SIGTERM` (nothing is
started) and starts a new container that waits again. A long wait also
leaves less of those ten minutes for what the entrypoint starts after it,
as for a slow `createdb`, which already shares that budget. The old
container of a force-deleted Pod is killed within its grace period (120
seconds), so a wait is expected to end well inside the budget; a longer one
means something else holds the volume.

The wait sits in the entrypoint and not in the manager's `activate`: the
manager runs only as the entrypoint's child, after the wait, so a restore,
an HA bootstrap or the start of a completed restore's database never runs
before it.

Started as root (a plain `docker run --user 0`), the entrypoint takes the
member lock and waits before its `chown -R` of `CUBRID_DATABASES`, which
writes to the volume. It lets the lock go just before it re-executes itself
as `cubrid` and takes it again as `cubrid`; another container that takes
it in between is waited for, and nothing is written meanwhile. A
termination handled during the `chown` ends the script with nothing
started. A termination that arrives between the `exec gosu` and the
re-executed script's handler finds no handler and is lost (PID 1 ignores
it), so that script goes on to start; the same window existed before #475
at the very start of the script. The operator runs the container as UID
1000, where this branch is never taken.

Not covered:

- **A container that takes no member lock.** A container of an image from
  before #475 (during an upgrade) is covered only by the CUBRID-lock check,
  with that check's gap: a start it has begun but whose `cub_server` holds
  no lock yet is not seen. Anything else that writes to the volume without
  the member lock, such as a person's `csql -S` or utility in another
  container, is not covered either.
- **Another node.** Both locks are the kernel's of one node. A volume
  attached on a second node while a partitioned first node still runs a
  container on it is not covered; nor are network volumes, where `fcntl`
  locks go through the file system's own lock service (NFS with NLM is
  unverified). Kubernetes itself is not covered either (the checks ran in
  Docker).
- **Runtimes without `F_OFD_SETLK`.** A sandboxed runtime (gVisor, Kata)
  whose kernel interface lacks open file description locks fails the lock
  with an error other than "held": the container ends with nothing
  started, every time. It never starts without the lock. A build of the
  manager for another operating system fails the same way.

Each cluster has a token of its own (#270). Before it creates the cluster's
first Pod, the operator generates 256 random bits (hex) into the
`<cluster>-im-token` Secret (owned by the cluster), and calls each member with
the token it reads from the Secret of that member's cluster
(`<cluster>-<ordinal>` in the member's namespace). A token that can be read in
one namespace therefore authorizes nothing in a cluster of another namespace;
the operator never falls back to an unauthenticated call or to another
cluster's token. The operator itself needs no token setting.

A Pod's container reads the token when it starts, and the StatefulSet uses
`OnDelete`, so a changed token reaches a running Pod only when that Pod is
replaced (or its container restarts); a changed Secret alone would lock the
operator out of every member that still holds the old one. The operator
therefore replaces a token only with an overlap (#324), and the overlap is on
the operator's side: each Instance Manager holds one token, and the operator
calls a member with the current token and, when the member refuses it (401,
returned before the manager acts on the request), again with the previous
one. It remembers which token each member accepted and tries that one first,
so a member that still holds the previous token is not sent a refused request
on every call.

A rotation keeps the current token under the key `previousToken` of
`<cluster>-im-token`, writes a new one under `token`, then records the time
of that write in the Secret's annotation
`database.cubrid.io/im-token-rotated-at` and a Normal Event
`InstanceManagerTokenRotated`. Pods started from then on hold the new token.
The operator drops `previousToken` only when both hold for every member:
its container is running and was started after the rotation time, and its
Instance Manager accepts the current token when asked with that token alone
(`GET /v1/role` answers 200). The start
time is a cheap precondition; the question to the member is what ends the
overlap, so a node clock ahead of the operator's or a kubelet that read a
stale Secret cannot end it while a member still holds the previous token. A
member that is missing, not running, started earlier, refuses the current
token (401 or 403) or cannot be asked keeps the overlap open; so does any
other answer, such as a 5xx from the manager or a proxy, which shows neither
that the member holds the token nor that it refuses it (#840). When it ends the operator
records a Normal Event `InstanceManagerTokenOverlapEnded`; from then on the
previous token is neither sent nor accepted by any member. No second
rotation starts while `previousToken` is kept, since it would drop the token
running Pods hold; a request made during an overlap is reported once with a
Normal Event `InstanceManagerTokenRotationDeferred` (the reported request is
noted on the Secret as `database.cubrid.io/im-token-rotation-deferred`) and
carried out after it.
A rotation starts:

- when `<cluster>-im-token` has a token but no rotation time. An operator
  version that copied one shared token into every cluster wrote it so, and
  so did the first version with per-cluster tokens (#326), whose clusters get
  one rotation they did not need, which does no harm. Such a cluster is moved
  onto a token of its own on the operator's first reconcile, without a member
  left refusing the operator;
- when the `CubridCluster` annotation `database.cubrid.io/rotate-im-token` has
  a value that was not handled yet (the value handled last is recorded under
  the same annotation on the Secret). Any new value asks for one rotation.

The operator does not replace the Pods. To finish a rotation or the move off
a shared token, delete the cluster's Pods one at a time, slaves first and the
master last, each after the one before is Ready again. A missing or empty
token is generated anew without an overlap. When that happens while the
cluster's StatefulSet exists, the operator records a Warning Event,
`InstanceManagerTokenRegenerated` (without the token): the running Pods
refuse the operator until they are replaced, which it treats as no evidence
(ADR-0005), not as a failure. A member that refuses every token the operator
holds (401) or forbids the call (403) is reported apart from an unreachable
one, without the token: `PrimaryResolved` takes the reason
`InstanceManagerTokenRefused` and names the members, with a Warning Event of
that name, and a refused backup, restore or bootstrap call sets that reason
on its condition. The operator remembers per member only a
SHA-256 fingerprint of the token the member accepted last, never the token.
The manager compares the SHA-256 of the token it is sent with that of its own in constant time (`internal/instancemanager/server.go`, #271).

An operator version that reads only `token` (#326) and runs during an overlap
calls every member with the new token: members that still hold the previous
one refuse it until they are replaced.

Rolling the operator back to a version that copied one shared token is not
safe for running clusters. That version overwrites every `<cluster>-im-token`
with its own `IM_TOKEN`, while running Pods keep the generated token they
started with, so the old operator is refused (401) by every member until each
Pod is replaced. If its `instance-manager-token` Secret was deleted, it has no
token and reports `Ready=False`, reason `InstanceManagerTokenMissing`, and
creates no DB Pods.

The token is sent over plain HTTP inside the cluster network and is not
encrypted in transit; a NetworkPolicy limits who can reach the port, not who
can observe the traffic.

The error answers are fixed above ("Error answers") and the operation
states in `internal/instancemanager/operation.go`; the remaining `/v1/`
request and response schemas are not frozen. Every mutating command
must have a recorded state machine with terminal states and recovery
rules on the DB PVC.
