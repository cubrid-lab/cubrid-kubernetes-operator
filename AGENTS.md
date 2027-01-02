# cubrid-kubernetes-operator - AI Agent Guide

## Rules that always apply

This is the short form. The guides in the next section have the full rules, and they win if the two differ.

- Make one focused change. Before you start, check current `main`, the issue, its assignee and open pull requests. Do not take over claimed work.
- An existing `good first issue` is for people, including people who direct an AI agent. An agent that works on its own must not claim, comment on, label, implement or close one.
- An agent that works on its own starts only on an issue that a maintainer explicitly authorized for it.
- In work that a maintainer directs, a new public interface, runtime dependency or supported version needs a recorded maintainer decision before you implement it. People outside the project may propose one in a pull request without asking first.
- Merge only when a maintainer tells you to. Never merge a release pull request, push a tag, publish, or change a version by hand.
- Library code, public APIs, CI and publish workflows, and release notes need an independent review before a merge.
- Do not weaken CI, security checks or branch protection, and do not skip a test to hide a failure.
- Never report a test, review or approval that did not happen. Say what you did not run, and what an AI agent did.
- Answer every review comment before a merge, including comments from bots.
- Pull request titles are `type: description` or `type(scope): description`, without an issue number or a final period.
- Write issues, pull requests and comments in plain English for a reader who does not know the work. Explain internal names and numbers.
- Report a vulnerability privately, as [the organization security policy](https://github.com/cubrid-lab/.github/blob/main/SECURITY.md) says, never in a public issue or pull request.

## Guides to open for your task

Your tool loads this file but not the guides. Open the guide before you do that kind of work; its rules are as binding as the ones here.

| When you | Read first |
|---|---|
| Open, change, review or merge a pull request | [Pull request guide](docs/agents/pull-requests.md) |
| File, check, triage or label an issue | [Issue guide](docs/agents/issues.md) |
| Need another CUBRID version or a clean database | [Verification guide](docs/agents/verification.md) |
| Scaffold an API or webhook, design a controller, deploy or distribute | [Scaffolding and deployment guide](docs/agents/scaffolding.md) |
| Write issue, pull request, review or documentation text, or code comments | [Writing guide](docs/agents/writing.md) |
| Work without a person directing each step | [Autonomous work guide](docs/agents/autonomous-work.md) |

## Project Structure

**Single-group layout (default):**
```
cmd/main.go                    Manager entry (registers controllers/webhooks)
api/<version>/*_types.go       CRD schemas (+kubebuilder markers)
api/<version>/zz_generated.*   Auto-generated (DO NOT EDIT)
internal/controller/*          Reconciliation logic
internal/webhook/*             Validation/defaulting (if present)
config/crd/bases/*             Generated CRDs (DO NOT EDIT)
config/rbac/role.yaml          Generated RBAC (DO NOT EDIT)
config/samples/*               Example CRs (edit these)
Makefile                       Build/test/deploy commands
PROJECT                        Kubebuilder metadata Auto-generated (DO NOT EDIT)
```

**Multi-group layout** (for projects with multiple API groups):
```
api/<group>/<version>/*_types.go       CRD schemas by group
internal/controller/<group>/*          Controllers by group
internal/webhook/<group>/<version>/*   Webhooks by group and version (if present)
```

Multi-group layout organizes APIs by group name (e.g., `batch`, `apps`). Check the `PROJECT` file for `multigroup: true`.

**To convert to multi-group layout:**
1. Run: `kubebuilder edit --multigroup=true`
2. Move APIs: `mkdir -p api/<group> && mv api/<version> api/<group>/`
3. Move controllers: `mkdir -p internal/controller/<group> && mv internal/controller/*.go internal/controller/<group>/`
4. Move webhooks (if present): `mkdir -p internal/webhook/<group> && mv internal/webhook/<version> internal/webhook/<group>/`
5. Update import paths in all files
6. Fix `path` in `PROJECT` file for each resource
7. Update test suite CRD paths (add one more `..` to relative paths)

## Critical Rules

### Never Edit These (Auto-Generated)
- `config/crd/bases/*.yaml` - from `make manifests`
- `config/rbac/role.yaml` - from `make manifests`
- `config/webhook/manifests.yaml` - from `make manifests`
- `**/zz_generated.*.go` - from `make generate`
- `PROJECT` - from `kubebuilder [OPTIONS]`

### Never Remove Scaffold Markers
Do NOT delete `// +kubebuilder:scaffold:*` comments. CLI injects code at these markers.

### Keep Project Structure
Do not move files around. The CLI expects files in specific locations.

### Always Use CLI Commands
Always use `kubebuilder create api` and `kubebuilder create webhook` to scaffold. Do NOT create files manually.

### E2E Tests Require an Isolated Kind Cluster
The e2e tests are designed to validate the solution in an isolated environment (similar to GitHub Actions CI).
Ensure you run them against a dedicated [Kind](https://kind.sigs.k8s.io/) cluster (not your “real” dev/prod cluster).

### Issue Labeling (cubrid-lab org standard)
Write GitHub issues, PRs and comments in English.

Every newly opened issue first carries `status: needs triage`. Completed
triage assigns exactly one `priority: <value>` and exactly one
`size: <value>` label, alongside a type label
(`bug`/`enhancement`/`documentation`/`testing`/`chore`/`ci`/…). These must be
GitHub labels, not just text in the issue title or body. Agents and workflows
creating issues through CLI/API must supply the title and the intake
`status: needs triage` label at creation. Type, priority and size are confirmed
during review.

Use the following exact names, with **one space after the colon**:

- **Priority**: `priority: critical` | `priority: high` | `priority: medium` | `priority: low`
- **Size**: `size: XS` | `size: S` | `size: M` | `size: L` | `size: XL`

Do NOT introduce variants such as `priority:high`, `priority-high`, `P0`/`P1`/`P2`
or `size:S`. Reuse the repository's canonical labels; if a required label is
missing, create it with the exact name above before filing the issue.

| Label | Meaning | Rough guide |
|-------|---------|-------------|
| `size: XS` | Trivial change | < ~10 lines; single-file typo/config/one-liner |
| `size: S` | Small change (hours) | One Go file or one focused function; a single test or doc page |
| `size: M` | Medium change (one to two days) | A few files in one package; a new `_test.go` suite, a bug fix with a regression test, a CI job |
| `size: L` | Large change | Cross-cutting change across packages (API types + controller + Instance Manager); split into independently reviewable PRs |
| `size: XL` | Very large | Consider splitting into smaller issues before starting |

Generated output (`**/zz_generated.*.go`, `config/crd/bases/*`, `config/rbac/role.yaml`)
does not count toward size; estimate from the hand-written change.

Rules:

1. **Size reflects effort, not importance** — a one-line fix for a critical bug is still `size: XS`.
2. **Finalize both `priority:` and `size:` after triage.** If evidence or
   impact is uncertain, keep `status: needs triage`; provisional values do
   not signal that the review is complete.
3. **`good first issue` should be `size: XS` or `size: S`.**
4. **`size: XL` is a signal to split**, not a green light to start a sprawling change.

Each issue SHOULD also carry one `phase:` label classifying which roadmap stage
the work belongs to (a classification, not a status — status lives only in
`ROADMAP.md`):
- **Phase**: `phase: 0-decisions` | `phase: 1-foundation` | `phase: 2-ha` | `phase: 3-recovery` | `phase: 4-backup` | `phase: 5-hardening`

### Issue, PR and Commit Titles

For **issues**, describe one human-readable problem or outcome with a simple
type prefix: `bug:`, `feat:`, `test:`, `docs:`, `ci:` or `chore:`, as the
[local contribution guide](CONTRIBUTING.md#human-readable-issue-titles-scope-and-utc-evidence)
sets out.
Do not require an internal scenario code or component scope in the title.
For **PRs and commits**, keep the existing Conventional Commit syntax
`type(scope)!: description`, including `fix:` for a bug fix. See
[CONTRIBUTING.md — issue titles and UTC evidence](CONTRIBUTING.md#human-readable-issue-titles-scope-and-utc-evidence)
and [PR title rules](CONTRIBUTING.md#pull-request-and-commit-titles).

Agent checklist before writing or updating an issue:
1. Search related open/closed issues and open PRs; prefer an existing owner and
   do not duplicate a completed implementation.
2. Keep the body current, scoped and independently verifiable; put run logs in
   the owning scenario issue, not a broad parent.
3. Split implementation larger than two days into S/M issues when safe.
   L/XL issues coordinate children and retain explicit closure criteria.
4. Use **UTC**, e.g. `2026-10-27 14:35 UTC` or `2026-10-27T14:35:00Z`,
   for every **new** time in issues, PRs and evidence. Preserve the
   timezone of historical records when a conversion cannot be proven.
5. Preserve author credit, label metadata, dependencies, safety invariants,
   release boundaries and the temporary pre-v0.1 merge/review exception.

### Public issue writing

Write titles, bodies and comments for contributors who have no access to internal
planning or agent instructions. Describe the problem, confirmed evidence, scoped
work, checkable completion criteria and actual technical dependencies in plain
English. Do not insert temporary scheduling instructions, lettered work-area
codes (such as `Lane E` or `Workstream E`), agent handoff headings, `Start now`
blocks, or execution prompts into individual issues. Keep scheduling and resource
coordination in the designated tracking issue (#308 for v0.1), using descriptive
work-area names. Lab run announcements stay on #122, and start, handoff and
blocker comments stay on the owning issue. Real dependencies, safety restrictions, scenario identifiers,
and evidence requirements belong in the affected issue and must be preserved.
Technical terms such as CI lanes are not prohibited when they describe actual
system or test behavior rather than internal work allocation.

Before publishing or updating an issue, check that an external contributor can
understand it without the tracking issue or an agent prompt. When correcting
existing issues, preserve authorship, state, labels, assignees, raw evidence,
release scope and acceptance conditions; distinguish historical notes from
current work. Do not overwrite contributor comments or change release gates.

## v0.1 work-intake gate (effective 2026-11-18)

Before picking *any* implementation issue or adding a POC/test/helper, apply
[the v0.1 scope intake freeze](CONTRIBUTING.md#v01-scope-intake-freeze-effective-2026-11-18).
This check comes **before** the ordinary S/M issue selection and POC-first
workflow below. A task being technically executable, priority-labelled or
independently reviewable does not make it v0.1 work.

- If an existing mandatory safety, recovery, security or release verdict is
  blocked, cite that accepted gate and observed evidence; make the smallest
  correction and rerun the affected existing check.
- If the proposal is an optional design, new API/feature, extra POC/CI lane,
  tool cleanup or post-v0.1 research, do not start implementation during
  v0.1 stabilization. Record it only in its existing issue/backlog.
- Do not turn each POC finding into an assigned implementation child or
  upgrade an investigation hypothesis into an accepted release blocker.
  Keep confirmed safety failures visible, preserve raw evidence and request
  a maintainer decision when scope is disputed.
- Keep required VM/SQL validation, final-head CI and acknowledged-data
  safety checks unchanged. Submitted human PR review is optional before v0.1 only under
  explicit maintainer direction; missing acceptance still means No-Go.

### Issue lifecycle during v0.1

Follow [Closing issues during the v0.1 release](CONTRIBUTING.md#closing-issues-during-the-v01-release)
and the decision on #954. Distinguish implementation tasks, findings,
acceptance gates and backlog; use the #308 gate index and the issue's Release
line. Use the release milestones and repository-local classification labels
when provisioned; preserve canonical triage metadata. Close a bounded task
only after its scoped acceptance and applicable final-head checks are met.
Keep later real-environment verification on the named gate. Do not auto-close
a gate from a PR, hide unresolved mandatory evidence, or treat a duplicate
tracker closure as a scenario pass. Link and preserve all outstanding
obligations before consolidating. Findings belong on the owning gate first;
open a new task only when it needs a distinct fix. No gate weakening, fault
authority or publication authority follows from issue cleanup.

## Working on an Issue

Follow [CONTRIBUTING.md - Development workflow](CONTRIBUTING.md#development-workflow).
In short:

1. Pick a sub-issue sized `size: S` or `size: M`. A `size: L` issue is a
   tracking issue: do not implement it directly. Read the issue's dependencies
   and file pointers ("Depends on", "Where to look", "Related work") first,
   and check for an open PR on the same issue. Confirm availability and set the actual implementer as the GitHub
   Assignee before implementation. A claim comment is not an assignment. If
   assignment permission is missing, ask a maintainer and wait for assignment.
   Do not take an assigned issue without an agreed handoff; update Assignees
   on handoff and unassign when returning unfinished work to the queue.
2. State the expected result and what must never happen before changing code.
   For safety-relevant areas, review the failure paths first
   ([CONTRIBUTING.md - Development workflow](CONTRIBUTING.md#development-workflow)),
   and include a negative case the test must fail on.
3. Write the smallest failing test, and confirm it fails for the intended
   reason. A compile error, a missing dependency or a broken environment is
   not a valid failing test.
4. Implement, refactor, then run the related tests.
5. If the behavior needs a real database or a real failure, verify it there.
   Never report a unit or envtest pass as real-cluster validation.
6. If CUBRID's behavior is unknown, do not invent it in a mock. Run a small
   POC, record the observation in `docs/poc/`, then write the test.

Documentation-only, license-only and generated-file-only changes do not need a
failing test. Do not rewrite working code or existing tests only to follow
this order.

**One PR, one behavior change**, with its tests and documentation. If the work
will take more than two days, stop and split the issue at a boundary that can
be verified on its own.

**In the PR**, fill in the "Validation Evidence" section of the template:
issue and scenario IDs, the expected behavior and its source, the test level
(unit / envtest / real database on Kind / VM lab), the failing-test evidence,
the passing-test evidence, the environment, and what remains unverified. Use
`Closes #N` for the sub-issue only when the PR meets its completion condition
(otherwise `Refs #N`), and `Refs #M` for its tracking issue. Never
close a tracking issue from a PR.

**Report honestly.** Say which checks were not run and why. A scenario that
was skipped, blocked or not run is never described as passed, and an unknown
measurement is never reported as zero.

**Safety contract.** Do not change these without amending the ADR first
(`docs/adr/0005-failover-split-brain.md`): CUBRID performs failover; the
Operator never promotes a member on incomplete observations, never treats
ordinal 0 as the permanent master, and never picks a winner between diverged
data sets.

## Issue Management

Issue structure, scope terms, release targets and tracking-issue rules are in
[CONTRIBUTING.md - Issues](CONTRIBUTING.md#issues). In addition:

- **Repository-local scope.** An issue must be implementable, testable and
  closable with this repository's own code and criteria. Do not make another
  repository's task, or an issue that tracks work across repositories, a
  prerequisite. Cite external APIs or projects only as technical evidence.
- **Drafting check.** Before publishing, read the whole title and body. Remove
  work instructions that tie the issue to an event, a contest, a submission or
  a presentation. Use only commands that exist in the Makefile or CI. Name the
  actual files and a checkable "Done when", as in
  [CONTRIBUTING.md - Writing an issue](CONTRIBUTING.md#writing-an-issue).
- **Before creating an issue**, check the latest `main`, open and recently
  closed issues and open PRs; update an existing issue when the problem is
  already tracked. Never file review remarks, already fixed problems or
  duplicates automatically.
- **Assignment.** If assigning the implementer fails for lack of permission,
  say so; never report an issue as assigned when it is not.
- **Scope changes.** Update the issue when the work scope changes, and decide
  whether a newly found defect belongs to this issue or a new one.
- **Finishing.** Check every "Done when" item, update the affected documents,
  then close the sub-issue or file the remaining work separately and link it.
  A merged PR is not real-environment validation. Leave tracking-issue closure
  to a maintainer.
- **Release scope.** Never narrow a mandatory safety requirement or a release
  acceptance condition, or move work out of a release, without an explicit
  maintainer decision.
- **Evidence wording.** envtest is not evidence of scheduling or networking,
  Kind is not evidence of VM failure behavior, and one POC is not a general
  CUBRID guarantee. An unconfirmed cause stays a hypothesis. After a fix,
  check the regression under the same failure condition that exposed it.
- **Issue and PR titles must describe the behavior or outcome in plain
  language.** Never use internal scenario, lab or review IDs (`S04`,
  `S06`, `LAB01`, `R3`, `CTL-4`) in the title, even when followed
  by a few words. Put IDs in the body for traceability; review the
  completed title before publishing. For example, write
  `test: add HA failover test for unexpected VM power loss` instead of
  a title centered on `S04`. The existing `PR title` CI job rejects the
  known identifier patterns; review covers the rest. Do not merge while a review comment is unresolved
  or unanswered, or while a validation the change requires has not passed.
  Never write any form of close, fix or resolve next to an issue number,
  even negated ("does not close #N"), unless the PR closes it.
- **Regressions.** For a confirmed defect, record why the existing tests
  missed it and check related paths for the same pattern. A cause not yet
  known is recorded as unknown, never invented. Update existing tracking work
  instead of opening a process issue per defect.
- **CI and agent cost.** Choose tests by the changed files and their risk;
  documentation-only changes do not need product test runs. Never skip a
  required safety check to save cost. Avoid re-running CI on an unchanged
  commit. Do not re-run a flaky test until it passes: record the failure and
  file or update an issue for it. State which checks were skipped and why.

## Incubation Coordination

Follow the early-contribution and two-maintainer rules in `CONTRIBUTING.md`.
Confirm availability on the issue before implementation; maintainers decide
scope, architecture and releases. Each maintainer normally has one issue in
progress and reviews a finished PR before starting another issue. S/M effort
includes tests, documentation and review follow-up. Shared test infrastructure
has an owner, but each feature author writes their own tests. Do not split
tests from implementation between people. Reserve full three-VM lab runs so
only one is active. Never expose lab credentials to public workflows or PRs.

Keep changing delivery and validation status only in `ROADMAP.md`. Code
existence, unit/envtest results, manual engine POCs and live Operator scenario
validation are different evidence levels. Do not reopen accepted design or
completed POC issues just because integrated validation remains pending.

## After Making Changes

**After editing `*_types.go` or markers:**
```
make manifests  # Regenerate CRDs/RBAC from markers
make generate   # Regenerate DeepCopy methods
```
`make test`, `make build` and `make run` do not regenerate; run these first.

**After editing `*.go` files:**
```
make lint-fix   # Auto-fix code style
make test       # Run unit tests
make verify     # check-generated, format-check, vet, lint, check-docs and test, as CI runs them
```

**When a feature graduates from planned to implemented:**
Keep status in ONE place (`ROADMAP.md`) — never embed mutable project-phase
status ("Phase N", "later phase", "not implemented yet") in code docstrings or
`DESIGN.md` prose. Code comments describe present behavior, invariants, and
non-obvious choices only. When a PR ships a previously-planned feature, grep the
docs for the feature name plus `later phase`, `not implemented`, `Phase`, `TODO`,
and any old status-bearing strings (e.g. a renamed condition reason) and fix
them in the same PR — stale "not implemented" docs cause duplicate work and
break runbooks/alerts that reference the old strings.

### Where each kind of text belongs

| Text | Place |
|---|---|
| Release scope, dates and the status of each capability | `ROADMAP.md`, the only place for status |
| Present design and behaviour, no project phase or status | `DESIGN.md` |
| Decisions and their reasons | `docs/adr/` (each ADR listed in `DESIGN.md` section 22 and `docs/adr/README.md`) |
| Work to do and its evidence (lab runs, logs, measurements) | GitHub issues |
| Improvements and ideas the current release does not require | One GitHub issue each, whose body ends with `**Release:** backlog` (no status label); not listed in `ROADMAP.md` or `DESIGN.md` until scheduled. `ROADMAP.md` links the search `is:issue is:open in:body "Release: backlog"` |
| Observed CUBRID engine behaviour | `docs/poc/` |
| Procedures | `docs/testing/`, `docs/operations/`, `docs/observability.md` |

`make check-docs` (part of `make verify`, and run by CI on every PR) fails on
project-phase or status wording in `DESIGN.md`, on an ADR missing from
either ADR index, and on a `ROADMAP.md` longer than 300 lines or 32,000 bytes
or with a table row longer than 400 characters. Its pattern list and limits
are in `hack/docs_rules_test.go`.

## Testing & Development

```bash
make test              # Run unit tests (uses envtest: real K8s API + etcd)
make run               # Run locally (uses current kubeconfig context)
```

Tests use **Ginkgo + Gomega** (BDD style). Check `suite_test.go` for setup.

## Try it on a real CUBRID

Before you change code that depends on how CUBRID itself behaves, reproduce the current behavior on a real server. Run the same thing again after the change.

```bash
make try                             # start CUBRID in Docker and wait for it
make csql SQL="SELECT VERSION()"     # run one statement; without SQL it opens the shell
```

This is one CUBRID server without Kubernetes or HA, for checking what a statement or a utility does. It does not replace the Kind or lab evidence that an operator, HA or failover change needs. The [v0.1 work-intake gate](#v01-work-intake-gate-effective-2026-11-18) still decides what to work on.

- If a command fails, for example because port 33000 is taken, stop and report it. Do not test another server instead.
- Start both runs from the same data: use tables of your own, and recreate them in between. Check first which tables your run drops or rewrites, because the database may already hold the person's tables.
- Show the person you work with the command, the CUBRID version and both results, and suggest that they run it themselves.
- While the server is running, also try the cases next to your change: the same statement or utility as a user without DBA rights, and a second run. For a problem outside your task, follow "Report problems you find along the way" below.
- If Docker is not available, say that this was not run. Offline tests do not replace it.
- Changes to documentation only do not need it.
- When both runs are done, `make docker-down` stops CUBRID and keeps the data. If CUBRID was already running before you started, leave it running. Do not delete the Docker volumes unless the person asks: the data may be theirs.

## Report problems you find along the way

When you find a problem outside your current task, do not fix it in the same pull request, and do not leave it only in the chat. Reproduce it on a real CUBRID, then file an issue in the repository whose code or documentation must change.

1. **Ask once, before the first issue.** Ask the person you work with whether you may file the problems you find in this task as issues from their account. A yes covers the whole task. If they already asked you to file issues, do not ask again.
2. **Reproduce it on a real server.** Use the commands in "Try it on a real CUBRID", and run the reproduction twice, each time from fresh tables of your own. A problem that needs Kubernetes or HA is reproduced on Kind instead, or in the lab only when a maintainer asked for that run.
3. **Search for duplicates.** Look at open and closed issues and pull requests, including merged ones. If it is already open, show the person that link instead. If a fixed problem is back, file a new issue that links the old one.
4. **File it and show the link.** Use the fields of the bug report form: a minimal reproduction, the expected and actual results, and the CUBRID, Kubernetes, Go and operator versions you used. Say that an AI agent found it and that it was reproduced on a real server.

Follow [Issue Management](#issue-management) and the [v0.1 work-intake gate](#v01-work-intake-gate-effective-2026-11-18): add the finding to the issue that already owns it, and file a new one only when it needs a separate fix. Filing an issue does not make it v0.1 work.

Show a draft instead of filing when the person has not said yes, when you could not run CUBRID, or when the two runs differ. Mark what you did not run as "not verified". If nobody can answer, put the draft in your final report.

- Worth an issue: a bug, documentation that does not match the real behavior, or something that works differently on a supported CUBRID version. Style preferences, guesses and general refactoring ideas are not.
- When the cause is in CUBRID itself or in another project outside cubrid-lab, show the person a draft instead of filing it. Those projects have their own process.
- File at most three issues per task, the ones that affect users most. List the others in your final report.
- Never put a vulnerability in a public issue, including a server crash or a way around a safety check; follow [the organization security policy](https://github.com/cubrid-lab/.github/blob/main/SECURITY.md).
- Leave out passwords, connection details, and private code or data.

## Verify before you claim

"Reproduced", "fixed" and "works" need output from a real CUBRID in the current task. Reading the code or passing offline tests is not enough for a claim about database behavior.

### Check an issue

Someone other than the finder should do this: another person, or an agent in a new session.

1. **Use only what the issue says.** Run its reproduction on fresh tables. If you need a step that is not written there, note it.
2. **Find where it goes wrong.** Run the statement or utility with CUBRID alone, without Kubernetes. If the result is wrong there too, the cause is CUBRID or the command. If it is right, look at what the operator runs and when.
3. **Check what is expected.** Compare with this repository's documentation and with a supported CUBRID version. A documented limit is not a bug.
4. **Give one result:** reproduced, not reproduced, or not enough information, with the evidence below. Comment on the issue only if the person agreed. For an existing `good first issue`, give the result to the person instead.

A maintainer decides what happens next. Do not close, relabel or prioritize the issue because of your result.

### Check a fix

- Show that the new test fails without the fix and passes with it. Run both.
- Use the evidence level that the change needs ([CONTRIBUTING.md](CONTRIBUTING.md#testing-expectations)). One CUBRID server shows nothing about HA, failover or scheduling.
- Repeat the failure that exposed the problem, and show that the same failure is now handled.
- Run the cases next to the change again, not only the one from the issue.

### Evidence

Give the commit, the exact commands, the output of `SELECT VERSION()`, the package versions, and the output of both runs. Copy the output as it is. You may cut it with `...`, and you must remove passwords and private data. For anything that you did not run, write "not verified" and why.

### A separate server for checking

For another CUBRID version or a clean database, follow the [verification guide](docs/agents/verification.md). Never open existing data with another CUBRID version, and delete only a server that you started for the check.
