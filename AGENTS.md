# cubrid-kubernetes-operator - AI Agent Guide

## Pull request preparation and writing

- Before starting, verify the repository's current default branch (`main`), the owning issue/assignee, and existing open or recently merged PRs. Keep one coherent, independently reviewable change; coordinate overlap instead of duplicating work or rewriting a contributor's branch.
- Open ready PRs against the current default branch. A maintainer-approved release/backport or other integration branch is an explicit, documented exception. If work depends on an unmerged PR, keep it local or draft, name the prerequisite, and rebuild/rebase on the updated target after it merges (including squash merges); check the actual diff and rerun applicable final-head checks before requesting review.
- Follow this repository's existing PR title convention. Describe the concrete behavior or outcome in plain English, not a vague update, internal task ID, unexplained acronym, or agent narration.
- Write a concise, self-contained body: problem and before/after behavior, why the approach is needed, focused changes and non-goals, related issue/acceptance criteria and dependencies, and user-facing compatibility/risk when relevant. Use a closing keyword only when the change actually completes its linked issue.
- Report commands actually run, observed results (including failures/skips), applicable versions and final-head CI links; identify unrun checks and remaining limitations. Distinguish offline/mock checks from real system evidence. Never invent test, review, or approval results, or mark pending work complete. Disclose material agent involvement and actual human verification without generated boilerplate.
- For feature proposals, claimed gaps or significant design changes, separate observed behavior from inference. Test the strongest plausible existing alternative or counterexample, using the actual supported environment for environment-dependent claims where feasible. Prefer the least new contract; stop implementation and correct the issue if its premise is disproved.
- For maintainer-directed changes that add a stable public contract, runtime dependency, or material compatibility/support commitment, record the user need, alternatives, continuing maintenance cost and an explicit local product decision before implementation. Triage or green CI is not product approval; research is not implementation authorization. This does not restrict human-led outside contributors from proposing changes under local contribution rules or add a blanket approval gate for ordinary fixes.
- For a bug fix, include the minimal reproduction and a durable regression check when feasible, or explain why not. Report the environment and classify product, upstream/server or environment limitations; do not hide failures through broad skips or suppressions. For claims about another project, link its evidence as context; keep acceptance, validation and ownership local.
- If adding temporary tooling, identify its purpose, owner, local issue, evidence location and removal/review trigger. Prefer one-off manual execution over permanent CI for one-off work; justify new ongoing CI/test cost. Preserve stable supported tools and existing required checks.
- Before readiness and merge, recheck the base, head, focused diff, dependencies, actual CI/review results and unresolved findings. A skipped/stale/rate-limited bot review is not evidence of review. Preserve the repository's existing CI, security, contributor, independent review and release requirements; this guidance adds no new required check or merge authority.

**Verify the PR on GitHub.** Compare the base selector with the repository's
current default branch and inspect Files changed. With GitHub CLI, use
`gh repo view OWNER/REPO --json defaultBranchRef` and
`gh pr view NUMBER --repo OWNER/REPO --json baseRefName,headRefOid,isDraft`.
If the base differs, stop and confirm the documented exception. If the PR is
a draft or a prerequisite is open, wait. Repeat after retargeting or a new
commit and verify the diff, checks and review on the displayed commit.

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

## PR review outcomes (common decision rules)

Apply the same outcome rules to human-authored and AI-assisted PRs. Review the actual diff, linked issue, compatibility, tests, documentation, safety and risks on the **current head commit**.

- **`APPROVE`** when the reviewed code has no substantive blocking finding. An optional improvement may be suggested in the approval; do not leave a clean external PR at `COMMENT` solely because of non-blocking polish. Re-evaluate if the head changes.
- **`REQUEST_CHANGES`** for a concrete must-fix correctness, regression, test, compatibility, security, safety or policy finding. Point to the affected code and an observable failure/acceptance condition; re-review after a fix.
- **`COMMENT`** for a question, preliminary/undecided review, or a non-decisional note. For a PR authored by the same GitHub account, GitHub self-approval is unavailable: record review findings honestly instead of manufacturing an independent approval.
- **Approval is not CI or workflow authorization.** A code review may be approved before CI finishes, but `action_required`, pending, failed, stale, skipped required checks or a workflow awaiting an external-contributor run authorization are **not** passing CI. The workflow-run authorization is separate from a PR `APPROVE`.
- **Merge only after all applicable gates.** Check required statuses on the final head, unresolved threads, repository-specific integration/security/independent-review requirements, protected paths and the maintainer's explicit merge decision. AI/bot output is advisory, never human approval or executed-test evidence. An approval never waives a release/publishing gate, permits admin bypass of failing checks, or authorizes automatic merging of security/workflow changes.

This section standardizes review **outcomes**, not branch protection, required reviewer counts, contributor reservations, release cadence or project-specific safety gates.

## Organization PR review standard

This repository follows the CUBRID Lab [PR review standard](https://github.com/cubrid-lab/.github/blob/main/docs/PR_REVIEW_STANDARD.md): check the automated review results (CodeRabbit, Greptile and, where enabled, CodeQL) and reply to every review comment, including late ones, before merging; get an independent (agent or human) review for library code, public API, CI/publish workflows and release notes; the author does not approve their own PR. AI and bot findings stay advisory, but each one still gets a reply. The other review rules in this file apply in addition; where one of them asks for less, the standard applies.

## Unified PR Review Policy

Use identical change and review criteria regardless of whether work is
human-authored or developed with OpenCode, Codex, Claude Code, ChatGPT,
Copilot or another agent. No AI-specific Oracle/Copilot review is
mandatory. Optional AI reviews are **advisory**.

1. Scope one independently verifiable issue and change with relevant
   success/failure tests, documentation and safety invariants.
2. Use the **required GitHub Actions CI** result on the final PR head as
   authoritative for lint, generated manifests, unit/envtest and relevant
   Kind E2E scenarios. Local checks are useful but not a separate merge
   gate; manual cluster/VM evidence remains required where documented.
3. Human PR review is recommended, particularly for safety changes, but
   before v0.1 it is optional when an authorized maintainer explicitly
   directs the merge; AI feedback is only supporting context.
4. Preserve the normal **two-maintainer independent review** after v0.1,
   the existing safety/HA/backup and release **evidence gates**, and final
   maintainer merge authority. CI and AI summaries never grant automatic
   approval. Under the [temporary pre-v0.1 exception](CONTRIBUTING.md#until-v01-is-released),
   a PR may merge without a submitted reviewer approval, with the maintainer
   direction recorded on the PR. The exception waives only a submitted human
   approval: the independent (agent or human) review and the reply to every
   review comment that the organization PR review standard requires still
   apply.

Before an agent opens or revises a PR, compare its final code diff with the
human-readable title, summary, linked issue's acceptance criteria, changed
scenario contracts, and actual verification results. Do not describe pending,
cancelled, or unrun checks as passing. For baseline-derived thresholds, link
the raw runs/artifacts or reproducible aggregation and disclose selection or
retention limits; an unsupported number must not be represented as verified.
For required scenario limits, test zero/unset, unmeasured, boundary and
exceeded values against the same gate semantics as other scenarios. Do not
introduce an exception merely to keep CI green. After v0.1, leave approval pending if a required reviewer is unavailable;
never fabricate a human approval or substitute an AI review. Before v0.1,
explicit maintainer authorization permits a merge without a submitted human
approval **only when** all required final-head CI and applicable real SQL/VM/safety evidence gates
have passed. State the exception on the PR.

## PR overlap, priority, and readiness

- Before starting a PR, compare the assigned issue's decision, acceptance,
  phase prerequisites and owner against related open PRs and recent changes
  already merged to `main`. Name `Supersedes #N`, `Depends on #N` or
  `Parallel to #N` and the reason in the PR, or explicitly say `None`.
- Before merging, recheck `main`, overlapping PRs, required Go/Kind checks
  and any required *real VM-lab/SQL* evidence. A green Kind job or an AI
  summary cannot satisfy a real fault, recovery or release gate. An unresolved
  safety/ADR decision stops only dependent changes; independent validated
  work may still proceed.
- After a canonical change merges, reconcile displaced PRs and linked child
  issues promptly. Close a superseded PR with its replacement link or
  document remaining independent scope. Do not close tracking issues until
  their own scenario-level acceptance is verified. Preserve actual ownership
  and contributor discussion.
- When a policy or execution plan changes, compare active issues, labels,
  PR instructions and templates against the recorded decision. Fix stale
  prerequisites and contradictory priorities or document a narrow follow-up.
- A `priority:` label expresses impact and urgency, a `size:` label effort,
  and the next executable task also depends on readiness, agreed dependencies
  and phase safety. Prioritize Critical write-safety/HA and High recovery
  evidence ahead of optional cleanup without bypassing lab prerequisites.
  Record exceptions in the repository-local issue, not a shared tracker.

This is a maintainer coordination routine, not a new CI/merge gate or
permission to take an assigned task without a handoff.

## Issue difficulty (separate from size)

Alongside the existing priority and size review, maintainers and authorized
triagers apply **one difficulty label only when the evidence supports it**:

- `difficulty: beginner`: basic repository skills and clear, bounded checks.
- `difficulty: intermediate`: project-specific implementation or focused
  integration and failure-case validation.
- `difficulty: advanced`: specialist protocol, concurrency, data integrity,
  security, compatibility or architecture knowledge and correctness risk.

Consult the affected current default-branch source, issue evidence, acceptance
criteria, dependencies and overlapping PRs; do not infer difficulty from size,
priority, the title or keywords. If evidence is insufficient, leave difficulty
unset and record why. Re-fetch the saved labels and verify the difficulty or
the recorded reason it remains unset; remove the intake label only after
overall triage is complete. Do not change unrelated labels, priority, size,
ownership or triage status solely to classify difficulty.

Autonomous agents must never relabel existing newcomer-reserved issues; only
human maintainers may classify them without changing the reservation. Difficulty
does not authorize implementation, workflow execution, merging or release.
See the [shared difficulty rubric](https://github.com/cubrid-lab/.github/blob/main/docs/ISSUE_DIFFICULTY.md)
for examples. Existing repository-specific review and validation rules remain
unchanged.

## Issue triage lifecycle

Every new issue in this repository starts with `status: needs triage`.
Issue forms set it immediately, and the `issues: opened` workflow covers
external submissions. Agents using `GITHUB_TOKEN` must set the label at
creation because their issue events may not retrigger the workflow.

1. **Verify:** establish facts, unknowns and impact; compare existing/open
   issues and PRs to reject duplicate or invalid work; check local type,
   scope, phase, owner, acceptance and actual safety dependencies.
2. **Prioritize:** inspect **all currently open issues** in this repository,
   including paginated issues, Critical HA/write safety and High backup,
   recovery, real-VM-lab prerequisites and release blockers. Distinguish
   impact priority from execution readiness. Explain changes to existing
   labels when the relative order changes.
3. **Size:** apply exactly one `priority: critical/high/medium/low` and one
   existing `size: XS/S/M/L/XL`; separate overlarge implementations from
   their parent acceptance issue. Preserve `phase:`, safety/release scope,
   assignees and the applicable pre-/post-v0.1 review policy.
4. **Verify actual labels:** fetch the saved GitHub issue after changes and
   check type, priority, size, evidence, duplicates and decision. Only then
   remove `status: needs triage`. Keep it for unresolved investigations,
   incomplete evidence or pending ADR decisions. A valid issue the current
   release does not require ends with `**Release:** backlog`; no status
   label marks it.

Never auto-assign priority or auto-clear triage based solely on label count.
Kind evidence is not proof of VM-fault safety; no existing merge, test or
release gate is weakened by this issue-intake procedure.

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

## CLI Commands Cheat Sheet

### Create API (your own types)
```bash
kubebuilder create api --group <group> --version <version> --kind <Kind>
```

### Deploy Image Plugin (scaffold to deploy/manage ANY container image)

Generate a controller that deploys and manages a container image (nginx, redis, memcached, your app, etc.):

```bash
# Example: deploying memcached
kubebuilder create api --group example.com --version v1alpha1 --kind Memcached \
  --image=memcached:alpine \
  --plugins=deploy-image.go.kubebuilder.io/v1-alpha
```

Scaffolds good-practice code: reconciliation logic, status conditions, finalizers, RBAC. Use as a reference implementation.


### Create Webhooks
```bash
# Validation + defaulting
kubebuilder create webhook --group <group> --version <version> --kind <Kind> \
  --defaulting --programmatic-validation

# Conversion webhook (for multi-version APIs)
kubebuilder create webhook --group <group> --version v1 --kind <Kind> \
  --conversion --spoke v2
```

### Controller for Core Kubernetes Types
```bash
# Watch Pods
kubebuilder create api --group core --version v1 --kind Pod \
  --controller=true --resource=false

# Watch Deployments
kubebuilder create api --group apps --version v1 --kind Deployment \
  --controller=true --resource=false
```

### Controller for External Types (e.g., from other operators)

Watch resources from external APIs (cert-manager, Argo CD, Istio, etc.):

```bash
# Example: watching cert-manager Certificate resources
kubebuilder create api \
  --group cert-manager --version v1 --kind Certificate \
  --controller=true --resource=false \
  --external-api-path=github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1 \
  --external-api-domain=io \
  --external-api-module=github.com/cert-manager/cert-manager
```

**Note:** Use `--external-api-module=<module>@<version>` only if you need a specific version. Otherwise, omit `@<version>` to use what's in go.mod.

### Webhook for External Types

```bash
# Example: validating external resources
kubebuilder create webhook \
  --group cert-manager --version v1 --kind Issuer \
  --defaulting \
  --external-api-path=github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1 \
  --external-api-domain=io \
  --external-api-module=github.com/cert-manager/cert-manager
```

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
- If Docker is not available, say that this was not run. Offline tests do not replace it.
- Changes to documentation only do not need it.
- When both runs are done, `make docker-down` stops CUBRID and keeps the data. If CUBRID was already running before you started, leave it running. Do not delete the Docker volumes unless the person asks: the data may be theirs.

## Deployment Workflow

```bash
# 1. Regenerate manifests
make manifests generate

# 2. Build & deploy
export IMG=<registry>/<project>:tag
make docker-build docker-push IMG=$IMG  # Or: kind load docker-image $IMG --name <cluster>
make deploy IMG=$IMG

# 3. Test
kubectl apply -k config/samples/

# 4. Debug
kubectl logs -n <project>-system deployment/<project>-controller-manager -c manager -f
```

### API Design

**Key markers for** `api/<version>/*_types.go`:

```go
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"

// On fields:
// +kubebuilder:validation:Required
// +kubebuilder:validation:Minimum=1
// +kubebuilder:validation:MaxLength=100
// +kubebuilder:validation:Pattern="^[a-z]+$"
// +kubebuilder:default="value"
```

- **Use** `metav1.Condition` for status (not custom string fields)
- **Use predefined types**: `metav1.Time` instead of `string` for dates
- **Follow K8s API conventions**: Standard field names (`spec`, `status`, `metadata`)

### Controller Design

**RBAC markers in** `internal/controller/*_controller.go`:

```go
// +kubebuilder:rbac:groups=mygroup.example.com,resources=mykinds,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=mygroup.example.com,resources=mykinds/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mygroup.example.com,resources=mykinds/finalizers,verbs=update
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
```

**Implementation rules:**
- **Idempotent reconciliation**: Safe to run multiple times
- **Re-fetch before updates**: `r.Get(ctx, req.NamespacedName, obj)` before `r.Update` to avoid conflicts
- **Structured logging**: `log := log.FromContext(ctx); log.Info("msg", "key", val)`
- **Owner references**: Enable automatic garbage collection (`SetControllerReference`)
- **Watch secondary resources**: Use `.Owns()` or `.Watches()`, not just `RequeueAfter`
- **Finalizers**: Clean up external resources (buckets, VMs, DNS entries)

### Logging

**Follow Kubernetes logging message style guidelines:**

- Start from a capital letter
- Do not end the message with a period
- Active voice: subject present (`"Deployment could not create Pod"`) or omitted (`"Could not create Pod"`)
- Past tense: `"Could not delete Pod"` not `"Cannot delete Pod"`
- Specify object type: `"Deleted Pod"` not `"Deleted"`
- Balanced key-value pairs

```go
log.Info("Starting reconciliation")
log.Info("Created Deployment", "name", deploy.Name)
log.Error(err, "Failed to create Pod", "name", name)
```

**Reference:** https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines

### Webhooks
- **Create all types together**: `--defaulting --programmatic-validation --conversion`
- **When`--force`is used**: Backup custom logic first, then restore after scaffolding
- **For multi-version APIs**: Use hub-and-spoke pattern (`--conversion --spoke v2`)
  - Hub version: Usually oldest stable version (v1)
  - Spoke versions: Newer versions that convert to/from hub (v2, v3)
  - Example: `--group crew --version v1 --kind Captain --conversion --spoke v2` (v1 is hub, v2 is spoke)

### Learning from Examples

The **deploy-image plugin** scaffolds a complete controller following good practices. Use it as a reference implementation:

```bash
kubebuilder create api --group example --version v1alpha1 --kind MyApp \
  --image=<your-image> --plugins=deploy-image.go.kubebuilder.io/v1-alpha
```

Generated code includes: status conditions (`metav1.Condition`), finalizers, owner references, events, idempotent reconciliation.

## Distribution Options

### Option 1: YAML Bundle (Kustomize)

```bash
# Generate dist/install.yaml from Kustomize manifests
make build-installer IMG=<registry>/<project>:tag
```

**Key points:**
- The `dist/install.yaml` is generated from Kustomize manifests (CRDs, RBAC, Deployment)
- Commit this file to your repository for easy distribution
- Users only need `kubectl` to install (no additional tools required)

**Example:** Users install with a single command:
```bash
kubectl apply -f https://raw.githubusercontent.com/<org>/<repo>/<tag>/dist/install.yaml
```

### Option 2: Helm Chart

```bash
kubebuilder edit --plugins=helm/v2-alpha                      # Generates dist/chart/ (default)
kubebuilder edit --plugins=helm/v2-alpha --output-dir=charts  # Generates charts/chart/
```

**For development:**
```bash
make helm-deploy IMG=<registry>/<project>:<tag>          # Deploy manager via Helm
make helm-deploy IMG=$IMG HELM_EXTRA_ARGS="--set ..."    # Deploy with custom values
make helm-status                                         # Show release status
make helm-uninstall                                      # Remove release
make helm-history                                        # View release history
make helm-rollback                                       # Rollback to previous version
```

**For end users/production:**
```bash
helm install my-release ./<output-dir>/chart/ --namespace <ns> --create-namespace
```

**Important:** If you add webhooks or modify manifests after initial chart generation:
1. Backup any customizations in `<output-dir>/chart/values.yaml` and `<output-dir>/chart/manager/manager.yaml`
2. Re-run: `kubebuilder edit --plugins=helm/v2-alpha --force` (use same `--output-dir` if customized)
3. Manually restore your custom values from the backup

### Publish Container Image

```bash
export IMG=<registry>/<project>:<version>
make docker-build docker-push IMG=$IMG
```

## References

### Essential Reading
- **Kubebuilder Book**: https://book.kubebuilder.io (comprehensive guide)
- **controller-runtime FAQ**: https://github.com/kubernetes-sigs/controller-runtime/blob/main/FAQ.md (common patterns and questions)
- **Good Practices**: https://book.kubebuilder.io/reference/good-practices.html (why reconciliation is idempotent, status conditions, etc.)
- **Logging Conventions**: https://github.com/kubernetes/community/blob/master/contributors/devel/sig-instrumentation/logging.md#message-style-guidelines (message style, verbosity levels)

### API Design & Implementation
- **API Conventions**: https://github.com/kubernetes/community/blob/master/contributors/devel/sig-architecture/api-conventions.md
- **Operator Pattern**: https://kubernetes.io/docs/concepts/extend-kubernetes/operator/
- **Markers Reference**: https://book.kubebuilder.io/reference/markers.html

### Tools & Libraries
- **controller-runtime**: https://github.com/kubernetes-sigs/controller-runtime
- **controller-tools**: https://github.com/kubernetes-sigs/controller-tools
- **Kubebuilder Repo**: https://github.com/kubernetes-sigs/kubebuilder

## Human-readable communication (all agents)

Use this rule for text authored or edited by Codex, Claude Code, OpenCode,
ChatGPT, Copilot, or any other agent. It applies to issues, PRs, reviews,
comments, checklists, status updates, commit summaries, release notes,
documentation, presentations, and other maintainer-facing writing, and also
to source-code comments, test names and test comments (for example in the
installed HA harness under `test/installed/`). The local explanation requirements are specified below;
the safety, build and test rules in this file keep precedence over it.

- Write for a reader unfamiliar with the underlying test script, lab run,
  automation, or agent plan. Name the actual project, component,
  action, evidence, and location in ordinary, clear language.
- Never use unexplained internal identifiers as reader-facing labels or
  checklist instructions (for example, review codes such as `R3`, `CTL-4` or
  `A1/B1`). Do not substitute `P1`/`P2` for repository priority labels.
- When an internal identifier is necessary for accurate cross-reference,
  **describe the subject first**, then add the identifier in context:
  `a former primary rejoins as a slave after a failover (scenario S09)`.
  Use descriptive names, section titles, or paths wherever practical.
- Use natural, actionable wording. Prefer `Verify on the VM lab that the
  former primary rejoins as a slave without an automatic failback` to
  `S09 lab check`.
  Avoid compressed task fragments, unexplained acronyms, and generated
  process/status jargon.
- In comments and test descriptions, state the observed state, the expected
  behavior and the reason first, then the scenario or issue reference:
  `If the heartbeat command cannot reach a member or return its role, the
  post-restart HA state cannot be observed, so the result is blocked rather
  than failed (S06)`, not `observed nothing, as in S12 (#607)`. Do not rename
  tests, fixtures, scenario IDs or artifact paths to improve prose.
- Keep legitimate technical identifiers unchanged in code, tests, structured
  data, logs, specifications, and exact evidence references. Issue numbers,
  filenames, command names, APIs, error codes, and hashes are not prohibited.
  Do not break machine-readable references to improve prose.
- Before publishing, reread the text as a first-time maintainer. It should
  state what happened or needs to happen, why, and where without requiring a
  separate lookup table. Edit an existing editable comment to correct unclear
  wording rather than adding redundant follow-up comments.

Issue and pull request titles and UTC timestamps follow
[Issue, PR and Commit Titles](#issue-pr-and-commit-titles),
[CONTRIBUTING.md — issue titles and UTC evidence](CONTRIBUTING.md#human-readable-issue-titles-scope-and-utc-evidence)
and [PR title rules](CONTRIBUTING.md#pull-request-and-commit-titles); this
section adds nothing to them.

This is a local writing convention, not a new CI check, reviewer approval,
or merge gate. Keep existing repository-specific technical and safety rules.

## Repository-specific issue and PR evidence

This repository owns **Kubernetes reconciliation and CUBRID native HA cluster operations**. Issue and PR titles, bodies, ADR/design discussions and release or publication claims must start with **this repository's** affected files and observable behavior. Check Go controller code, CRD schemas, HA topology, actual cluster state, isolated kind/e2e tests, and safe operational runbooks. Do not reuse the rationale, issue tracker, implementation plan, test command, supported version claim or release schedule of another CUBRID Lab repository.

External Kubernetes operators may be research references, but cannot override CUBRID's native heartbeat/master election or replace verified cluster tests. When an external link represents a real integration, specification or independent comparison, explain why it is needed and distinguish external context from locally tested evidence. Before review, scan the issue/PR title and description, contributor/agent guidance, documentation and published notes for incorrect project names or cross-language tooling. Keep the existing local CI, security and maintainer approval rules unchanged; this is a manual writing check, not an additional CI gate.

## Human-led and bounded autonomous contributions

Human-only and human-directed AI-assisted contributions are equally welcome under the existing unclaimed-work path; no agent tool or tool-specific reviewer is required.

`good first issue` and any newcomer-reserved task are exclusively for human-led contributors, including people who direct AI assistance. Autonomous agents (external or maintainer-operated) must never claim, comment on, edit, assign, relabel, close, implement, submit PRs for, or otherwise take over or bypass existing newcomer-reserved issues. There are no exceptions, even with specific maintainer authorization. Human maintainers manage any newcomer issue lifecycle; agents may discover and report new opportunities without taking ownership or touching existing newcomer-reserved issues.

External or maintainer-operated autonomous agents may participate only on explicitly authorized, narrowly scoped, non-reserved local issues with an accountable human operator and a verified GitHub assignee. Check ownership and overlapping PRs, record acceptance criteria, affected files, non-goals and stop conditions before work, and stop when scope, permission, safety or evidence is uncertain. This is not authorization for other work, workflow privileges, merge or release. Report material agent involvement, actual checks and results, omitted checks, residual risks and the extent of human verification truthfully. No evaluation score or author/self-review replaces applicable CI, independent review or required human approval; a separate agent review may satisfy an existing independent-review requirement only where local policy permits, never a required human approval.

Preserve the v0.1.0 experimental release controls, cluster safety, security and installed/live evidence. A policy change cannot authorize deployment, source implementation, publishing or release. Existing local engineering, testing, security, review and release requirements remain unchanged. Record and review actual evidence from a bounded pilot before expanding autonomous participation.
