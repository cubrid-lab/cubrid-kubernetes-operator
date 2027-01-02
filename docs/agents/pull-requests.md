# Pull request guide

> Moved from the root [AGENTS.md](../../AGENTS.md), kept here to keep that file short. Scope: preparing, writing, reviewing and merging a pull request.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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
   approval. Under the [temporary pre-v0.1 exception](../../CONTRIBUTING.md#until-v01-is-released),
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
