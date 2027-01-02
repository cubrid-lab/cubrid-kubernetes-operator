# Issue guide

> Moved from the root [AGENTS.md](../../AGENTS.md), kept here to keep that file short. Scope: writing, filing, triaging and labeling an issue.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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
