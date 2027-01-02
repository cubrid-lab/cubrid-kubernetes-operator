# Writing guide

> Moved from the root [AGENTS.md](../../AGENTS.md), kept here to keep that file short. Scope: issues, pull requests, reviews, documentation and code comments.
> The root file still applies. Where a rule below says "this file", it means AGENTS.md and its guides.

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
[Issue, PR and Commit Titles](../../AGENTS.md#issue-pr-and-commit-titles),
[CONTRIBUTING.md — issue titles and UTC evidence](../../CONTRIBUTING.md#human-readable-issue-titles-scope-and-utc-evidence)
and [PR title rules](../../CONTRIBUTING.md#pull-request-and-commit-titles); this
section adds nothing to them.

This is a local writing convention, not a new CI check, reviewer approval,
or merge gate. Keep existing repository-specific technical and safety rules.

## Repository-specific issue and PR evidence

This repository owns **Kubernetes reconciliation and CUBRID native HA cluster operations**. Issue and PR titles, bodies, ADR/design discussions and release or publication claims must start with **this repository's** affected files and observable behavior. Check Go controller code, CRD schemas, HA topology, actual cluster state, isolated kind/e2e tests, and safe operational runbooks. Do not reuse the rationale, issue tracker, implementation plan, test command, supported version claim or release schedule of another CUBRID Lab repository.

External Kubernetes operators may be research references, but cannot override CUBRID's native heartbeat/master election or replace verified cluster tests. When an external link represents a real integration, specification or independent comparison, explain why it is needed and distinguish external context from locally tested evidence. Before review, scan the issue/PR title and description, contributor/agent guidance, documentation and published notes for incorrect project names or cross-language tooling. Keep the existing local CI, security and maintainer approval rules unchanged; this is a manual writing check, not an additional CI gate.
