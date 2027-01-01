<!-- Title: `type: description` or `type(scope): description`, for example
`test: add HA failover test for unexpected VM power loss`. No scenario, lab or review IDs (S04, LAB01).
The "PR title" check enforces the format. See CONTRIBUTING.md#pull-request-and-commit-titles. -->

## Summary

<!-- The problem and why it matters, for a reader who does not know the internal IDs. Expand an ID on
first use: "HA token rotation test (S14)". For a behavior change, fill in both lines; otherwise
delete them. -->

Before:

After:

## Changes

<!-- What changed, and what you left out on purpose. For an API, support or safety decision, link
the ADR or the maintainer's decision, or say that it is pending. For a POC script or harness, link
its owner issue and removal trigger. -->

-

## Validation Evidence

<!-- Report only what ran, with the commit, command, result and CI link. Write n/a only where a
field does not apply. CONTRIBUTING.md#testing-expectations lists the evidence each kind of change
needs. -->

- Issue and scenario IDs, if any:
- Expected behavior and its source (ADR, CUBRID documentation, POC):
- Test level (unit, envtest, real database on Kind, VM lab):
- Failed before the change (including the negative test):
- Passes after the change:
- Engine version and image digest, for a real database or VM lab run:
- Not run or still unverified, and why:

## Related issues

<!-- "Closes #N" only if this PR meets the issue's completion condition; otherwise "Refs #N". Do not
write close, fix or resolve next to any other issue number, even in a negated sentence.
If an open PR overlaps, add "Supersedes #N", "Depends on #N" or "Parallel to #N" and the
reason; otherwise write "No overlapping PRs". -->

<!-- If an AI agent did material work, say what it did, what a person checked,
and who is accountable. Autonomous agents never take `good first issue` work. -->
AI agent involvement (write "none" if there was none):
