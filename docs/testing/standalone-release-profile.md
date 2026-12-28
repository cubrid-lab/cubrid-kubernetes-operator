# Standalone release profile proposal

This is a prospective replacement candidate for #126, not a disposition of
the frozen ae43ed43 campaign. Its original contract, evidence and No-Go
inputs remain unchanged. Do not use this proposal as publication authority.

## Scope and isolation

A fresh install in the pinned reference environment only: one CUBRID 11.4.x
member, managed read-write and read-only access to that member, standalone
database lifecycle and retention, authenticated access, basic full backup
and restore into a new standalone cluster, and truthful status. No HA,
failover, member rebuild, automatic rejoin, unattended password rotation,
rolling upgrade, VM or network fault recovery claims.

The candidate overlay appends an admission rule to the generated CubridCluster
CRD without altering the base schema. Build explicitly with
`make build-installer INSTALL_PROFILE=standalone IMG=<manager-digest> IM_IMG=<instance-manager-digest>`.
The default stays `full`. The release dry run and the publishing workflow
take a required `install-profile` input with no default, render the
installer with it, check that the rendered CubridCluster CRD carries the
standalone rule exactly when the profile is `standalone`, and record the
profile in `release-dry-run.json`, which `SHA256SUMS` covers
([release dry run](release-version-check.md#release-dry-run)). Before selecting
this profile, review all controller/API/annotation paths, prove unsupported
operations cannot execute, and require a fresh environment without existing
CubridCluster objects or legacy HA workloads. Admission alone does not stop
reconciliation of pre-existing objects; never apply this overlay to downgrade
a populated lab. The release packaging and checker must bind the exact
standalone installer and image identities, reject the unguarded installer,
and fail closed for an unknown or absent profile when publishing this profile.

## Proposed acceptance contract

All checks below use the exact replacement candidate and installer.
The existing full-profile verifier continues to judge old evidence unchanged.
A separately reviewed standalone registry and verifier must require the
following, with real positive and negative evidence; a filter of the current
HA matrix is not sufficient.

| Required result | Acceptance |
| --- | --- |
| Installation and isolation | Fresh install, standalone admitted, otherwise valid three-member HA rejected for the profile rule, unsupported rebuild/HA actions unable to execute. Verify deletion and cleanup. |
| Standalone lifecycle | S00 and LAB00: real SQL, committed rows retained across Pod replacement, read-only write rejected, truthful status. |
| Retention | S13 retain/delete for standalone: retain preserves the owned data, delete removes only intended resources. |
| Authentication and security | Standalone DBA credentials, Instance Manager authorization and negative requests, no credential leakage, final-head security checks and built image toolchain provenance. |
| Standalone backup | Full backup of actual standalone DB, verified manifest and checksums, denied credentials/failed upload never reported Completed; source unchanged. |
| Standalone restore | Restore into fresh single-member target, exact known-point data and successful new writes; tampered artifact and occupied target refused; failed restore never starts incomplete data. |
| Durability and review | Standalone workload and capacity observation; explicit decision on appropriate soak and repetition count; installation and backup/restore reproduction, for v0.1 an automated run that the maintainer reviews (decision of 2026-12-25 UTC below); release approval. |

Existing S11/S12 successful lanes require LAB01 and the exact restore runner
creates a three-member target. They cannot establish this profile by renaming
their output or dropping LAB01.

**Maintainer decision of 2026-12-23 UTC (#126).** For v0.1, standalone backup,
restore into a new cluster, and the standalone real SQL (S00) and retention
(S13) behaviour are accepted on recorded manual evidence instead of registered
results, if the maintainer repeats the run personally (#127) and keeps the
evidence in the form #94 reviews. The standalone-only Kind lane and the
registered standalone backup and new-cluster restore runners move to v0.2,
where they must use the same artifact, SQL and safety oracles and verify
rejected wrong-profile, missing, malformed, failed and foreign-candidate
evidence. Everything else in the table above stays required, including the
refusals (denied credentials, interrupted upload, tampered artifact, occupied
target), a failed restore never starting incomplete data, Instance Manager
authorization, credential-leak and final-image checks, and the soak and
repetition decision. A manual record is not a Go verdict: no standalone Go
exists until the remaining requirements and acceptance decisions are met, and
an agent's rehearsal is not the maintainer's reproduction.

**Maintainer decision of 2026-12-25 UTC (#127).** The maintainer's personal
repetition of the run is replaced, for v0.1, by a run of the
[Standalone Reproduction workflow](../../.github/workflows/standalone-reproduction.yml)
against the pinned candidate that the maintainer reviews and records on #127
([reproduction kit, section 0](v0.1-reproduction-kit.md#0-who-reproduces-and-what-it-can-and-cannot-claim)).
The run covers installation, SQL, both retention policies, a Pod replacement,
a backup and a restore into a new cluster. It does not cover the refusals, the
authorization, credential-leak and final-image checks, or the soak and
repetition decision; those requirements are unchanged. The release notes must
say that no person reproduced the procedure by hand.

**Maintainer decision of 2026-12-26 UTC (#126).** For v0.1, three repetitions
of the reproduction and one 60-minute continuous SQL workload on the pinned
candidate, each on a disposable one-node Kind cluster, are enough repetition
and duration ([runs](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/127#issuecomment-8070399606),
[workload](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126)). A longer
standalone soak moves to v0.2. The release notes must say that no longer soak
was run. The decision sets the amount; #94 still reviews the evidence. The
24-hour soak of the HA campaign is unchanged.

## Standalone verification

The candidate verifier judges an index by this profile when asked:

```sh
go run ./test/evidence/cmd/candidate-matrix -verify -profile standalone \
  -index candidate-index.json -runs ./retained-runs > standalone-verdict.md
```

`-profile full`, the default, keeps the existing HA judgment; an unknown
profile is refused. The standalone profile requires the registered result
`installed-standalone-sql-smoke` (LAB00) and admits
`installed-preallocated-standalone-smoke`, `standalone-database-sql` (S00),
`cluster-deletion-retention-retain` and `cluster-deletion-retention-delete`
(S13) when a standalone lane records them. Every other result, and every run
of a lane that requires one, is No-Go: LAB01, HA, multi-member and
unregistered evidence cannot establish the profile.

These requirements have no registered result or runner, so each stays No-Go:

- the standalone installer identity, which index version 2 does not record;
- installation and isolation, and standalone authentication and security.

By the decision above, these are not judged by the verifier. The report lists
them under the manual gates, and they never count as Go: standalone real SQL
and retention (S00 and S13), and the proposed keys
`installed-standalone-backup-complete`, `-denied-credentials` and
`-interrupted-upload` (S11 variants `standalone-complete`,
`standalone-denied-credentials` and `standalone-interrupted-upload`) and
`installed-standalone-restore-new-cluster-exact`, `-tampered` and
`-occupied-target` (S12 variants with the same `standalone-` prefix). Their
recorded manual evidence is reviewed in #94. Agent runs on 2026-12-24 UTC
covered one interrupted upload and checked that a failed restore leaves the
engine unstarted (#126); they are not accepted as manual evidence yet.

S00 and S13 are recorded only by the full Kind lane, which also records HA
results, so a standalone index cannot hold them until a lane records them
alone; that lane moves to v0.2. Preserve the #1224 restore cleanup fix and #1227 security fix as
candidate prerequisites. #1225/#1226 may be deferred only after their
reachable paths are demonstrably excluded. Reuse the existing lab controls
and do not authorize any experiment here.
