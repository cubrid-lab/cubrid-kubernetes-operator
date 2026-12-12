# Building the release evidence index for candidate `ae43ed43` and running the verifier

The candidate verifier (`test/evidence/cmd/candidate-matrix -verify`) needs a
release evidence index. The repository has no tool that writes one; only its
tests build one. `main.go` here is that same test logic (`indexRun` in
`verify_test.go`) as a small command. It changes no bundle and no result.

**Checked on 2026-12-11 UTC:** on the verifier's own synthetic candidate
(`buildCandidate` in `verify_test.go`, three runs: Kind, VM lab, VM power-off),
the index this command writes is identical to the test's index apart from
`createdAt`, and the verifier answers **AUTOMATED CHECKS GO — manual gates
pending** for both. A missing source is refused. It has not been run on the
candidate's real evidence yet: that needs the VM-lab bundles and the three
Kind artifacts in one directory.

## Candidate values

| Field | Value |
|---|---|
| Commit | `ae43ed43caa493c1b6c87beaf5d511de683e5bc0` |
| Manager image | `sha256:de615b277b68277073d27bf891e3ed632923da4bbbb424c5751524351993a5ac` |
| Instance Manager image | `sha256:3a535594af2d6637116a7a8a74b82fd13ee4319670c511353ec1553f99d12d89` |
| Workload client image | `sha256:81add6b151ad5dcb895f47333f75a68ac8527a70f9a8e9163397548cd21fdee2` (#126 comment 7550274241) |

## Steps (on the machine that has the evidence)

1. **Collect every attempt in one directory**, one directory per run, named
   by its run ID (`runId` in its `summary.json`). Every attempt on the
   candidate goes in, including failed and blocked ones, the smoke and
   baseline runs, and the three registry-image Kind runs (artifacts
   16370400632, 16389439048, 16391514935, unzipped). Do **not** put the soak
   bundle there: an unindexed bundle makes the candidate No-Go, and the soak
   is a manual gate.

   ```sh
   mkdir -p ~/ae43ed43-review/runs
   # copy or unpack each bundle to ~/ae43ed43-review/runs/<runId>/
   ```

2. **Write `sources.json`**, one entry per run directory:

   ```json
   {
     "<kind runId>": "https://github.com/cubrid-lab/cubrid-kubernetes-operator/actions/runs/48472032841/artifacts/16370400632",
     "<vm-lab runId>": "https://github.com/cubrid-lab/cubrid-kubernetes-operator/releases/download/evidence-v0.1-ae43ed43caa4/<runId>.tar.gz"
   }
   ```

   The verifier accepts only these two forms. A VM-lab run's source must be
   an asset of the pre-release `evidence-v0.1-ae43ed43caa4`. That pre-release
   does not exist yet; creating it and uploading the sanitized bundles is a
   publish action that is yours to decide. The verifier does not download
   the asset, so a **trial** index can name the asset you intend to upload
   and still be judged. Keep a trial index private and mark it as a trial;
   the final index is written once, after the assets exist, and never edited.

3. **Build the index from a scratch clone of the candidate** (not the clone
   that builds the lab harness, so that clone stays unmodified):

   ```sh
   git clone https://github.com/cubrid-lab/cubrid-kubernetes-operator ~/ae43ed43-review/src
   cd ~/ae43ed43-review/src && git checkout ae43ed43caa493c1b6c87beaf5d511de683e5bc0
   # the command is not in the candidate commit; copy it from this branch
   mkdir -p test/evidence/cmd/make-evidence-index
   cp <this branch>/test/evidence/cmd/make-evidence-index/main.go test/evidence/cmd/make-evidence-index/
   go run ./test/evidence/cmd/make-evidence-index \
     -runs ~/ae43ed43-review/runs -sources ~/ae43ed43-review/sources.json \
     -commit ae43ed43caa493c1b6c87beaf5d511de683e5bc0 \
     -operator sha256:de615b277b68277073d27bf891e3ed632923da4bbbb424c5751524351993a5ac \
     -cubrid sha256:3a535594af2d6637116a7a8a74b82fd13ee4319670c511353ec1553f99d12d89 \
     -workload sha256:81add6b151ad5dcb895f47333f75a68ac8527a70f9a8e9163397548cd21fdee2 \
     > ~/ae43ed43-review/candidate-index.json
   ```

   It refuses, and writes nothing, when a run directory has no source, a
   source names a directory that is not there, a directory is named
   differently from its run ID, or a bundle cannot be read. Files it cannot
   read are indexed as `unavailable`, which the verifier counts against the
   candidate.

4. **Run the verifier** (same clone):

   ```sh
   go run ./test/evidence/cmd/candidate-matrix -verify \
     -index ~/ae43ed43-review/candidate-index.json -runs ~/ae43ed43-review/runs \
     > ~/ae43ed43-review/candidate-verdict.md; echo "exit $?"
   ```

   Exit 0 means **AUTOMATED CHECKS GO — manual gates pending** (not release
   approval); exit 1 means **NO-GO** or **REVIEW REQUIRED**. Delete the copied
   `make-evidence-index` directory afterwards.

## What to expect

Read from the reports on #126, not from a run of the verifier:

- The three slave-drain fails (S15), the one lower-ranked slave-cut fail and
  the diverged data in three higher-ranked slave-cut runs (No-Go under the
  2026-12-04 rule) should make the overall verdict **NO-GO**.
- The three master-cut-off runs are raw `blocked` with `noTriggerMasterKept`.
  Their own rows show whether the verifier counts them as MEASURED,
  DISCLOSED; that is the open question from #126 comment 7589150645.
- S04 power-off rows will be missing (not run), which the verifier also
  reports.
