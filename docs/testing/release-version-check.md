# Refusing to overwrite a release version

`hack/release-version-check.sh` decides, before any release step writes
anything, whether a release version may be drafted for the frozen candidate
commit, whether a rerun may continue the draft an earlier run left behind, or
whether the run must stop. It only reads the GitHub API. It never creates,
edits or deletes a tag or a release. The [release dry run](#release-dry-run)
calls it with a read-only token. The [publishing workflow](#publishing-a-release)
runs it with its write token before it writes anything, again before it
drafts the release and again before it publishes the draft.

## What it decides

The release configuration (`release-please-config.json`) creates the GitHub
Release as a draft. GitHub creates the version's tag only when the draft is
published. release-please 17.3.0 sets the draft's target to the release commit
SHA ([`createRelease`](https://github.com/googleapis/release-please/blob/891bcf6253b390e39df9ff3e1c059a836bd39c98/src/github.ts#L1423)).
For a version tag such as `v0.1.0` and the candidate's full commit SHA:

| What GitHub shows for the version | Result |
| --- | --- |
| No tag and no release | `state=create`: draft it |
| No tag, one draft whose target is the candidate SHA | `state=resume`: a rerun after a failure continues that draft and never creates a second one |
| A published release | Refused: a published version is never overwritten |
| The tag exists, at any commit | Refused: the version was published or tagged by hand; a maintainer decides |
| A draft for another commit or a branch name | Refused: the version belongs to another candidate |
| More than one release with the tag name | Refused: a maintainer removes the extra drafts |
| A failed request, a server error, a refused token, a non-GitHub 404, a found tag without a full commit SHA, or an answer it does not recognize | Retried, then refused; never read as absence |

It reads every page of the release list, so an older release on a later page
is not missed. A page is accepted only if it is a JSON array whose every entry
is an object with a string tag name and a boolean draft flag; a truncated page
or an entry such as `null` or a bare string makes the answer unknown. A list
longer than 100 pages is not read to its end and is unknown too. It exits 0
for create and resume (and writes `state=` to `GITHUB_OUTPUT` when set), 1 for
a refusal or an unknown answer, and 2 for invalid input: a tag that is not
`vMAJOR.MINOR.PATCH`, a commit that is not a full SHA, `ATTEMPTS` that is not
a whole number of at least 1, or `RETRY_DELAY` that is not a number. Invalid
input is not echoed, and values quoted from the API in a refusal are escaped,
so a line break cannot start a workflow command of its own. The token reaches
curl through a file only the runner user can read, not on its command line.

GitHub lists drafts only to a token that can push to the repository. A token
without that right sees no draft, so the script would report `create` while a
draft exists. The release step must run it with the same token that writes
the release (`contents: write`).

## How it is tested

`go test ./test/release/` (part of `make test`) runs the script against a
stand-in GitHub API in the test process. It covers each row of the table,
a draft and a published release found only on the second page, a failure on
the second page, transient errors followed by either answer, malformed and
truncated pages, an endless list, invalid input and values that carry a
workflow command. Refusals must come from the first lookup, not after retries.
The stand-in fails the test on any request other than a GET with the
expected token, and the test checks that the token is neither printed nor on
a curl command line.

## What this does not show

The answers of the real GitHub API are not observed here: the table follows
GitHub's documented responses and the pinned release-please source. In
particular, whether a draft stays invisible to a token without push rights,
and the exact body of a 404 for a missing tag on this repository, are
documented behavior, not a recorded run. So is the draft-then-tag order itself:
that GitHub creates the version's tag only when the draft is published, and
not when the draft is created, has not been observed on this repository. The
script does not check the
release artifacts, the candidate freeze, the required scenario evidence, the
license and API group gates, or that release-please opens its release PR with
the GitHub App token so that CI runs on it. Those stay with issue #124, the
[release candidate procedure](release-candidate-review.md) and the
publication gates of #94.

## Release dry run

`.github/workflows/release-dry-run.yml` builds the artifacts of a proposed
release without publishing anything. A maintainer starts it from `main`:

```sh
gh workflow run release-dry-run.yml --ref main -f sha=<full commit SHA on main> -f version=v0.1.0 \
  -f install-profile=standalone
```

`install-profile` is required and has no default: `full` renders
`config/default`, `standalone` renders `config/release-standalone`
([standalone release profile](standalone-release-profile.md)). An empty or
any other value stops the run before anything is cloned.

It runs only on that manual dispatch, or as `publish.yml`'s verify job, and
its token can only read the repository. It has three jobs, so that the
values the publish job trusts are fixed before any of the candidate's code
runs on a runner.

**`build-images`** runs no `make`. In order, it:

1. refuses a commit that is not a full 40-character SHA, a version that is
   not `vMAJOR.MINOR.PATCH` or an install profile that is not exactly
   `full` or `standalone`, before anything is cloned;
2. checks out the trusted workflow commit, and builds the installer image
   check (`hack/check-installer-image`) from the workflow's own copy, which
   the version check's sparse checkout clones with its `go.mod` and
   `go.sum` (with `GOWORK=off`), so an older candidate without the checker
   is still checked;
3. confirms both that workflow revision **and** the requested source SHA are
   ancestors of `refs/remotes/origin/main`, then (and only then) checks out
   the source commit. No unverified requested source is checked out or
   executed;
4. runs this check, taken from the workflow's own commit, and continues only
   on `state=create`; a draft that a publishing rerun would resume also stops
   it;
5. builds the manager image and the Instance Manager image for linux/amd64
   from the same Dockerfiles as `make docker-build` and
   `make docker-build-instance-manager`, into OCI archives on the runner,
   with no push, no registry login, no build cache and no build record
   artifact, labelled with the commit time. The candidate's Dockerfiles run
   inside BuildKit's container, not on the runner;
6. requires the image manifest inside each archive (`skopeo inspect --raw`)
   to have the digest the build reported, and sets the job outputs: both
   digests, both archive SHA-256s and the checker's SHA-256;
7. uploads the archives (kept 1 day, or 7 with `keep-images`) and the
   checker as artifacts.

**`installer`** runs on another runner, after `build-images`:

1. selects the commit `build-images` verified;
2. installs the checker, held to its output SHA-256;
3. builds the installer manifest with `make build-installer` for the
   manager image and the Instance Manager image the release would publish,
   each named by tag and built digest
   (`IMG=<registry>/manager:vX.Y.Z@sha256:...`, and the same for `IM_IMG`),
   with `INSTALL_PROFILE` set to the requested profile, and stops if that
   changed a tracked file (the commit's generated files are stale);
4. stops unless the CubridCluster CRD in `install.yaml` matches the profile
   (`check-installer-image -profile`): for `standalone`, every served version
   carries the exact rule and message that `config/release-standalone` adds,
   once; for `full`, no version carries that rule;
5. runs the installer image check on `install.yaml` with `-require-digest`,
   and writes `release-dry-run.json`: the commit, version, install profile
   (`installProfile`), each image's
   digest, image ID and archive checksum from `build-images`' outputs, the
   installer's SHA-256, and which Instance Manager image the installer makes
   the manager use, with `usesBuiltInstanceManagerImage`;
6. uploads `install.yaml`, `release-dry-run.json` and `SHA256SUMS` as an
   artifact;
7. only then fails the run if the installer does not make the manager use
   the Instance Manager image `build-images` built.

This job runs the candidate's code, which on a hosted runner could change
anything on that runner, the checker and `jq` included. Its result is a
record for people: `publish.yml` trusts nothing from it without checking it
on its own runner against `build-images`' outputs.

**`rehearsal`** runs on a third runner, after `build-images`, and rehearses
`hack/release-push-images.sh` with `build-images`' archives and outputs on a
`registry:3.0.0` container (pinned by digest) bound to the runner's loopback
address, so nothing reaches GHCR: an attempt that stops after pushing the
manager image, its rerun (which must push only the missing Instance Manager
image), a further rerun (which must push nothing), and a version whose
manager tag already holds other bytes (which must be refused before
anything is pushed).

The installer image check reads the one Deployment of kind `apps/v1`
`Deployment` whose name ends in `controller-manager` and whose
`control-plane` label is `controller-manager`, and its one container named
`manager`. That container must run the built manager image, and its `args`
must set `--instance-manager-image` exactly once, to the built Instance
Manager image, in any form Go's `flag` package parses (`-flag=v`,
`--flag=v`, `-flag v`, `--flag v`). It fails on the flag after a `--`
(where the manager stops parsing), on the flag in `command`, on a flag with
no value, and on a reference that appears only in another resource,
annotation or container. Each manifest document must be a single object: a
`kind: List` is not unpacked, so a Deployment inside one is not found and
the check fails. It exits 3 when the manager sets no
`--instance-manager-image`; the record then names the manager's built-in
default image. Any other failure is recorded as "not verified" with the
checker's reason. With `-require-digest`, which the dry run passes, both
expected references must end in `@sha256:<64 hex digits>`; since the
installer must name exactly those references, an installer that names an
image by tag alone is "not verified".

`make build-installer` appends exactly one
`--instance-manager-image=<IM_IMG>` to the manager's `args` (`config/`
itself sets none). Without `IM_IMG` it derives the image from `IMG`'s
registry and tag: `IMG=<registry>/manager:<tag>` gives
`<registry>/instance-manager:<tag>`; an `IMG` without a tag or pinned by
digest stops it with a request to set `IM_IMG`. The dry run passes `IM_IMG`
explicitly, so for a candidate commit that contains this Makefile the last
`installer` step is expected to pass. kustomize 5.8.1 keeps a `name:tag@sha256:...` `IMG` as
given in the manager's `image` (observed locally with `make build-installer`
on 2026-11-26 UTC), and `IM_IMG` is written verbatim into the flag.

A candidate commit older than that Makefile renders an installer without
the flag: the manager would fall back to the mutable built-in default
`ghcr.io/cubrid-lab/cubrid-kubernetes-operator/instance-manager:dev`, not
the image built and recorded here, so the last `installer` step fails and
the record and the job summary say so. The first dry run on GitHub
([44947969205](https://github.com/cubrid-lab/cubrid-kubernetes-operator/actions/runs/44947969205),
commit `b94f1524`, 2026-11-21 UTC) failed this way.

`make deploy`, which the E2E suite and the Kind checks run with `IMG`
only, sets `--instance-manager-image` only when `IM_IMG` is given on the
command line or in the environment; otherwise the deployed manager keeps
its built-in default, as before.

### Promote mode: the candidate images, copied by digest

The release candidate is the pair of images `dev-images.yml` built and
pushed as `main-<full sha>` from the frozen commit, the merge commit of the
release PR (maintainer decision of 2026-12-02 UTC on
[#126](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/126#issuecomment-7332933723)).
A release publishes those bytes; a rebuild is a new candidate. Given both
candidate digests, the dry run builds nothing:

```sh
gh workflow run release-dry-run.yml --ref main -f sha=<release PR merge commit> -f version=v0.1.0 \
  -f install-profile=standalone -f manager-digest=sha256:<manager digest> -f instance-manager-digest=sha256:<Instance Manager digest>
```

A `main-<sha>` tag on GHCR does not show which workflow pushed it: any
workflow with `packages: write` can push an image labelled with the commit.
So in promote mode a first job, `dev-images-run`, runs the workflow's own
`hack/release-dev-images-run.sh` before anything is copied. It requires
exactly one completed, successful `dev-images.yml` run in this repository
on the branch `main` for the commit that holds an unexpired artifact
`dev-image-digests-<sha>` (a run dispatched from another branch runs that
branch's copy of the workflow and does not count; a failure to list a
run's artifacts stops the check), downloads that artifact and requires its
`digests.json` to name the commit and exactly the two candidate digests.
Only the push run of the commit, or a manual dispatch from `main` while
the commit is `main`'s head, can qualify: a dispatch builds the commit it
is given but GitHub files it under `main`'s head, so a later
`-f sha=<commit>` dispatch never qualifies, and a dispatch for another
commit while this one is `main`'s head records the other commit and does
not count. Never re-run a successful `dev-images.yml` run: the rerun
fails on the existing tags, its conclusion becomes failure, and the commit
has no candidate any more. `dev-images.yml` uploads
that artifact only after all three pushes succeeded. This is the only job
with `actions: read`, which it needs to list the runs and download the
artifact; it runs no candidate code, and in build mode it checks nothing.
The record's `promotedFrom.devImagesRun` names the run. An artifact past
its retention (the repository default, at most 90 days) cannot be checked,
so such a candidate cannot be promoted; a rebuild is a new candidate.

A step right after the format check chooses the mode: no digest builds as
above, both digests promote, and one digest alone or a digest that is not
`sha256:<64 lowercase hex digits>` stops the run, as does promote mode
without the run `dev-images-run` found. In promote mode
`build-images` sets up no Buildx and runs neither build step. Instead,
after the commit and version checks, it runs the workflow's own
`hack/release-candidate-images.sh copy`, which refuses, before anything is
copied:

- a commit that is not on `main` or is not the release PR merge for the
  version (`.release-please-manifest.json` sets the version at the commit and
  not at its first parent, the rule `publish.yml` applies), checked before
  any registry request;
- a `main-<sha>` tag that does not exist, or that answers another digest
  than the candidate's;
- a manifest at the candidate digest whose bytes do not hash to it, that is
  an image index rather than one image, or whose configuration does not
  hash to the digest it names;
- an `org.opencontainers.image.revision` label other than the commit, or a
  platform other than `linux/amd64`.

It then copies each image by digest with `skopeo copy --src-no-creds
--preserve-digests` into the archive the build would have written, and
requires the manifest inside it to have the candidate digest, checked after
the copy. The archive step, the `installer` job and the rehearsal then run
as in build mode on those archives, so `install.yaml` names both images by
the candidate digests. The record adds `mode` and, in promote mode,
`promotedFrom` with the development tag and `releaseMergeCommitChecked`;
the job summary says which mode ran.

A manual dry run may set `allow-non-release-commit` to rehearse promote mode
on a `main` commit that is not a release PR merge, for example before the
release PR has merged; the record then says
`releaseMergeCommitChecked: false`. `publish.yml` cannot set it: the input
exists only on the manual trigger, so the called dry run always checks the
release commit.

The registry is read without credentials, so `build-images` keeps only
`contents: read`; this needs the two GHCR packages to stay public, and a
private package stops the copy. A token realm the registry names must be
`https`. A promoted image carries the labels
`dev-images.yml` gave it (source, revision, creation time), not an
`org.opencontainers.image.version` label.

Any failed step fails its job, and the `installer` job summary shows how far
it got. It writes nothing outside the run (the Go setup's module cache is
turned off too), so a rerun starts from the same state.

Its limits:

- **Drafts are invisible to it.** GitHub lists draft releases only to a
  token that can push, and this job's token cannot. It therefore refuses an
  existing tag or published release, but not a draft: with this token the
  check's draft refusals (a draft for this or another commit, several
  drafts) will in practice not trigger. The publishing workflow must run the
  same check with its write token.
- **In build mode, the digests identify this build only.** The base images
  are mutable tags, so a later build of the same commit can produce other
  digests. Promote mode copies the candidate's digests instead. The
  image archives are kept 1 day, or 7 with `keep-images`.
- The installer names both images by tag and digest, and the digests are
  those of this build; the record keeps the tag references.
- It does not exercise release-please, the GitHub App token, a draft
  release or publication on GitHub. The draft and publication steps are
  tested only against a stand-in API (see below); the image steps against
  the registry inside the runner.

## Publishing a release

Three workflows take part, and only the last one publishes.

- `.github/workflows/release-please.yml` (*Release PR*) runs after every
  merge to `main`. release-please reads `release-please-config.json`
  (`release-type: go`) and `.release-please-manifest.json` and opens or
  updates one release PR that sets the next version in the manifest and
  adds its `CHANGELOG.md` section. The action's own `release-type` input is
  left out: with it, the action would build its configuration from its
  inputs and ignore the repository's files. `skip-github-release: true`
  keeps it from creating a tag or a GitHub Release, so no merge publishes
  anything, the merge of the release PR included. It writes with an
  installation token of the release-PR App, so that CI runs on the release
  PR; `GITHUB_TOKEN` gets no permission. The job runs in the environment
  `release-pr`, which holds that App's credential, and first refuses to run
  if the publishing App's key is visible to it. Before it uses the token, it
  requires the App that minted it (the token step's `app-slug` output) to be
  the one the environment variable `RELEASE_PR_APP_SLUG` names.
- `.github/workflows/release-dry-run.yml` builds and checks the artifacts
  without publishing, as [above](#release-dry-run).
- `.github/workflows/publish.yml` (*Publish Release*) publishes. A
  maintainer starts it from `main` after the release PR has merged:

  ```sh
  gh workflow run publish.yml --ref main -f sha=<merge commit of the release PR> -f version=v0.1.0 \
    -f install-profile=standalone -f installer-sha256=<qualified install.yaml SHA-256> \
    -f manager-digest=sha256:<manager digest> -f instance-manager-digest=sha256:<Instance Manager digest>
  ```

  The install profile is required, with no default, and is passed to the
  verify job. A `v0.1.x` version is accepted only with `standalone`, the
  profile the v0.1 line ships
  ([#308](https://github.com/cubrid-lab/cubrid-kubernetes-operator/issues/308#issuecomment-7774446264));
  other versions take either profile, and the dry run accepts both for any
  version; the publish job checks the verified `install.yaml` against it
  again with its own copy of the checker, and requires `release-dry-run.json`
  to name the same profile. Both digests are required: they are the candidate's, as the candidate
  record names them ([promote mode](#promote-mode-the-candidate-images-copied-by-digest)).
  The required `installer-sha256` is the 64-character lowercase hex hash of
  the exact `install.yaml` used in qualification, not a hash taken from the
  publishing run's newly rendered installer. Before any push, the publishing
  runner refuses a missing, malformed or mismatched hash. The dry run remains
  non-publishing and does not need that input. A different installer needs
  qualification, not a new hash copied from the publication attempt.
  `publish.yml` never rebuilds the images.

`publish.yml` has no push, pull request or schedule trigger. Its jobs run in
this order, and a failure stops every later step:

1. **`release-commit`** (read-only) runs only in this repository and only
   when the workflow was started from `refs/heads/main`. It refuses a
   malformed input; refuses to continue if either App key is visible to it
   (it runs in no environment, so a visible key is a repository or
   organization secret that any branch's workflow could read); refuses to
   continue unless the `production` environment has required reviewers on
   every reviewer rule with self-review prevented, no admin bypass and a
   deployment branch policy that lists exactly the branch `main` (GitHub
   would otherwise create the environment unprotected; both environment
   endpoints are readable by anyone who can read the repository, and a
   failed read stops the run); refuses a candidate digest that is not
   `sha256:<64 lowercase hex digits>`; checks that the workflow revision and the
   commit are on `main`; and checks that the commit is the release PR's
   merge for this version:
   `.release-please-manifest.json` at the commit sets the version and at its
   first parent does not. A later ordinary commit, which still names the same
   version, is refused. It takes the version's `CHANGELOG.md` section as the
   release notes. For v0.1.0 only, it prepends the reviewed
   `docs/releases/v0.1.0-publication-disclosures.md` from the trusted
   workflow revision on `main`; its first-line candidate marker must exactly
   match the requested release commit, and its body must be nonempty.
   This preserves the frozen candidate changelog while including later
   reviewed disclosures. A replacement candidate requires reviewing and
   updating the supplement before publication. It then requires the candidate digests to be the ones
   exactly one successful `dev-images.yml` run on `main` for the commit
   recorded (`hack/release-dev-images-run.sh`, as in
   [promote mode](#promote-mode-the-candidate-images-copied-by-digest)),
   and both packages to answer the candidate digests for `main-<sha>`
   without credentials (`hack/release-candidate-images.sh public`), which a
   private package would not. Its `actions: read` covers the
   environment, the run and its artifact.
2. **`verify`** calls the release dry run in promote mode with the same
   commit, version and candidate digests and `keep-images`, with a read-only
   token (`contents: read`, and `actions: read` for the dry run's
   `dev-images-run` job only). It refuses a version with a tag or a published release, copies both
   candidate images by digest after the checks of
   [promote mode](#promote-mode-the-candidate-images-copied-by-digest),
   builds `install.yaml`, requires
   the installer to use the Instance Manager image of the same build, and
   rehearses the image push on the runner's own registry. Its outputs are
   `build-images`' digests, archive SHA-256s and checker SHA-256.
3. **`publish-production`** runs in the GitHub Environment `production` and
   starts only after its required reviewers approve. They confirm the
   publication gates of issue #94 first (the
   [release candidate review](release-candidate-review.md)): the required
   scenario evidence, the license acceptance and the disclosure of the API
   group risk. It is the only job that writes, and it runs only the
   workflow's own copies of the scripts. The release (draft, files,
   publication and label) is written with a token of the publishing App,
   minted from the `production` environment's secrets; its own
   `GITHUB_TOKEN` has only `contents: read` and `packages: write`, for the
   image push. No candidate code runs on its runner. In order it:
   1. checks that the publishing App credential is present, mints the App
      token, and requires the App that minted it (the token step's
      `app-slug` output) to be the one the `production` environment
      variable `RELEASE_APP_SLUG` names, before the token is used;
   2. checks what it downloaded against `verify`'s outputs, not against the
      record: each archive's SHA-256 and the manifest digest inside it, the
      checker binary's SHA-256, and then, with that checker, that
      `install.yaml` names both images by tag and those digests
      (`-require-digest`) and was rendered for the install profile this run
      was started with (`-profile`). It requires `verify` to have run in promote mode,
      with the release commit checked and exactly the candidate digests
      this run was started with, and `verify` and `release-commit` to have
      found the same `dev-images.yml` run. It
      writes the image record the push and the notes use from the outputs,
      and requires the installer job's record to name this version, commit
      and install profile;
   3. runs the version check with the App token, which can write and so
      also sees drafts: a tag, a published release, a draft for another
      commit or several drafts stop the run;
   4. requires both packages to answer the candidate digests without
      credentials once more, so a package made private since
      `release-commit` stops the run before anything is pushed; then
      pushes the verified image archives with `hack/release-push-images.sh`
      (below), then reads back from GHCR, without credentials, with
      `hack/release-candidate-images.sh compare`, that each image's release
      tag and its `main-<sha>` tag both answer the candidate digest; a
      difference or a missing tag stops the run before the draft;
   5. drafts the release with `hack/release-publish.sh draft`: the files are
      `install.yaml` and its `SHA256SUMS`, and the notes end with the two
      image digests and a line saying they are the `main-<sha>` images,
      copied unchanged;
   6. publishes it with `hack/release-publish.sh publish`, only after the
      draft is checked again and the version's tag is confirmed absent right
      before the publishing request, which also sends `make_latest: "true"`
      (GitHub's default for a newly published release; a value set on the
      draft most likely does not carry over). As before, every version is
      published as a full release that becomes the latest, a patch of an
      older line or a tag with a suffix such as `-rc.1` included. Publishing
      makes GitHub create the
      tag at the commit, which is then required, and the published release
      must still hold exactly the verified files;
   7. moves the release PR's label from `autorelease: pending` to
      `autorelease: tagged`, so that release-please opens the next release
      PR. Until then a merged, untagged release PR blocks new ones: in
      release-please 17.6.0, the version `release-please-action` v5.0.0
      bundles, `Manifest.createPullRequests` returns without opening or
      updating any release PR while a merged PR carries the
      `autorelease: pending` label, and logs "There are untagged, merged
      release PRs outstanding - aborting". With `skip-github-release: true`
      nothing else removes that label. This was read from the release-please
      source, not observed on this repository.

### Failures and reruns

| What happened | What a rerun of the failed job does |
| --- | --- |
| A failure before the images were pushed | Starts over; nothing was written |
| Some images were pushed | Pushes only the missing ones; a tag that already holds the verified digest is left alone |
| An image tag holds other bytes | Refused before anything is pushed; a maintainer decides |
| The draft is missing a file, or the answer to its creation was lost | Resumes the one draft for this commit, replaces its notes and files, sets it to a full release (not a prerelease), and checks it again; never creates a second draft |
| A draft file differs from the verified one | Not published; the rerun replaces the draft's files |
| The answer to the publication was lost | The step decides from what GitHub then shows: a published release whose tag points at the commit |
| The version is already published, or its tag exists | Refused before anything is written; nothing is overwritten |
| The tag appeared after the draft was checked | Refused right before the publishing request; the draft stays a draft |
| A file of the just-published release is not the verified one | The step fails; a maintainer removes the release by hand (with immutable releases on, the files cannot change after publication) |
| Only the label step failed | Refused, because the version is now published; a maintainer moves the label by hand |

Rerun the **failed job** (*Re-run failed jobs*), not the whole run: the
rerun uses the artifacts the same run already verified, which are kept for
7 days. A new run copies the same candidate digests again, so tags that an
earlier run pushed already hold them and are not pushed again; a new run
with other digests is a new candidate, and its push is refused over tags
that hold the earlier digests. Until the draft is published,
nothing is announced: a draft is visible only to people who can push to the
repository. Image tags that a failed run pushed are public on GHCR, but no
release refers to them.

`hack/release-push-images.sh` checks every archive against the recorded
checksum, requires the image manifest inside it (`skopeo inspect --raw`) to
have the recorded build digest, and asks the registry for every tag before
the first push: a tag
the registry answers `MANIFEST_UNKNOWN` or `NAME_UNKNOWN` for is pushed with
`skopeo copy --preserve-digests`; a tag that holds the recorded digest is
not pushed again; a tag that holds another digest, or any answer it does not
recognize after retries, stops the run before anything is pushed. After the
pushes every tag must hold its recorded digest. Credentials reach curl and
skopeo in files only the runner user can read, and go only to a token
endpoint on the registry's own host.

`hack/release-publish.sh` creates the draft with one request that it never
retries; when the answer is lost, the next attempt finds that draft and
resumes it. A draft is checked by its state (still a draft, of this tag,
targeting the commit), by its exact set of files, and by downloading every
file and comparing its SHA-256 with `SHA256SUMS`.

Between that last draft check and the publishing request there is a short
window in which someone with push rights could replace a file on the draft.
The script cannot close it: GitHub publishes whatever the draft holds at
that moment. It is covered after the fact: the script downloads the
published release's files once more and fails if any differs, and with
immutable releases on, the files of a published release can no longer
change, so a replaced file is caught and stays visible for a maintainer to
act on.

### What protects publication

The `production` environment is **not** the only boundary, and on its own
it is not a hard one. A job gets the permissions its `permissions:` block
asks for whether or not it names an environment, so a copy of `publish.yml`
on another branch with the `environment:` line removed would get the same
`GITHUB_TOKEN`. What the environment does protect is its secrets: they
reach only a job that runs in it, after its reviewers approve, from a
branch its deployment branch rule allows. Publication therefore rests on
these together:

- **The publishing App token comes from `production`'s secrets only.** The
  draft, its files, the publication (which creates the tag) and the label
  are written with it. `publish-production`'s own `GITHUB_TOKEN` cannot
  write repository contents.
- **Two Apps.** The release-PR App, whose key lives in `release-pr` (no
  reviewers, opened by every push to `main`), is not a bypass actor of the
  tag ruleset, so a change merged to `main` that mints its token still
  cannot create a release tag. Only the publishing App, whose key lives
  only in `production`, may. *Release PR* refuses to run if the publishing
  key is visible to it, and `release-commit` refuses to run if either key
  is a repository or organization secret.
- **A check of the App behind each token.** A key stored under the other
  App's secret names still mints a token. Each job therefore compares the
  slug of the App that minted its token (the `app-slug` output) with the
  App its variable names, and stops on a difference or a missing variable.
  This catches an admin putting a key under the wrong App's secret names:
  the next run of the workflow fails. It is not a boundary against code.
  The check runs inside the workflow, after the token is minted (GitHub
  revokes the token at the end of the job), so a change merged to `main`
  can leave it out of a workflow, or add a workflow that runs in
  `release-pr` and uses a wrongly placed key without it. Keeping each key
  in its own environment is the admin's control. The variables are read
  as `vars.*`, which falls back to a repository or organization variable
  of the same name when the environment has none.
- **A `v*` tag ruleset** that blocks creating, updating and deleting tags
  matching `v*` for everyone except the publishing App (its only bypass
  actor). A token without that bypass, such as a branch workflow's
  `GITHUB_TOKEN` with `contents: write` or the release-PR App's token, can
  make a draft but cannot publish it, because publishing creates the tag.
  Whether the ruleset stops a draft's publication this way has not been
  observed on this repository; the first real publication checks it.
- **Trusted values from a job without candidate code.** The digests and
  checksums `publish-production` checks against come from the
  `build-images` job's outputs, set before the candidate's `make` runs on
  any runner, and the check runs on `publish-production`'s own runner.
- **Immutable releases**, turned on in the repository settings, so that a
  published release's files and tag cannot be changed afterwards. The
  publish step checks the published files once more; immutability keeps
  them so.
- **Main-only deployment branch rules** on `production` and `release-pr`,
  so a workflow from another branch cannot read their secrets.
- **The reviewer guard** in `release-commit` (above).

**GHCR is the exception.** GHCR does not accept a GitHub App installation
token, so the images are pushed with the job's `GITHUB_TOKEN`
(`packages: write`), and the environment does not protect that permission.
Any workflow in this repository can ask for `packages: write`;
`dev-images.yml` already has it on the same packages. A workflow on another
branch, written by someone who can push to this repository, could
therefore push a `v*` image tag without any approval. GHCR has no tag
protection to prevent it. `release-push-images.sh` refuses to publish over
a tag that holds other bytes, and the installer names both images by
digest, so an installed release runs the verified images even if a tag is
moved later. A personal access token stored in `production` would avoid
this, but it is broader than the App and was not chosen (2026-11-13
decision).

### What an admin provisions

Two GitHub Apps of the kind the maintainer chose on 2026-11-13, each
installed on this repository only. No token or key is stored in the
repository, and neither key is a repository or organization secret.

- **The release-PR App**, with *Contents: read and write* and *Pull
  requests: read and write*. It is **not** a bypass actor of the tag
  ruleset.
- **The environment `release-pr`**: no reviewers, and a deployment branch
  rule that allows `main` only. It holds only the release-PR App's
  secrets, `RELEASE_PR_APP_CLIENT_ID` (its Client ID) and
  `RELEASE_PR_APP_PRIVATE_KEY` (its private key), and the variable
  `RELEASE_PR_APP_SLUG`, the App's slug (the last part of its
  `https://github.com/apps/<slug>` address). Until both secrets exist,
  *Release PR* warns and updates no release PR; once they exist, it fails
  if the variable is missing or names another App.
- **The publishing App**, with *Contents: read and write* and *Pull
  requests: read and write*, the only bypass actor of the tag ruleset.
- **The environment `production`**: required reviewers with *Prevent
  self-review* on, *Allow administrators to bypass* off, and a deployment
  branch rule that allows exactly the branch `main`. It alone holds the
  publishing App's secrets, `RELEASE_APP_CLIENT_ID` and
  `RELEASE_APP_PRIVATE_KEY`, and the variable `RELEASE_APP_SLUG`, that
  App's slug. `publish.yml` refuses to run unless the reviewer and branch
  settings are as listed, and the publish job fails without the secrets,
  without the variable, or when the token's App is not the one it names.
- **A tag ruleset** on `v*` (creation, update and deletion restricted)
  whose only bypass actor is the publishing App.
- **Immutable releases**, turned on in the repository settings.

`release-commit` checks the reviewer settings and the branch list of
`production`. The ruleset, immutable releases and the branch rule of
`release-pr` are an admin's to keep; no workflow reads them.

### How the publishing path is tested

`go test ./test/release/` (part of `make test`) runs
`hack/release-publish.sh` against a stand-in GitHub API that keeps releases,
files and tags: a first draft and publication; a failed upload, after which
publication is refused and the rerun resumes the same draft; a lost answer to
the draft's creation and to the publication; a published release, a tag
without a release and a draft for another commit, each refused without a
write; a draft for this commit left by another token as a prerelease,
which the rerun resets to a full release, and whose publishing request asks
for it to become the latest; a draft file changed after the check; a tag
that appears right
before publication; a published file that is not the verified one; and
files that do not match `SHA256SUMS`. It runs `hack/release-push-images.sh`
against a stand-in registry and a stand-in skopeo: a push that fails after
the first image and its reruns; a taken tag, a changed archive, an archive
whose manifest is not the built digest and a registry error, each refused
before any push; and the registry token exchange. It runs
`hack/release-candidate-images.sh` against a stand-in registry, a stand-in
skopeo and a git history holding a release PR merge: a copy of both
candidates by digest, with and without an anonymous token exchange; a wrong
candidate digest, a missing `main-<sha>` tag, a revision label of another
commit, another platform, an image index and a registry error, each refused
before anything is copied; a commit that does not set the version, a later
commit that still names it and a commit off `main`, each refused before any
registry request; a rehearsal with the release commit check off; a copy
whose manifest is not the candidate's; malformed input, not echoed; and,
after a push, a release tag holding other bytes or missing. The workflow
tests check that the dry run builds only without digests and copies only
with both, with the workflow's own script after the commit check, that a
calling workflow cannot switch the release commit check off, and that
`publish.yml` requires both digests, passes them to `verify`, requires the
verified digests to be them, requires the qualified installer hash before the
push and reads the tags back between the push and the draft. It also reads the
workflows: `publish.yml` has only the manual trigger and runs only from
`main`; only `publish-production` can write and read secrets (besides the
key-visibility check), runs in `production` and writes the release with the
publishing App token, which it uses only after the step right after the
token step finds the token's App slug equal to `RELEASE_APP_SLUG` (another
App, an empty slug or an unset variable stops it); the writing steps come
in the order above; the
reviewer guard refuses an environment without reviewers, with self-review
allowed, with admin bypass, without a custom branch list, or with any
branch list other than exactly `main`, and an unreadable one; the key
guard refuses a visible App key; `publish-production` checks the
downloads against `verify`'s outputs before the push and pushes from a
record written from them. For the dry run they check that `build-images`
runs no `make`, builds the checker from the workflow's copy before the
candidate is checked out, and is where the trusted outputs come from; that
only the `installer` job runs `make build-installer`; and that the
installer is built with digest-pinned images. `release-please.yml` runs in
`release-pr` with the release-PR App, refuses a visible publishing key,
checks the token's App slug against `RELEASE_PR_APP_SLUG` in the same way
but only when a token was minted,
leaves the action's `release-type` input out, skips the GitHub Release and
gives `GITHUB_TOKEN` no permission, and the configuration keeps
`release-type: go`.

Not shown by these tests or by the dry run: the real GitHub API's answers to
the draft, upload and publication requests; promote mode in a workflow run,
with the runner's own skopeo (on 2026-12-02 UTC, the script's registry
checks passed read-only against the public `main-2200c216` images with a
stand-in skopeo, and skopeo 1.20.0 in a container copied the manager image
by digest into an OCI archive whose manifest kept the digest
`sha256:7e95407c…`; neither was a workflow run);
that publishing a draft creates
the tag at its target commit on this repository; the tag ruleset and
immutable releases in effect; a push to GHCR; the App token and the
`app-slug` it reports for the real Apps; how the real API treats
`prerelease` on a draft and `make_latest` on the publishing request; and
release-please opening the release PR. The first real publication is the
first observation of these.
