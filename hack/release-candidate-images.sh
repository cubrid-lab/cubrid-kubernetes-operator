#!/usr/bin/env bash
# Promotes the release candidate's images by digest (#126, #124): the manager
# and Instance Manager images that .github/workflows/dev-images.yml built and
# pushed as main-<SHA> are the candidate, and a release publishes exactly
# those bytes. Nothing here builds an image; a rebuild is a new candidate.
#
#   copy     Run by the build-images job of release-dry-run.yml in promote
#            mode (and so by publish.yml's verify job). Before anything is
#            copied it requires, for each image:
#              - the tag main-<SHA> to exist, and to answer the digest the
#                candidate record names (MANAGER_DIGEST, INSTANCE_MANAGER_DIGEST);
#              - the manifest at that digest to hash to that digest, to be a
#                single-platform image manifest, and its configuration to
#                hash to the digest the manifest names;
#              - the configuration's org.opencontainers.image.revision label
#                to be SHA, and its platform linux/amd64;
#            and, unless REQUIRE_RELEASE_COMMIT is false, that SHA is on main
#            and is the release PR merge commit for VERSION, as publish.yml
#            requires: .release-please-manifest.json at SHA sets VERSION and
#            at its first parent does not. It then copies each image by
#            digest into ARCHIVE_DIR/<image>.oci.tar with skopeo
#            --preserve-digests, and requires the manifest inside the archive
#            to have the candidate digest. It writes <image>-digest and
#            <image>-id (the configuration digest) and release-commit-checked
#            to GITHUB_OUTPUT when that is set.
#   compare  Run by publish.yml after the images were pushed. For each image
#            the release tag TAG and the tag main-<SHA> must both answer the
#            candidate digest; anything else, an absent tag included, is a
#            refusal.
#   public   Run by publish.yml's release-commit job and again right before
#            the push: each image's main-<SHA> tag must answer the candidate
#            digest to a reader without credentials, which shows both
#            packages are public. A private package would otherwise stop
#            only the read-back after the push, leaving pushed tags that no
#            release names.
#
# The registry is read without credentials (the packages are public); no
# token is sent or needed. A token realm must be https unless INSECURE is
# true. A failed request, a server error or an answer it
# does not recognize is retried and then refused, never read as a match.
#
# Environment:
#   REGISTRY_HOST            e.g. ghcr.io
#   REPOSITORY               e.g. cubrid-lab/cubrid-kubernetes-operator
#   SHA                      full 40-character commit SHA of the candidate
#   MANAGER_DIGEST           candidate manager digest, sha256:<64 hex>
#   INSTANCE_MANAGER_DIGEST  candidate Instance Manager digest
#   VERSION                  copy: release version vMAJOR.MINOR.PATCH
#   REQUIRE_RELEASE_COMMIT   copy: "true" (default) or "false" for a rehearsal
#   ARCHIVE_DIR              copy: directory to write <image>.oci.tar into
#   TAG                      compare: the release tag
#   INSECURE                 "true" only for a plain-HTTP registry in tests
#   ATTEMPTS                 default 3; RETRY_DELAY default 5 (seconds)
# Exit codes: 0 verified, 1 refused, 2 invalid input. Invalid input is not
# echoed.
set -euo pipefail

mode=${1:-}
: "${REGISTRY_HOST:?}" "${REPOSITORY:?}"
SHA=${SHA:-}
MANAGER_DIGEST=${MANAGER_DIGEST:-}
INSTANCE_MANAGER_DIGEST=${INSTANCE_MANAGER_DIGEST:-}
INSECURE=${INSECURE:-false}
ATTEMPTS=${ATTEMPTS:-3}
RETRY_DELAY=${RETRY_DELAY:-5}

if ! [[ $REGISTRY_HOST =~ ^[a-z0-9.-]+(:[0-9]+)?$ && $REPOSITORY =~ ^[a-z0-9._/-]+$ ]]; then
  echo "::error::REGISTRY_HOST or REPOSITORY is not a registry name"
  exit 2
fi
if ! [[ $SHA =~ ^[0-9a-f]{40}$ ]]; then
  echo "::error::SHA is not a full 40-character lowercase commit SHA"
  exit 2
fi
for d in "$MANAGER_DIGEST" "$INSTANCE_MANAGER_DIGEST"; do
  if ! [[ $d =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "::error::A candidate digest is not sha256:<64 lowercase hex digits>"
    exit 2
  fi
done
case $INSECURE in
  true) scheme=http ;;
  false) scheme=https ;;
  *)
    echo "::error::INSECURE is not true or false"
    exit 2
    ;;
esac
if ! [[ $ATTEMPTS =~ ^[1-9][0-9]{0,2}$ && $RETRY_DELAY =~ ^[0-9]{1,4}(\.[0-9]+)?$ ]]; then
  echo "::error::ATTEMPTS or RETRY_DELAY is not a number"
  exit 2
fi
case $mode in
  copy)
    VERSION=${VERSION:-}
    REQUIRE_RELEASE_COMMIT=${REQUIRE_RELEASE_COMMIT:-true}
    : "${ARCHIVE_DIR:?}"
    if ! [[ $VERSION =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
      echo "::error::VERSION is not vMAJOR.MINOR.PATCH"
      exit 2
    fi
    if [ "$REQUIRE_RELEASE_COMMIT" != true ] && [ "$REQUIRE_RELEASE_COMMIT" != false ]; then
      echo "::error::REQUIRE_RELEASE_COMMIT is not true or false"
      exit 2
    fi
    tools="jq curl skopeo sha256sum git"
    ;;
  public)
    tools="jq curl sha256sum"
    ;;
  compare)
    TAG=${TAG:-}
    if ! [[ $TAG =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]; then
      echo "::error::TAG is not vMAJOR.MINOR.PATCH"
      exit 2
    fi
    tools="jq curl sha256sum"
    ;;
  *)
    echo "::error::Usage: release-candidate-images.sh copy|compare|public"
    exit 2
    ;;
esac
for tool in $tools; do
  command -v "$tool" > /dev/null || {
    echo "::error::$tool is required"
    exit 2
  }
done

declare -A candidate=([manager]=$MANAGER_DIGEST [instance-manager]=$INSTANCE_MANAGER_DIGEST)
images="manager instance-manager"
dev_tag="main-$SHA"
accept='application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json, */*;q=0.1'

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

sum() { sha256sum "$1" | cut -d' ' -f1; }

# request prints the HTTP status of a GET, with the body in $work/body and the
# headers in $work/headers. It prints 000 when no answer came.
request() {
  local code
  : > "$work/body"
  : > "$work/headers"
  code=$(curl -sS -o "$work/body" -D "$work/headers" -w '%{http_code}' \
    --connect-timeout 10 --max-time 120 "$@" 2> "$work/err") || code=000
  printf '%s' "$code"
}

detail() {
  printf '%s %s' "$(head -c 300 "$work/body" 2> /dev/null | tr -d '\r\n')" "$(head -c 300 "$work/err" | tr -d '\r\n')"
}

header() {
  sed -n "s/^$1:[[:space:]]*\\([^[:space:]]*\\)[[:space:]]*\$/\\1/Ip" "$work/headers" | tail -n 1 | tr -d '\r'
}

# get fetches path (manifests/<ref> or blobs/<digest>) of an image and prints
# the HTTP status. On a 401 it asks the realm the registry names for an
# anonymous pull token; no credentials are ever sent. Blob requests follow
# redirects, which curl makes without the Authorization header when they
# leave the registry's host.
get() {
  local image=$1 path=$2 url code challenge realm service bearer
  url="$scheme://$REGISTRY_HOST/v2/$REPOSITORY/$image/$path"
  code=$(request -L -H "Accept: $accept" "$url")
  if [ "$code" = 401 ]; then
    challenge=$(sed -n 's/^www-authenticate:[[:space:]]*Bearer[[:space:]]*\(.*\)$/\1/Ip' "$work/headers" | tr -d '\r' | tail -n 1)
    realm=$(printf '%s' "$challenge" | sed -n 's/.*realm="\([^"]*\)".*/\1/p')
    service=$(printf '%s' "$challenge" | sed -n 's/.*service="\([^"]*\)".*/\1/p')
    if ! [[ $realm =~ ^https:// ]] && ! [[ $INSECURE = true && $realm =~ ^http:// ]]; then
      echo "registry asked for authentication without an https token realm: $(detail)" >&2
      printf '000'
      return
    fi
    code=$(request -G --data-urlencode "service=$service" \
      --data-urlencode "scope=repository:$REPOSITORY/$image:pull" "$realm")
    if [ "$code" != 200 ] || ! bearer=$(jq -er '(.token // .access_token) | strings' "$work/body" 2> /dev/null); then
      echo "anonymous token request for $image answered $code: $(detail)" >&2
      printf '000'
      return
    fi
    (
      umask 077
      printf 'Authorization: Bearer %s\n' "$bearer" > "$work/bearer"
    )
    code=$(request -L -H "@$work/bearer" -H "Accept: $accept" "$url")
  fi
  printf '%s' "$code"
}

# tag_digest prints the digest the registry answers for image:tag, "absent"
# for a registry's "manifest unknown", or "unknown" with the reason on stderr.
tag_digest() {
  local image=$1 tag=$2 code digest
  code=$(get "$image" "manifests/$tag")
  case $code in
    200)
      digest=$(header docker-content-digest)
      if [ -z "$digest" ]; then
        digest="sha256:$(sum "$work/body")"
      fi
      if [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]]; then
        printf '%s' "$digest"
      else
        echo "manifest of $image:$tag answered a digest it does not recognize: $(detail)" >&2
        printf unknown
      fi
      ;;
    404)
      if jq -e 'any(.errors[]?; .code == "MANIFEST_UNKNOWN" or .code == "NAME_UNKNOWN")' "$work/body" > /dev/null 2>&1; then
        printf absent
      else
        echo "manifest of $image:$tag answered 404 without a registry error code: $(detail)" >&2
        printf unknown
      fi
      ;;
    *)
      echo "manifest of $image:$tag answered $code: $(detail)" >&2
      printf unknown
      ;;
  esac
}

# settled retries an unknown answer of tag_digest.
settled() {
  local attempt=1 answer
  while :; do
    answer=$(tag_digest "$1" "$2") || answer=unknown
    if [ "$answer" != unknown ] || [ "$attempt" -ge "$ATTEMPTS" ]; then
      printf '%s' "$answer"
      return
    fi
    attempt=$((attempt + 1))
    sleep "$RETRY_DELAY"
  done
}

# require_tag refuses unless image:tag answers the candidate digest.
require_tag() {
  local image=$1 tag=$2 answer
  answer=$(settled "$image" "$tag")
  case $answer in
    "${candidate[$image]}") ;;
    absent)
      if [ "$tag" = "$dev_tag" ]; then
        echo "::error::$image:$tag does not exist; the candidate is the image dev-images.yml pushed for commit $SHA"
      else
        echo "::error::$image:$tag does not exist"
      fi
      exit 1
      ;;
    unknown)
      echo "::error::Could not read $image:$tag after $ATTEMPTS attempts"
      exit 1
      ;;
    *)
      echo "::error::$image:$tag holds $answer, not the candidate digest ${candidate[$image]}; a rebuild is a new candidate"
      exit 1
      ;;
  esac
}

if [ "$mode" = public ]; then
  for image in $images; do
    require_tag "$image" "$dev_tag"
    echo "$image:$dev_tag answers the candidate digest ${candidate[$image]} without credentials"
  done
  exit 0
fi

if [ "$mode" = compare ]; then
  for image in $images; do
    require_tag "$image" "$TAG"
    require_tag "$image" "$dev_tag"
    echo "$image:$TAG and $image:$dev_tag both hold the candidate digest ${candidate[$image]}"
  done
  exit 0
fi

# copy. The release PR merge commit, as publish.yml's release-commit job
# checks it, before any registry request.
release_commit_checked=false
if [ "$REQUIRE_RELEASE_COMMIT" = true ]; then
  if ! git cat-file -e "$SHA^{commit}" 2> /dev/null ||
    ! git merge-base --is-ancestor "$SHA" refs/remotes/origin/main; then
    echo "::error::Commit $SHA is not on main"
    exit 1
  fi
  want=${VERSION#v}
  manifest() { git show "$1:.release-please-manifest.json" 2> /dev/null | jq -er '."." | strings'; }
  if ! now=$(manifest "$SHA") || [ "$now" != "$want" ]; then
    echo "::error::.release-please-manifest.json at $SHA does not set version $want; only the release PR merge commit is promoted"
    exit 1
  fi
  if prev=$(manifest "$SHA^1") && [ "$prev" = "$want" ]; then
    echo "::error::Version $want was already set before $SHA; only the release PR merge commit is promoted"
    exit 1
  fi
  release_commit_checked=true
fi

declare -A config_digest
for image in $images; do
  digest=${candidate[$image]}
  require_tag "$image" "$dev_tag"
  # The manifest by digest: its bytes must hash to the digest, and it must be
  # one image for one platform, not an index.
  code=$(get "$image" "manifests/$digest")
  if [ "$code" != 200 ] || [ "sha256:$(sum "$work/body")" != "$digest" ]; then
    echo "::error::The manifest of $image@$digest could not be read or does not hash to that digest"
    exit 1
  fi
  if ! media=$(jq -er '.mediaType // empty' "$work/body") ||
    { [ "$media" != application/vnd.oci.image.manifest.v1+json ] &&
      [ "$media" != application/vnd.docker.distribution.manifest.v2+json ]; }; then
    echo "::error::$image@$digest is not a single-platform image manifest"
    exit 1
  fi
  if ! cfg=$(jq -er '.config.digest | strings' "$work/body") || ! [[ $cfg =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "::error::The manifest of $image@$digest names no configuration digest"
    exit 1
  fi
  code=$(get "$image" "blobs/$cfg")
  if [ "$code" != 200 ] || [ "sha256:$(sum "$work/body")" != "$cfg" ]; then
    echo "::error::The configuration of $image@$digest could not be read or does not hash to $cfg"
    exit 1
  fi
  revision=$(jq -r '.config.Labels["org.opencontainers.image.revision"] // ""' "$work/body")
  if [ "$revision" != "$SHA" ]; then
    echo "::error::$image@$digest is labelled with revision '$(head -c 80 <<< "$revision" | tr -d '\r\n')', not commit $SHA"
    exit 1
  fi
  if [ "$(jq -r '"\(.os)/\(.architecture)"' "$work/body")" != linux/amd64 ]; then
    echo "::error::$image@$digest is not a linux/amd64 image"
    exit 1
  fi
  config_digest[$image]=$cfg
  echo "$image:$dev_tag is $digest, revision $SHA"
done

skopeo_args=(--retry-times 3 --src-no-creds --preserve-digests)
if [ "$INSECURE" = true ]; then
  skopeo_args+=(--src-tls-verify=false)
fi
mkdir -p "$ARCHIVE_DIR"
for image in $images; do
  digest=${candidate[$image]}
  archive="$ARCHIVE_DIR/$image.oci.tar"
  rm -f "$archive"
  echo "Copying $REGISTRY_HOST/$REPOSITORY/$image@$digest"
  if ! skopeo copy "${skopeo_args[@]}" "docker://$REGISTRY_HOST/$REPOSITORY/$image@$digest" "oci-archive:$archive"; then
    echo "::error::Could not copy $image@$digest"
    exit 1
  fi
  # After the copy: the manifest in the archive is what a push sends; it must
  # be the candidate's, byte for byte.
  if ! copied=$(skopeo inspect --raw "oci-archive:$archive" | sha256sum | cut -d' ' -f1) ||
    [ "sha256:$copied" != "$digest" ]; then
    echo "::error::The copied $image holds manifest sha256:$copied, not the candidate digest $digest"
    exit 1
  fi
done

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  {
    for image in $images; do
      echo "$image-digest=${candidate[$image]}"
      echo "$image-id=${config_digest[$image]}"
    done
    echo "release-commit-checked=$release_commit_checked"
  } >> "$GITHUB_OUTPUT"
fi
echo "Copied both candidate images unchanged; release PR merge commit checked: $release_commit_checked"
