#!/usr/bin/env bash
# Ties the release candidate's digests to the run of
# .github/workflows/dev-images.yml that pushed them (#126, #124). A main-<SHA>
# tag on GHCR proves only that some workflow with packages: write pushed an
# image labelled with SHA; this script requires the digests to be those that
# the development images workflow on main recorded for SHA:
#
#   - exactly one completed, successful run of .github/workflows/dev-images.yml
#     in REPOSITORY, on the branch main, for head commit SHA, started by a push
#     or a manual dispatch (a run dispatched from another branch runs that
#     branch's copy of the workflow and does not count), that holds an
#     unexpired artifact named dev-image-digests-<SHA>. Only such runs count:
#     a dispatch from main with -f sha=<another commit> while SHA is main's
#     head also has head commit SHA, but records the other commit, so it holds
#     no artifact of that name and does not count. A run whose artifacts
#     cannot be listed stops the check;
#   - that run's artifact dev-image-digests-<SHA> holds exactly one file,
#     digests.json, whose commit is SHA and whose manager and
#     instance-manager digests are MANAGER_DIGEST and INSTANCE_MANAGER_DIGEST
#     (its workload-client digest must be a sha256 digest; no release uses it).
#
# Run by publish.yml's release-commit job and by the release dry run in
# promote mode, each with a token that has only actions: read (and
# contents: read for its own checkout). It writes run-id to GITHUB_OUTPUT when
# that is set. Nothing is written anywhere else.
#
# Environment:
#   REPOSITORY               e.g. cubrid-lab/cubrid-kubernetes-operator
#   SHA                      full 40-character commit SHA of the candidate
#   MANAGER_DIGEST           candidate manager digest, sha256:<64 hex>
#   INSTANCE_MANAGER_DIGEST  candidate Instance Manager digest
#   GH_TOKEN                 read by gh
# Exit codes: 0 verified, 1 refused, 2 invalid input. Invalid input is not
# echoed.
set -euo pipefail

REPOSITORY=${REPOSITORY:-}
SHA=${SHA:-}
MANAGER_DIGEST=${MANAGER_DIGEST:-}
INSTANCE_MANAGER_DIGEST=${INSTANCE_MANAGER_DIGEST:-}
workflow_path=.github/workflows/dev-images.yml

if ! [[ $REPOSITORY =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]]; then
  echo "::error::REPOSITORY is not owner/name"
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
for tool in gh jq; do
  command -v "$tool" > /dev/null || {
    echo "::error::$tool is required"
    exit 2
  }
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if ! gh api "repos/$REPOSITORY/actions/workflows/dev-images.yml/runs?head_sha=$SHA&branch=main&status=success&per_page=100" \
  > "$work/runs.json" 2> "$work/err"; then
  echo "::error::Could not list the dev-images.yml runs of $SHA: $(head -c 300 "$work/err" | tr -d '\r\n')"
  exit 1
fi
# The query filters are only a first cut: every field is checked again here.
# All runs must be on this one page; total_count says how many there are.
if ! runs=$(jq -ec --arg sha "$SHA" --arg repo "$REPOSITORY" --arg path "$workflow_path" '
  if (.total_count | type) != "number" or (.workflow_runs | type) != "array"
     or .total_count != (.workflow_runs | length) then error("not one complete page") else . end
  | [.workflow_runs[]
   | select(.head_sha == $sha and .head_branch == "main" and .path == $path
       and .status == "completed" and .conclusion == "success"
       and (.event == "push" or .event == "workflow_dispatch")
       and .repository.full_name == $repo and .head_repository.full_name == $repo)
   | .id]' "$work/runs.json" 2> /dev/null); then
  echo "::error::The list of dev-images.yml runs of $SHA could not be read"
  exit 1
fi
name="dev-image-digests-$SHA"
qualifying=()
while read -r id; do
  if ! [[ $id =~ ^[1-9][0-9]{0,19}$ ]]; then
    echo "::error::A dev-images.yml run of $SHA has no usable run ID"
    exit 1
  fi
  if ! gh api "repos/$REPOSITORY/actions/runs/$id/artifacts?name=$name&per_page=100" \
    > "$work/artifacts.json" 2> "$work/err"; then
    echo "::error::Could not list the artifacts of dev-images.yml run $id: $(head -c 300 "$work/err" | tr -d '\r\n')"
    exit 1
  fi
  if ! n=$(jq -e --arg name "$name" '
    if (.total_count | type) != "number" or (.artifacts | type) != "array"
       or .total_count != (.artifacts | length) then error("not one complete page") else . end
    | [.artifacts[] | select(.name == $name and .expired == false)] | length' "$work/artifacts.json" 2> /dev/null); then
    echo "::error::The artifacts of dev-images.yml run $id could not be read"
    exit 1
  fi
  if [ "$n" = 1 ]; then
    qualifying+=("$id")
  elif [ "$n" != 0 ]; then
    echo "::error::dev-images.yml run $id holds $n artifacts named $name, not one"
    exit 1
  fi
done < <(jq -r '.[] | tostring' <<< "$runs")
if [ "${#qualifying[@]}" != 1 ]; then
  echo "::error::Found ${#qualifying[@]} successful dev-images.yml runs on main that recorded $SHA, not exactly one; the candidate digests must come from that run"
  exit 1
fi
run_id=${qualifying[0]}

mkdir "$work/artifact"
if ! gh run download "$run_id" --repo "$REPOSITORY" --name "$name" --dir "$work/artifact" > /dev/null 2> "$work/err"; then
  echo "::error::Could not download the artifact $name of dev-images.yml run $run_id: $(head -c 300 "$work/err" | tr -d '\r\n')"
  exit 1
fi
files=$(find "$work/artifact" -mindepth 1 -printf '%P\n' | sort)
if [ "$files" != digests.json ] || [ -L "$work/artifact/digests.json" ] || [ ! -f "$work/artifact/digests.json" ]; then
  echo "::error::The artifact $name of dev-images.yml run $run_id does not hold exactly one file, digests.json"
  exit 1
fi
# Slurp the stream: jq -e alone judges only the last value, so an earlier wrong
# record or a repeated record would pass. Exactly one object is a valid record.
if ! jq -es --arg sha "$SHA" --arg m "$MANAGER_DIGEST" --arg i "$INSTANCE_MANAGER_DIGEST" '
  length == 1 and (.[0] |
    type == "object"
    and (keys == ["commit", "instance-manager", "manager", "workload-client"])
    and .commit == $sha and .manager == $m and .["instance-manager"] == $i
    and (.["workload-client"] | type == "string" and test("^sha256:[0-9a-f]{64}$")))' \
  "$work/artifact/digests.json" > /dev/null 2>&1; then
  echo "::error::The digests that dev-images.yml run $run_id recorded for $SHA are not the candidate digests; take them from that run"
  exit 1
fi

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  echo "run-id=$run_id" >> "$GITHUB_OUTPUT"
fi
echo "dev-images.yml run $run_id on main pushed the candidate digests for $SHA"
