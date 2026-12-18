#!/usr/bin/env bash
# Admission regression on two explicitly selected disposable clusters:
# the standalone installer and the full-profile control. Server dry runs
# create no objects. Install the corresponding CRD in each cluster first.
set -euo pipefail
if [[ $# != 4 || -z $1 || -z $2 || -z $3 || -z $4 || $1 == "$3" ]]; then
  echo "usage: bash hack/check-standalone-admission.sh STANDALONE_CONTEXT STANDALONE_NAMESPACE FULL_CONTEXT FULL_NAMESPACE (distinct contexts)" >&2
  exit 2
fi
context=$1
namespace=$2
full_context=$3
full_namespace=$4
kubectl --context "$context" --namespace "$namespace" create --dry-run=server -f - <<'YAML'
apiVersion: database.cubrid.io/v1alpha1
kind: CubridCluster
metadata:
  generateName: standalone-admission-
spec:
  version: "11.4"
  databases:
  - name: appdb
  topology:
    promotableMembers: 1
    readReplicas: 0
  highAvailability:
    enabled: false
  storage:
    data:
      size: 1Gi
YAML
# Both servers must see exactly the same HA specification. The full-profile
# positive control prevents an invalid base-schema manifest from satisfying
# the negative case just because the new CEL rule also rejects it.
ha_manifest=$(cat <<'YAML'
apiVersion: database.cubrid.io/v1alpha1
kind: CubridCluster
metadata:
  generateName: ha-admission-
spec:
  version: "11.4"
  databases:
  - name: appdb
  topology:
    promotableMembers: 3
    readReplicas: 0
  highAvailability:
    enabled: true
  storage:
    data:
      size: 1Gi
  objectStorage:
    endpoint: object-store.example.invalid:9000
    bucket: test-bucket
    credentialsSecretRef:
      name: test-object-store
YAML
)
printf '%s\n' "$ha_manifest" | kubectl --context "$full_context" --namespace "$full_namespace" create --dry-run=server -f -
if output=$(printf '%s\n' "$ha_manifest" | kubectl --context "$context" --namespace "$namespace" create --dry-run=server -f - 2>&1); then
  echo "HA was admitted by the standalone profile" >&2
  exit 1
fi
if [[ $output != *"the standalone release profile requires HA disabled and exactly one member"* ]]; then
  printf 'HA was not rejected for the profile rule: %s\n' "$output" >&2
  exit 1
fi
echo "Standalone admitted; identical HA request admitted by full profile and rejected by standalone profile rule."
