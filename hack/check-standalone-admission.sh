#!/usr/bin/env bash
# Admission regression for an already installed standalone profile on an
# explicitly selected disposable cluster. Server dry runs create no objects.
set -euo pipefail
if [[ $# != 2 || -z $1 || -z $2 ]]; then
  echo "usage: bash hack/check-standalone-admission.sh CONTEXT NAMESPACE" >&2
  exit 2
fi
context=$1
namespace=$2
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
# A valid HA specification in the base schema; reject for the added
# profile rule, not an unrelated permission, schema or connectivity error.
if output=$(kubectl --context "$context" --namespace "$namespace" create --dry-run=server -f - 2>&1 <<'YAML'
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
); then
  echo "HA was admitted by the standalone profile" >&2
  exit 1
fi
if [[ $output != *"the standalone release profile requires HA disabled and exactly one member"* ]]; then
  printf 'HA was not rejected for the profile rule: %s\n' "$output" >&2
  exit 1
fi
echo "Standalone admitted and HA rejected by the profile rule."
