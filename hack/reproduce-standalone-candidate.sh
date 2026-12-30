#!/usr/bin/env bash
# Runs the steps of docs/testing/v0.1-reproduction-kit.md against the pinned
# standalone release candidate on a throwaway Kind cluster (#127), and writes
# a report and the raw output of every step.
#
# The Operator under test is the candidate: its installer is rendered from a
# separate checkout of the candidate commit and refused unless it has the
# pinned SHA-256, and the Pods must run the pinned image digests. The samples
# and the Broker client Pod are taken from this checkout's documentation.
#
# A run is evidence for a maintainer to review. It approves nothing.
#
# Usage: hack/reproduce-standalone-candidate.sh
#   CANDIDATE_DIR           checkout of CANDIDATE_SHA (required)
#   CANDIDATE_SHA           full commit SHA (required)
#   MANAGER_IMAGE           manager reference pinned by digest (required)
#   INSTANCE_MANAGER_IMAGE  Instance Manager reference pinned by digest (required)
#   INSTALLER_SHA256        SHA-256 of the standalone install.yaml (required)
#   OBJECT_STORE_IMAGE      SeaweedFS image for the throwaway store (required)
#   EVIDENCE_DIR            new directory for the report and logs (required)
#   TIME_BUDGET             seconds for all steps together (default 3600)
#   QUALIFICATION           1: #126 workload/auth/security; 2: #126 bounded refusal checks
#
# Under GitHub Actions it sets the step output `evidence=cleared` once the
# evidence is complete and was searched for the store credentials; only then
# may the evidence be shown or uploaded.
#
# Exit status: 0 only when every step passed. A step that could not start for
# lack of the client image or package index is `blocked`; the steps after a
# step that did not pass are `not_run`. Neither counts as a pass.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
SELF=$ROOT/hack/reproduce-standalone-candidate.sh
SYSTEM_NS=cubrid-kubernetes-operator-system
MANAGER=cubrid-kubernetes-operator-controller-manager
STORE_NS=object-store
STORE_SECRET=object-store-keys
BUCKET=cubrid-backups
PREFIX=reproduction/standalone
NS=reproduction
CLUSTER=source
RESTORED=restored
BACKUP=backup-1
DB=appdb
BLOCKED=3

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

blocked() {
  echo "BLOCKED: $*" >&2
  exit "$BLOCKED"
}

# fact NAME VALUE records an observation for the report.
fact() {
  printf '%s\t%s\n' "$1" "$2" | tee -a "$EVIDENCE_DIR/facts.tsv"
}

show() {
  printf '+ %s\n' "$*" >&2
  "$@"
}

expect() { # expect WHAT WANT GOT
  [ "$2" = "$3" ] || fail "$1: want '$2', got '$3'"
  echo "ok: $1 is '$3'"
}

jsonpath() { # jsonpath KIND/NAME PATH
  kubectl -n "$NS" get "$1" -o "jsonpath=$2"
}

# csql over TCP on a member, never over the local socket (#238). -199 and -111
# mean an unknown outcome even when rows were printed, so they fail the step.
sql() { # sql POD STATEMENT
  local out rc=0
  echo "sql on $1: $2" >&2
  # shellcheck disable=SC2016 # expanded in the container
  out=$(kubectl -n "$NS" exec "$1" -c cubrid -- bash -c \
    'export PATH="$CUBRID/bin:$PATH"; exec csql -u dba -c "$2" "$1@$(hostname)"' \
    _ "$DB" "$2" 2>&1) || rc=$?
  printf '%s\n' "$out"
  if grep -Eq -- '(^|[^0-9])-(199|111)([^0-9]|$)' <<<"$out"; then
    fail "csql printed -199 or -111; the outcome of the statement is unknown (#238)"
  fi
  [ "$rc" -eq 0 ] || fail "csql exited $rc"
  if grep -Eq '^(ERROR|In line .* ERROR)' <<<"$out"; then
    fail "csql reported an error"
  fi
}

# A direct write must not bypass a write quarantine.
write_sql() { # write_sql CLUSTER STATEMENT
  local quarantine
  quarantine=$(jsonpath "cubridcluster/$1" '{.status.writeQuarantine}') ||
    fail "the write quarantine of $1 could not be read; nothing was written"
  [ -z "$quarantine" ] || fail "a write quarantine is set on $1; nothing was written"
  sql "$1-0" "$2"
}

# The rows of a two-column table as "id|'note'", one per line, in id order.
expect_rows() { # expect_rows POD TABLE WANT
  local out got
  out=$(sql "$1" "SELECT id, note FROM $2 ORDER BY id;") || {
    printf '%s\n' "$out"
    exit 1
  }
  printf '%s\n' "$out"
  got=$(sed -nE "s/^[[:space:]]*([0-9]+)[[:space:]]+('.*')[[:space:]]*\$/\1|\2/p" <<<"$out")
  expect "rows of $2 on $1" "$3" "$got"
}

wait_cluster_ready() { # wait_cluster_ready CLUSTER TIMEOUT
  show kubectl -n "$NS" wait "cubridcluster/$1" --for=condition=Ready --timeout="$2"
  show kubectl -n "$NS" wait "cubridcluster/$1" --for=condition=BrokerReady --timeout=5m
  show kubectl -n "$NS" wait "cubridcluster/$1" --for=condition=RoutingReady --timeout=5m
  jsonpath "cubridcluster/$1" \
    '{range .status.conditions[*]}{.type}{"\t"}{.status}{"\t"}{.reason}{"\n"}{end}'
}

# The observed imageID, not .image, which can be a local image ID.
expect_image_digest() { # expect_image_digest WHAT REFERENCE IMAGE_ID
  local want=${2##*@}
  fact "$1 imageID" "$3"
  [ "${3##*@}" = "$want" ] || fail "$1 runs '$3', not the pinned digest $want"
}

# ---- Steps, numbered as in the reproduction kit ----

step_1_preflight() {
  show kubectl config current-context
  show kubectl cluster-info
  show kubectl version
  show kubectl get nodes -o wide -L kubernetes.io/arch
  show kubectl get storageclass
  local crds
  crds=$(kubectl get crd -o name)
  if grep -q 'cubrid\.io$' <<<"$crds"; then
    fail "the cluster already has CUBRID resource types; use a fresh cluster"
  fi
  fact "CubridCluster objects before install" "none (the resource type does not exist)"
  fact "Kubernetes" "$(kubectl get nodes -o jsonpath='{range .items[*]}{.status.nodeInfo.kubeletVersion} {.metadata.labels.kubernetes\.io/arch}; {end}')"
  fact "StorageClass" "$(kubectl get storageclass -o jsonpath='{range .items[*]}{.metadata.name} ({.provisioner}); {end}')"
}

step_2_source() {
  expect "candidate checkout" "$CANDIDATE_SHA" "$(git -C "$CANDIDATE_DIR" rev-parse HEAD)"
  expect "tracked changes in the candidate checkout" "" \
    "$(git -C "$CANDIDATE_DIR" status --porcelain --untracked-files=no)"
  fact "Procedure revision" "$(git -C "$ROOT" rev-parse HEAD)"
}

step_3_install() {
  local got args image_id bad
  (cd "$CANDIDATE_DIR" && show go version &&
    show make build-installer INSTALL_PROFILE=standalone \
      IMG="$MANAGER_IMAGE" IM_IMG="$INSTANCE_MANAGER_IMAGE")
  got=$(sha256sum "$CANDIDATE_DIR/dist/install.yaml" | cut -d' ' -f1)
  fact "install.yaml SHA-256" "$got"
  expect "install.yaml SHA-256" "$INSTALLER_SHA256" "$got"
  expect "tracked files changed by make" "" \
    "$(git -C "$CANDIDATE_DIR" status --porcelain --untracked-files=no)"
  show kubectl apply -f "$CANDIDATE_DIR/dist/install.yaml"
  show kubectl get crd cubridclusters.database.cubrid.io cubridbackups.database.cubrid.io
  show kubectl wait crd/cubridclusters.database.cubrid.io crd/cubridbackups.database.cubrid.io \
    --for=condition=Established --timeout=1m
  show kubectl -n "$SYSTEM_NS" rollout status "deployment/$MANAGER" --timeout=10m
  show kubectl -n "$SYSTEM_NS" get deployment "$MANAGER"
  args=$(kubectl -n "$SYSTEM_NS" get deployment "$MANAGER" -o jsonpath='{.spec.template.spec.containers[*].args}')
  echo "$args"
  grep -Fq -- "--instance-manager-image=$INSTANCE_MANAGER_IMAGE" <<<"$args" ||
    fail "the manager is not configured with the pinned Instance Manager image"
  image_id=$(kubectl -n "$SYSTEM_NS" get pods -l control-plane=controller-manager \
    -o jsonpath='{.items[0].status.containerStatuses[?(@.name=="manager")].imageID}')
  expect_image_digest "Manager" "$MANAGER_IMAGE" "$image_id"

  # The standalone installer must refuse any other topology, and for that
  # reason rather than for some unrelated defect of the manifest.
  bad=$(kubectl patch --local -f "$ROOT/config/samples/database_v1alpha1_cubridcluster.yaml" \
    --type=merge -o json -p '{"spec":{"topology":{"promotableMembers":3}}}')
  if got=$(kubectl create --dry-run=server -f - <<<"$bad" 2>&1); then
    fail "a cluster with three members was admitted"
  fi
  echo "$got"
  grep -Fq 'standalone release profile requires' <<<"$got" ||
    fail "a cluster with three members was refused, but not by the standalone profile"
}

# PR evidence only. The procedure checkout is a synthetic merge and contains
# the candidate and logs. Build the smoke command from the clean PR head so
# Go's VCS stamp identifies the tool independently of the installed product.
step_installed_smoke() (
  local work revision context uid record
  revision=$(jq -er '.pull_request.head.sha | select(test("^[0-9a-f]{40}$"))' "$GITHUB_EVENT_PATH")
  fact "Smoke tool revision" "$revision"
  work=$(mktemp -d)
  trap 'rm -rf -- "$work"' EXIT
  git init -q "$work/src"
  git -C "$work/src" fetch --no-tags --depth=1 "$(git -C "$ROOT" remote get-url origin)" "$revision"
  git -C "$work/src" checkout -q --detach "$revision"
  (
    cd "$work/src"
    go build -mod=readonly -buildvcs=true -o "$work/smoke" ./test/installed/cmd/smoke
    go test -mod=readonly -count=1 -v ./test/installed -run '^(TestSmoke|TestPinnedImageReferences)'
  )

  context=$(kubectl config current-context)
  expect "smoke context" "kind-$KIND_CLUSTER" "$context"
  uid=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
  # Keep the kubeconfig and binary out of the uploaded evidence.
  "$work/smoke" -level kind -namespace-mode fresh \
    -kubeconfig "$HOME/.kube/config" -context "$context" -cluster-uid "$uid" \
    -namespace cubrid-lab-reproduction-smoke -storage-class standard \
    -operator-namespace "$SYSTEM_NS" -operator-deployment "$MANAGER" \
    -operator-image "$MANAGER_IMAGE" -instance-manager-image "$INSTANCE_MANAGER_IMAGE" \
    -commit "$CANDIDATE_SHA" -evidence-dir "$EVIDENCE_DIR/installed"

  record="$EVIDENCE_DIR/installed/LAB00/record.json"
  jq -e --arg tool "$revision" --arg product "$CANDIDATE_SHA" --arg uid "$uid" '
    .harnessBuild.revision == $tool and .harnessBuild.modified == "false" and
    .selectedCommit == $product and .kubernetesClusterUID == $uid and
    .namespaceMode == "fresh" and .cleanup == "complete" and
    (.sql | length > 0) and all(.sql[]; .error == null)
  ' "$record" >/dev/null || fail "smoke provenance, SQL or cleanup evidence is incomplete"
  expect_image_digest "Smoke manager" "$MANAGER_IMAGE" "$(jq -er '.operator.pods[0].imageID' "$record")"
  expect_image_digest "Smoke database" "$INSTANCE_MANAGER_IMAGE" "$(jq -er '.database.imageID' "$record")"
  fact "Installed SQL and cleanup" "passed on Kind (fresh namespace)"
)

step_4_namespace_and_store() {
  local config
  : "${OBJECT_STORE_ACCESS_KEY:?}" "${OBJECT_STORE_SECRET_KEY:?}"
  config=$(printf '{"identities":[{"name":"reproduction","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","List","Tagging","Write"]}]}' \
    "$OBJECT_STORE_ACCESS_KEY" "$OBJECT_STORE_SECRET_KEY")
  show kubectl create namespace "$STORE_NS"
  # Not through show: the arguments hold the credentials.
  kubectl -n "$STORE_NS" create secret generic seaweedfs-s3 --from-file=s3.json=<(printf '%s' "$config")
  kubectl -n "$STORE_NS" apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: seaweedfs
  labels: {app: seaweedfs}
spec:
  containers:
    - name: seaweedfs
      image: $OBJECT_STORE_IMAGE
      args: ["server", "-dir=/data", "-ip.bind=0.0.0.0", "-s3", "-s3.config=/etc/seaweedfs-s3/s3.json"]
      ports: [{containerPort: 8333}]
      readinessProbe: {tcpSocket: {port: 8333}, periodSeconds: 2}
      volumeMounts:
        - {name: data, mountPath: /data}
        - {name: config, mountPath: /etc/seaweedfs-s3, readOnly: true}
  volumes:
    - {name: data, emptyDir: {}}
    - {name: config, secret: {secretName: seaweedfs-s3}}
---
apiVersion: v1
kind: Service
metadata:
  name: seaweedfs
spec:
  selector: {app: seaweedfs}
  ports: [{port: 8333}]
YAML
  if ! show kubectl -n "$STORE_NS" wait pod/seaweedfs --for=condition=Ready --timeout=5m; then
    kubectl -n "$STORE_NS" describe pod seaweedfs
    blocked "the throwaway object store did not start"
  fi
  fact "Object store" "SeaweedFS over plain HTTP, $(kubectl -n "$STORE_NS" get pod seaweedfs -o jsonpath='{.status.containerStatuses[0].imageID}')"
  local attempt
  for attempt in $(seq 30); do
    store_shell "s3.bucket.create -name $BUCKET" || true
    if grep -q "$BUCKET" <<<"$(store_shell "s3.bucket.list")"; then break; fi
    [ "$attempt" -lt 30 ] || blocked "the bucket could not be created"
    sleep 2
  done

  show kubectl create namespace "$NS"
  kubectl -n "$NS" create secret generic "$STORE_SECRET" \
    --from-literal=accessKey="$OBJECT_STORE_ACCESS_KEY" \
    --from-literal=secretKey="$OBJECT_STORE_SECRET_KEY"
}

store_shell() {
  kubectl -n "$STORE_NS" exec -i seaweedfs -- weed shell <<<"$1" 2>&1
}

# The standalone sample with a name, an object store and further spec fields.
cluster_manifest() { # cluster_manifest NAME EXTRA_SPEC_JSON
  local patch
  patch=$(jq -cn --arg name "$1" --arg endpoint "seaweedfs.$STORE_NS.svc:8333" \
    --arg secret "$STORE_SECRET" --argjson extra "$2" \
    '{metadata: {name: $name}, spec: ({objectStorage: {endpoint: $endpoint, insecure: true,
      credentialsSecretRef: {name: $secret}}} * $extra)}')
  kubectl patch --local -f "$ROOT/config/samples/database_v1alpha1_cubridcluster.yaml" \
    --type=merge -p "$patch" -o yaml
}

step_5_create_cluster() {
  local start=$SECONDS
  cluster_manifest "$CLUSTER" '{"storage":{"retentionPolicy":"Retain"}}' | tee "$EVIDENCE_DIR/source-cluster.yaml"
  show kubectl -n "$NS" apply -f "$EVIDENCE_DIR/source-cluster.yaml"
  wait_cluster_ready "$CLUSTER" 10m
  fact "Source cluster ready after" "$((SECONDS - start)) s"
  expect "role of the standalone member" unknown \
    "$(jsonpath "cubridcluster/$CLUSTER" '{.status.instances[0].role}')"
  expect_image_digest "Instance Manager on $CLUSTER-0" "$INSTANCE_MANAGER_IMAGE" \
    "$(jsonpath "pod/$CLUSTER-0" '{.status.containerStatuses[?(@.name=="cubrid")].imageID}')"
  jsonpath "pvc/data-$CLUSTER-0" '{.metadata.uid}' >"$EVIDENCE_DIR/claim-uid"
  [ -s "$EVIDENCE_DIR/claim-uid" ] || fail "the data claim has no UID"
}

step_6_sql() {
  write_sql "$CLUSTER" "CREATE TABLE install_check (id INT PRIMARY KEY, note VARCHAR(40));"
  write_sql "$CLUSTER" "INSERT INTO install_check VALUES (1, 'installed');"
  expect_rows "$CLUSTER-0" install_check "1|'installed'"
}

step_7_broker_check() {
  local pod=$EVIDENCE_DIR/broker-client.yaml phase line log=$EVIDENCE_DIR/broker-client.log last=0 now
  # The manifest of the operations guide, so that the guide itself is checked.
  awk '/^```yaml$/ {block = ""; inside = 1; next}
       /^```$/ {if (inside && block ~ /name: broker-client/) {printf "%s", block; exit} inside = 0; next}
       inside {block = block $0 "\n"}' "$ROOT/docs/operations/README.md" |
    sed -e "s/<cluster-namespace>/$NS/g; s/<cluster>/$CLUSTER/g; s/<database>/$DB/g" >"$pod"
  [ -s "$pod" ] || fail "the operations guide has no broker-client manifest"
  show kubectl -n "$NS" apply -f "$pod"
  phase=
  for _ in $(seq 150); do
    phase=$(jsonpath pod/broker-client '{.status.phase}')
    case $phase in Succeeded | Failed) break ;; esac
    sleep 4
  done
  kubectl -n "$NS" logs broker-client 2>&1 | tee "$log" || true
  fact "Broker client image" "$(jsonpath pod/broker-client '{.status.containerStatuses[0].imageID}')"
  if [ "$phase" != Succeeded ]; then
    kubectl -n "$NS" describe pod broker-client
    if [ "$phase" = Pending ] || grep -Eq 'No matching distribution|Could not fetch URL|Failed to establish a new connection' "$log"; then
      blocked "the client image or its package could not be downloaded"
    fi
    fail "the Broker client ended in phase '$phase'"
  fi
  for line in 'write through -rw committed' "read through -ro: .*\\(1, 'through-rw'\\)" \
    'write through -ro refused:.*-581' 'BROKER-CHECK-OK'; do
    now=$(grep -nE -m1 -- "$line" "$log" | cut -d: -f1) || true
    [ -n "$now" ] || fail "the client log has no line '$line'"
    [ "$now" -gt "$last" ] || fail "the client log has '$line' out of order"
    last=$now
  done
  show kubectl -n "$NS" delete pod broker-client
  write_sql "$CLUSTER" "DROP TABLE broker_check;"
}

step_8_replace_pod() {
  local before after='' start=$SECONDS
  before=$(jsonpath "pod/$CLUSTER-0" '{.metadata.uid}')
  show kubectl -n "$NS" delete pod "$CLUSTER-0"
  # The cluster can still say Ready for the Pod that is gone, so wait for the
  # replacement itself.
  while [ $((SECONDS - start)) -lt 600 ]; do
    after=$(jsonpath "pod/$CLUSTER-0" '{.metadata.uid}' 2>/dev/null) || after=
    if [ -n "$after" ] && [ "$after" != "$before" ]; then break; fi
    sleep 1
  done
  if [ -z "$after" ] || [ "$after" = "$before" ]; then fail "no replacement Pod within 10 minutes"; fi
  show kubectl -n "$NS" wait "pod/$CLUSTER-0" --for=condition=Ready --timeout=10m
  fact "Replacement Pod ready after" "$((SECONDS - start)) s"
  fact "Pod UID before and after" "$before, $after"
  wait_cluster_ready "$CLUSTER" 10m
  expect "claim UID after the Pod replacement" "$(cat "$EVIDENCE_DIR/claim-uid")" \
    "$(jsonpath "pvc/data-$CLUSTER-0" '{.metadata.uid}')"
  expect_rows "$CLUSTER-0" install_check "1|'installed'"
}

step_9_backup() {
  local start=$SECONDS phase uri tree
  write_sql "$CLUSTER" "INSERT INTO install_check VALUES (2, 'before backup');"
  kubectl patch --local -f "$ROOT/config/samples/database_v1alpha1_cubridbackup.yaml" --type=merge -o yaml \
    -p "$(jq -cn --arg n "$BACKUP" --arg c "$CLUSTER" --arg d "$DB" --arg b "$BUCKET" --arg p "$PREFIX" \
      '{metadata: {name: $n}, spec: {clusterRef: {name: $c}, database: $d, destination: {objectStorage: {bucket: $b, prefix: $p}}}}')" |
    tee "$EVIDENCE_DIR/backup.yaml"
  show kubectl -n "$NS" apply -f "$EVIDENCE_DIR/backup.yaml"
  while [ $((SECONDS - start)) -lt 900 ]; do
    phase=$(jsonpath "cubridbackup/$BACKUP" '{.status.phase}')
    case $phase in Completed | Failed) break ;; esac
    sleep 2
  done
  kubectl -n "$NS" get cubridbackup "$BACKUP" -o yaml
  expect "backup phase" Completed "$phase"
  expect "backup Ready condition" True \
    "$(jsonpath "cubridbackup/$BACKUP" '{.status.conditions[?(@.type=="Ready")].status}')"
  uri=$(jsonpath "cubridbackup/$BACKUP" '{.status.artifact.uri}')
  case $uri in
    "s3://$BUCKET/$PREFIX/"*/manifest.json) ;;
    *) fail "the artifact URI '$uri' is not a manifest under s3://$BUCKET/$PREFIX/" ;;
  esac
  expect "backup target" "$CLUSTER-0" "$(jsonpath "cubridbackup/$BACKUP" '{.status.targetInstance}')"
  expect "backup target role" unknown "$(jsonpath "cubridbackup/$BACKUP" '{.status.targetRole}')"
  fact "Backup URI" "$uri"
  fact "Backup manifest digest" "$(jsonpath "cubridbackup/$BACKUP" '{.status.artifact.manifestDigest}')"
  fact "Backup size in bytes" "$(jsonpath "cubridbackup/$BACKUP" '{.status.artifact.sizeBytes}')"
  fact "Backup completed after" "$((SECONDS - start)) s"
  [ -n "$(jsonpath "cubridbackup/$BACKUP" '{.status.artifact.manifestDigest}')" ] || fail "no manifest digest"
  [ "$(jsonpath "cubridbackup/$BACKUP" '{.status.artifact.sizeBytes}')" -gt 0 ] || fail "no backup size"
  tree=$(store_shell "fs.tree /buckets/$BUCKET")
  printf '%s\n' "$tree"
  grep -q 'manifest\.json' <<<"$tree" || fail "the store does not list the manifest"
  printf '%s' "$uri" >"$EVIDENCE_DIR/manifest-uri"
}

step_10_restore() {
  local start=$SECONDS uri phase last='' note
  uri=$(cat "$EVIDENCE_DIR/manifest-uri")
  # Delete here and Retain on the source cover both retention policies.
  cluster_manifest "$RESTORED" "$(jq -cn --arg uri "$uri" \
    '{bootstrap: {recovery: {manifestUri: $uri}}, storage: {retentionPolicy: "Delete"}}')" |
    tee "$EVIDENCE_DIR/restored-cluster.yaml"
  show kubectl -n "$NS" apply -f "$EVIDENCE_DIR/restored-cluster.yaml"
  while [ $((SECONDS - start)) -lt 1200 ]; do
    phase=$(jsonpath "cubridcluster/$RESTORED" '{.status.bootstrap.phase}')
    if [ "$phase" != "$last" ]; then
      echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) bootstrap phase: ${phase:-none}"
      last=$phase
    fi
    case $phase in Complete | Failed) break ;; esac
    sleep 1
  done
  kubectl -n "$NS" get cubridcluster "$RESTORED" -o yaml
  expect "bootstrap phase" Complete "$phase"
  wait_cluster_ready "$RESTORED" 10m
  fact "Restored cluster ready after" "$((SECONDS - start)) s"
  expect "bootstrap mode" Recovery "$(jsonpath "cubridcluster/$RESTORED" '{.status.bootstrap.mode}')"
  expect "bootstrap manifest" "$uri" "$(jsonpath "cubridcluster/$RESTORED" '{.status.bootstrap.manifestUri}')"
  expect "BootstrapReady" True \
    "$(jsonpath "cubridcluster/$RESTORED" '{.status.conditions[?(@.type=="BootstrapReady")].status}')"
  expect_rows "$RESTORED-0" install_check "1|'installed'"$'\n'"2|'before backup'"
  note=after-restore-$(date -u +%Y%m%dT%H%M%SZ)
  write_sql "$RESTORED" "CREATE TABLE restore_check (id INT PRIMARY KEY, note VARCHAR(40));"
  write_sql "$RESTORED" "INSERT INTO restore_check VALUES (1, '$note');"
  expect_rows "$RESTORED-0" restore_check "1|'$note'"
  expect_rows "$CLUSTER-0" install_check "1|'installed'"$'\n'"2|'before backup'"
}

step_11_teardown() {
  local uid crds
  uid=$(cat "$EVIDENCE_DIR/claim-uid")
  show kubectl get cubridclusters,cubridbackups -A
  show kubectl -n "$NS" get pvc -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,VOLUME:.spec.volumeName
  show kubectl -n "$NS" delete cubridcluster "$CLUSTER" "$RESTORED" --wait=true --timeout=5m
  # The control plane deletes the claim once the StatefulSet and Pod are gone.
  show kubectl -n "$NS" wait "pvc/data-$RESTORED-0" --for=delete --timeout=5m
  show kubectl -n "$NS" wait "pod/$CLUSTER-0" --for=delete --timeout=5m
  expect "claim kept by the Retain policy" "$uid" "$(jsonpath "pvc/data-$CLUSTER-0" '{.metadata.uid}')"
  fact "Retention" "Retain kept data-$CLUSTER-0; Delete removed data-$RESTORED-0"
  show kubectl delete -f "$CANDIDATE_DIR/dist/install.yaml" --timeout=5m
  crds=$(kubectl get crd -o name)
  if grep 'cubrid\.io$' <<<"$crds"; then fail "CUBRID resource types are left after the uninstall"; fi
  expect "claim after the uninstall" "$uid" "$(jsonpath "pvc/data-$CLUSTER-0" '{.metadata.uid}')"
  printf '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"%s"}}' "$uid" |
    kubectl delete --raw "/api/v1/namespaces/$NS/persistentvolumeclaims/data-$CLUSTER-0" -f -
  show kubectl -n "$NS" wait "pvc/data-$CLUSTER-0" --for=delete --timeout=5m
  store_shell "fs.tree /buckets/$BUCKET" | grep 'manifest\.json' ||
    fail "the backup is gone from the store after the uninstall"
  show kubectl delete namespace "$NS" --wait=true --timeout=5m
}

QUALIFICATION=${QUALIFICATION:-0}
case "$QUALIFICATION" in 0|1|2) ;; *) fail 'QUALIFICATION must be 0, 1 or 2';; esac
STEPS=(step_1_preflight step_2_source step_3_install)
if [ "$QUALIFICATION" = 1 ]; then
  # shellcheck source=hack/standalone-qualification.sh
  source "$ROOT/hack/standalone-qualification.sh"
  STEPS+=(step_4_namespace_and_store step_qual_prepare step_qual_workload
    step_qual_auth_network step_qual_backup_restore step_qual_evidence_cleanup step_qual_image_security)
elif [ "$QUALIFICATION" = 2 ]; then
  # shellcheck source=hack/standalone-qualification.sh
  source "$ROOT/hack/standalone-qualification.sh"
  # shellcheck source=hack/standalone-qualification-refusals.sh
  source "$ROOT/hack/standalone-qualification-refusals.sh"
  STEPS+=(step_4_namespace_and_store step_neg_prepare step_neg_backup
    step_neg_restore step_neg_occupied_rebuild step_neg_cleanup)
else
  if [ "${GITHUB_EVENT_NAME:-}" = pull_request ]; then
    STEPS+=(step_installed_smoke)
  fi
  STEPS+=(step_4_namespace_and_store
    step_5_create_cluster step_6_sql step_7_broker_check step_8_replace_pod
    step_9_backup step_10_restore step_11_teardown)
fi

for name in CANDIDATE_DIR CANDIDATE_SHA MANAGER_IMAGE INSTANCE_MANAGER_IMAGE \
  INSTALLER_SHA256 OBJECT_STORE_IMAGE EVIDENCE_DIR; do
  [ -n "${!name:-}" ] || {
    echo "set $name" >&2
    exit 2
  }
done
for name in MANAGER_IMAGE INSTANCE_MANAGER_IMAGE; do
  [[ ${!name} =~ @sha256:[0-9a-f]{64}$ ]] || {
    echo "$name must be pinned by digest" >&2
    exit 2
  }
done

# Each step runs as a process of its own, so that errexit holds inside it.
if [ "${1:-}" = --step ]; then
  "$2"
  exit
fi

# The steps install and delete cluster-wide objects.
context=$(kubectl config current-context)
case $context in
  kind-*) ;;
  *)
    echo "refusing to run on context '$context': only a throwaway Kind cluster is accepted" >&2
    exit 2
    ;;
esac

CANDIDATE_DIR=$(cd "$CANDIDATE_DIR" && pwd)
mkdir "$EVIDENCE_DIR"
EVIDENCE_DIR=$(cd "$EVIDENCE_DIR" && pwd)
TIME_BUDGET=${TIME_BUDGET:-3600}
[[ $TIME_BUDGET =~ ^[1-9][0-9]*$ ]] || {
  echo "TIME_BUDGET must be a positive number of seconds" >&2
  exit 2
}
OBJECT_STORE_ACCESS_KEY=ak$(openssl rand -hex 16)
OBJECT_STORE_SECRET_KEY=sk$(openssl rand -hex 32)
export CANDIDATE_DIR EVIDENCE_DIR OBJECT_STORE_ACCESS_KEY OBJECT_STORE_SECRET_KEY QUALIFICATION
if [ "$QUALIFICATION" != 0 ]; then
  # This path is never in the uploaded directory. Step output stays private
  # until the raw evidence has been searched for all known credentials.
  QUAL_PRIVATE_DIR=$(mktemp -d)
  chmod 700 "$QUAL_PRIVATE_DIR"
  trap 'rm -rf -- "$QUAL_PRIVATE_DIR"' EXIT
  # The frozen candidate permits at most 31 bytes for the DBA password.
  # 4 ASCII prefix bytes + 26 random hex characters = 30 bytes (104 random bits).
  (umask 077; printf 'Dba-%s' "$(openssl rand -hex 13)" >"$QUAL_PRIVATE_DIR/dba"
    [ "$(wc -c <"$QUAL_PRIVATE_DIR/dba")" -eq 30 ] || fail "invalid generated qualification DBA password length"
    printf '%s\n%s\n%s\n' "$OBJECT_STORE_ACCESS_KEY" "$OBJECT_STORE_SECRET_KEY" "$(cat "$QUAL_PRIVATE_DIR/dba")" >"$QUAL_PRIVATE_DIR/secret-patterns"
    for value in "$OBJECT_STORE_ACCESS_KEY" "$OBJECT_STORE_SECRET_KEY" "$(cat "$QUAL_PRIVATE_DIR/dba")"; do
      printf '%s' "$value" | base64 -w0 >>"$QUAL_PRIVATE_DIR/secret-patterns"
      printf '\n' >>"$QUAL_PRIVATE_DIR/secret-patterns"
    done)
  export QUAL_PRIVATE_DIR
fi
if [ -n "${GITHUB_ACTIONS:-}" ]; then
  echo "::add-mask::$OBJECT_STORE_ACCESS_KEY"
  echo "::add-mask::$OBJECT_STORE_SECRET_KEY"
fi

now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
begin=$(now)
verdict=pass
rows=
for step in "${STEPS[@]}"; do
  started=$(now)
  if [ "$verdict" != pass ]; then
    rows+="| \`$step\` | | | not_run |"$'\n'
    continue
  fi
  echo "== $step ($started)"
  # A step that hangs is ended here, so that the report is still written.
  left=$((TIME_BUDGET - SECONDS))
  [ "$left" -gt 0 ] || left=1
  set +e
  if [ "$QUALIFICATION" != 0 ]; then
    timeout --kill-after=15 "$left" bash "$SELF" --step "$step" >"$EVIDENCE_DIR/$step.log" 2>&1
    status=("$?" 0)
  else
    timeout --kill-after=15 "$left" bash "$SELF" --step "$step" 2>&1 | tee "$EVIDENCE_DIR/$step.log"
    status=("${PIPESTATUS[@]}")
  fi
  set -e
  rc=${status[0]}
  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    echo "FAIL: $step was ended at the time budget of $TIME_BUDGET s" | tee -a "$EVIDENCE_DIR/$step.log"
  fi
  if [ "${status[1]}" -ne 0 ]; then
    echo "FAIL: the log of $step could not be written" >&2
    rc=1
  fi
  case $rc in
    0) result=pass ;;
    "$BLOCKED") result=blocked ;;
    *) result=fail ;;
  esac
  [ "$result" = pass ] || verdict=$result
  echo "== $step: $result"
  rows+="| \`$step\` | $started | $(now) | $result |"$'\n'
done

# Bounded, so that a cluster that does not answer cannot keep the report from
# being written: at most 4 minutes for the diagnostics and 1 for the log.
collect() { timeout --kill-after=5 20 kubectl "$@"; }
if [ "$verdict" != pass ]; then
  {
    collect get pods -A -o wide
    collect get events -A --sort-by=.lastTimestamp
    collect get cubridclusters,cubridbackups -A -o yaml
    for pod in $(collect -n "$NS" get pods -o name | head -n 7); do
      echo "--- $pod"
      collect -n "$NS" logs "$pod" --all-containers --tail=300
    done
  } >"$EVIDENCE_DIR/diagnostics.log" 2>&1 || true
fi
timeout --kill-after=5 55 kubectl -n "$SYSTEM_NS" logs "deployment/$MANAGER" --tail=-1 >"$EVIDENCE_DIR/manager.log" 2>&1 || true

{
  if [ "$QUALIFICATION" = 1 ]; then
    echo "# Candidate qualification evidence (#126): $verdict"
    echo "This run supplements #127 and is not an independent reproduction or a release verdict."
    echo "Coverage: protected 60-minute SQL workload, both Brokers, token and network controls, exact-data fresh restore and exact-image scans. Interrupted upload/restore and occupied/tampered restore are separate outstanding controls; this report is not their evidence."
  elif [ "$QUALIFICATION" = 2 ]; then
    echo "# Candidate refusal evidence (#126): $verdict"
    echo "Coverage: interrupted upload, cut/tampered restore and engine-unstarted checks, occupied-target refusal, standalone rebuild no-op and source-data preservation. No 60-minute repeat, HA/VM claims or release approval."
  else
    echo "# Automated reproduction of the standalone candidate: $verdict"
  fi
  echo
  echo "This run used \`hack/reproduce-standalone-candidate.sh\` on a throwaway Kind cluster."
  echo "It is evidence for a maintainer to review, not a release approval, and no person"
  echo "followed the documents by hand."
  echo
  echo "- Candidate commit: \`$CANDIDATE_SHA\`"
  echo "- Manager image: \`$MANAGER_IMAGE\`"
  echo "- Instance Manager image: \`$INSTANCE_MANAGER_IMAGE\`"
  echo "- Window (UTC): $begin to $(now)"
  if [ -n "${GITHUB_RUN_ID:-}" ]; then
    echo "- Run: $GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID, attempt $GITHUB_RUN_ATTEMPT, started by $GITHUB_EVENT_NAME on $GITHUB_REF_NAME"
  fi
  echo
  echo "| Step of the reproduction kit | Start (UTC) | End (UTC) | Result |"
  echo "|---|---|---|---|"
  printf '%s' "$rows"
  echo
  echo "| Observation | Value |"
  echo "|---|---|"
  if [ -f "$EVIDENCE_DIR/facts.tsv" ]; then
    awk -F'\t' '{printf "| %s | `%s` |\n", $1, $2}' "$EVIDENCE_DIR/facts.tsv"
  fi
} >"$EVIDENCE_DIR/report.md"

# The generated store credentials must not appear in anything that is kept.
# Only grep's "nothing found" clears the evidence; a search that failed does not.
rc=0
if [ "$QUALIFICATION" != 0 ]; then
  # The store config is itself a generated secret (an encoded JSON blob).
  if ! kubectl -n "$STORE_NS" get secret seaweedfs-s3 --ignore-not-found \
      -o jsonpath='{.data.s3\.json}' >"$QUAL_PRIVATE_DIR/store-config-encoded"; then
    rm -rf "$EVIDENCE_DIR"; fail "could not collect store config credential pattern"
  fi
  if [ -s "$QUAL_PRIVATE_DIR/store-config-encoded" ]; then
    cat "$QUAL_PRIVATE_DIR/store-config-encoded" >>"$QUAL_PRIVATE_DIR/secret-patterns"
    printf '\n' >>"$QUAL_PRIVATE_DIR/secret-patterns"
  fi
  # A failed preparation may have created a token before qual_token ran.
  # If the namespace still exists, enumerate its generated tokens privately.
  # Never upload if the secret search itself failed.
  if ! kubectl get namespace "$NS" --ignore-not-found -o name >"$QUAL_PRIVATE_DIR/namespace"; then
    rm -rf "$EVIDENCE_DIR"
    fail "could not collect credential patterns"
  fi
  if [ -s "$QUAL_PRIVATE_DIR/namespace" ]; then
    kubectl -n "$NS" get secrets -o json >"$QUAL_PRIVATE_DIR/secrets.json" || {
      rm -rf "$EVIDENCE_DIR"; fail "could not collect credential patterns";
    }
    jq -er '.items[] | select(.metadata.name|endswith("-im-token")) | .data|to_entries[]|.value | select(length>0)' \
      "$QUAL_PRIVATE_DIR/secrets.json" >"$QUAL_PRIVATE_DIR/encoded-tokens" || {
      # jq -e exits nonzero when there are no tokens, which is fine only if
      # the parsed list contains no matching secret.
      jq -e '[.items[] | select(.metadata.name|endswith("-im-token"))] | length == 0' \
         "$QUAL_PRIVATE_DIR/secrets.json" >/dev/null || { rm -rf "$EVIDENCE_DIR"; fail "token collection failed"; }
    }
    while IFS= read -r token; do
      [ -n "$token" ] || continue
      printf '%s\n' "$token" >>"$QUAL_PRIVATE_DIR/secret-patterns"
      printf '%s' "$token" | base64 --decode >>"$QUAL_PRIVATE_DIR/secret-patterns" || { rm -rf "$EVIDENCE_DIR"; fail "token decode failed"; }
      printf '\n' >>"$QUAL_PRIVATE_DIR/secret-patterns"
    done <"$QUAL_PRIVATE_DIR/encoded-tokens"
  fi
  grep -rqF -f "$QUAL_PRIVATE_DIR/secret-patterns" "$EVIDENCE_DIR" || rc=$?
else
  grep -rqF -e "$OBJECT_STORE_ACCESS_KEY" -e "$OBJECT_STORE_SECRET_KEY" "$EVIDENCE_DIR" || rc=$?
fi
if [ "$rc" -ne 1 ]; then
  rm -rf "$EVIDENCE_DIR"
  echo "FAIL: evidence contained a generated credential or could not be searched, and was deleted" >&2
  exit 1
fi
if [ "$QUALIFICATION" != 0 ]; then
  (cd "$EVIDENCE_DIR" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum) >"$EVIDENCE_DIR/SHA256SUMS"
fi
if [ -n "${GITHUB_OUTPUT:-}" ]; then echo "evidence=cleared" >>"$GITHUB_OUTPUT"; fi

cat "$EVIDENCE_DIR/report.md"
[ "$verdict" = pass ]
