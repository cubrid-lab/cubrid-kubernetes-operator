#!/usr/bin/env bash
# Sourced for the bounded refusal-only #126 attempt. No 60-minute repeat.
NEG_CLIENT=standalone-qualification-refusals.py

# The immutable candidate image has no find(1). Use only its POSIX shell
# builtins, including hidden entries. Do not follow symlinks or treat an
# unreadable/missing directory as empty.
NEG_STAGING_AUDIT='
audit_staging() {
  [ -d "$1" ] && [ ! -L "$1" ] && [ -r "$1" ] && [ -x "$1" ] ||
    { printf "STAGING-UNREADABLE: %s\n" "$1" >&2; return 1; }
  for entry in "$1"/* "$1"/.[!.]* "$1"/..?*; do
    if [ -L "$entry" ]; then
      printf "STAGING-SYMLINK: %s\n" "$entry" >&2
      return 1
    elif [ -d "$entry" ]; then
      audit_staging "$entry" || return 1
    elif [ -e "$entry" ]; then
      printf "STAGING-RESIDUE: %s\n" "$entry" >&2
      return 1
    fi
  done
}
audit_staging "$1" || exit 1
printf "STAGING-EMPTY: %s\n" "$1"
'

neg_proxy() {
  local mode=$1 name="cut-$1"
  jq -cn --arg name "$name" --arg mode "$mode" --arg ns "$STORE_NS" '
    {apiVersion:"v1",kind:"List",items:[
      {apiVersion:"v1",kind:"Pod",metadata:{name:$name,namespace:$ns,labels:{app:$name}},
        spec:{automountServiceAccountToken:false,restartPolicy:"Never",containers:[{
          name:"proxy",image:"docker.io/library/python:3.12-slim",
          command:["python","/qual/refusals.py","proxy",$mode],
          readinessProbe:{tcpSocket:{port:8333},periodSeconds:2},
          ports:[{containerPort:8333}],volumeMounts:[{name:"script",mountPath:"/qual",readOnly:true}]}],
          volumes:[{name:"script",configMap:{name:"qualification-refusals"}}]}},
      {apiVersion:"v1",kind:"Service",metadata:{name:$name,namespace:$ns},
        spec:{selector:{app:$name},ports:[{port:8333,targetPort:8333}]}}]}' | kubectl apply -f -
  kubectl -n "$STORE_NS" wait "pod/$name" --for=condition=Ready --timeout=5m
}

step_neg_prepare() {
  expect "refusals context" "kind-$KIND_CLUSTER" "$(kubectl config current-context)"
  kubectl -n "$NS" create secret generic "$QUAL_DBA_SECRET" --from-file=password="$QUAL_PRIVATE_DIR/dba"
  kubectl -n "$NS" create configmap "$QUAL_CLIENT" --from-file=client.py="$ROOT/hack/$NEG_CLIENT"
  kubectl -n "$STORE_NS" create configmap qualification-refusals --from-file=refusals.py="$ROOT/hack/$NEG_CLIENT"
  for mode in upload download tamper; do neg_proxy "$mode"; done
  qual_manifest "$CLUSTER" "$(jq -cn --arg ep "cut-upload.$STORE_NS.svc:8333" '{objectStorage:{endpoint:$ep}}')" \
    | tee "$EVIDENCE_DIR/refusal-source.yaml"
  kubectl -n "$NS" apply -f "$EVIDENCE_DIR/refusal-source.yaml"
  wait_cluster_ready "$CLUSTER" 10m
  expect_image_digest "Refusal source" "$INSTANCE_MANAGER_IMAGE" \
    "$(jsonpath "pod/$CLUSTER-0" '{.status.containerStatuses[?(@.name=="cubrid")].imageID}')"
  qual_token "$CLUSTER"
  qual_client seed "$CLUSTER"
  grep -q '^FIXTURE-OK source rows=12000 digest=' "$EVIDENCE_DIR/qualification-seed-source.log" || fail "seed evidence missing"
  jsonpath "pod/$CLUSTER-0" '{.metadata.uid}' >"$EVIDENCE_DIR/refusal-source-uid"
  jsonpath "pvc/data-$CLUSTER-0" '{.metadata.uid}' >"$EVIDENCE_DIR/refusal-pvc-uid"
  jsonpath "pod/$CLUSTER-0" '{.status.containerStatuses[?(@.name=="cubrid")].restartCount}' >"$EVIDENCE_DIR/refusal-source-restarts"
}

neg_backup() {
  local name=$1 prefix=$2 want=$3 phase='' start=$SECONDS
  kubectl patch --local -f "$ROOT/config/samples/database_v1alpha1_cubridbackup.yaml" --type=merge -o yaml \
    -p "$(jq -cn --arg n "$name" --arg c "$CLUSTER" --arg d "$DB" --arg b "$BUCKET" --arg p "$prefix" \
      '{metadata:{name:$n},spec:{clusterRef:{name:$c},database:$d,destination:{objectStorage:{bucket:$b,prefix:$p}}}}')" \
    | tee "$EVIDENCE_DIR/$name-manifest.yaml"
  kubectl -n "$NS" apply -f "$EVIDENCE_DIR/$name-manifest.yaml"
  while [ "$((SECONDS-start))" -lt 1200 ]; do
    phase=$(jsonpath "cubridbackup/$name" '{.status.phase}')
    case "$phase" in Completed|Failed) break ;; esac
    sleep 2
  done
  kubectl -n "$NS" get cubridbackup "$name" -o json >"$EVIDENCE_DIR/$name-status.json"
  expect "$name phase" "$want" "$phase"
}

step_neg_backup() {
  neg_backup positive qualification-positive Completed
  local uri size
  uri=$(jsonpath cubridbackup/positive '{.status.artifact.uri}')
  case "$uri" in "s3://$BUCKET/qualification-positive/"*/manifest.json) ;; *) fail "positive backup URI missing";; esac
  printf '%s\n' "$uri" >"$EVIDENCE_DIR/refusal-manifest-uri"
  size=$(jsonpath cubridbackup/positive '{.status.artifact.sizeBytes}')
  [ "$size" -gt 3145728 ] || fail "positive backup too small to prove 3 MiB cut"
  neg_backup interrupted qualification-interrupted Failed
  jq -e '.status.artifact == null and any(.status.conditions[];
       .type=="Ready" and .status=="False" and .reason=="BackupFailed" and
       ((.message // "") | startswith("upload failed:") and contains("qualification-interrupted/") and test("EOF|reset|connection|broken pipe|deadline|timeout";"i")))' \
    "$EVIDENCE_DIR/interrupted-status.json" >/dev/null ||
    fail "interrupted backup did not record an upload-transport failure with no artifact"
  kubectl -n "$STORE_NS" logs cut-upload >"$EVIDENCE_DIR/upload-proxy.log"
  grep -q '^CUT_UPLOAD bytes=3145728$' "$EVIDENCE_DIR/upload-proxy.log" ||
    fail "backup failed without observed upload cut"
  store_shell "fs.tree /buckets/$BUCKET" >"$EVIDENCE_DIR/refusal-object-tree.log"
  grep -q 'qualification-positive' "$EVIDENCE_DIR/refusal-object-tree.log" &&
    grep -q 'manifest.json' "$EVIDENCE_DIR/refusal-object-tree.log" ||
    fail "object-store listing lacks positive backup control"
  if grep -q 'qualification-interrupted' "$EVIDENCE_DIR/refusal-object-tree.log"; then
    fail "the interrupted attempt left a prefix in the object store"
  fi
  kubectl -n "$NS" exec "$CLUSTER-0" -c cubrid -- sh -ec "$NEG_STAGING_AUDIT" sh /var/lib/cubrid/backup-staging \
    >"$EVIDENCE_DIR/refusal-backup-staging.log" 2>&1
  grep -Fxq "STAGING-EMPTY: /var/lib/cubrid/backup-staging" "$EVIDENCE_DIR/refusal-backup-staging.log" ||
    fail "backup staging emptiness not proven"
  fact "Interrupted upload" "observed 3 MiB cut, Failed, no artifact or failed prefix, no staged files"
}

neg_failed_restore() {
  local mode=$1 name="failed-$1" uri phase='' start=$SECONDS
  uri=$(cat "$EVIDENCE_DIR/refusal-manifest-uri")
  qual_manifest "$name" "$(jq -cn --arg u "$uri" --arg ep "cut-$mode.$STORE_NS.svc:8333" \
    '{bootstrap:{recovery:{manifestUri:$u}},objectStorage:{endpoint:$ep}}')" \
    | tee "$EVIDENCE_DIR/$name-manifest.yaml"
  kubectl -n "$NS" apply -f "$EVIDENCE_DIR/$name-manifest.yaml"
  while [ "$((SECONDS-start))" -lt 1500 ]; do
    phase=$(jsonpath "cubridcluster/$name" '{.status.bootstrap.phase}')
    case "$phase" in Complete|Failed) break ;; esac
    sleep 3
  done
  kubectl -n "$NS" get cubridcluster "$name" -o json >"$EVIDENCE_DIR/$name-status.json"
  expect "$name bootstrap" Failed "$phase"
  jq -e --arg mode "$mode" '
    any(.status.conditions[]; .type=="Ready" and .status=="False" and .reason=="BootstrapRecoveryFailed") and
    any(.status.conditions[];
      .type=="BootstrapReady" and .status=="False" and .reason=="RestoreFailed" and
      ((.message // "") | contains("artifact verification failed:") and contains("giving up after 3 attempts")
        and (if $mode=="download" then (contains("backup/") and test("EOF|size [0-9]+ does not match manifest|connection reset|closed|short.read";"i"))
             else (contains("backup/") and contains("checksum mismatch")) end)))
    ' "$EVIDENCE_DIR/$name-status.json" >/dev/null ||
    fail "restore not explicitly refused for the injected transfer/verification failure"
  expect_image_digest "$name image" "$INSTANCE_MANAGER_IMAGE" \
    "$(jsonpath "pod/$name-0" '{.status.containerStatuses[?(@.name=="cubrid")].imageID}')"
  qual_token "$name"
  # Inspect Linux procfs with builtins; the candidate may not provide pgrep.
  # Do not treat a tool failure or inaccessible table as an absent engine.
  kubectl -n "$NS" exec "$name-0" -c cubrid -- sh -ec '
    [ -r "/proc/$$/comm" ] &&
      IFS= read -r self <"/proc/$$/comm" && [ -n "$self" ] ||
      { echo "ENGINE-AUDIT: procfs unavailable" >&2; exit 1; }
    count=0
    for path in /proc/[0-9]*; do
      [ -d "$path" ] || continue
      if IFS= read -r process <"$path/comm"; then
        count=$((count+1))
        case "$process" in
          cub_master|cub_server) echo "ENGINE-AUDIT: CUBRID process observed" >&2; exit 1;;
        esac
      elif [ -d "$path" ]; then
        echo "ENGINE-AUDIT: process name unreadable" >&2
        exit 1
      fi
    done
    [ "$count" -gt 0 ] || { echo "ENGINE-AUDIT: no readable process names" >&2; exit 1; }
    echo "ENGINE-AUDIT: process names checked=$count; no cub_master or cub_server"
    [ -n "${CUBRID_DATABASES:-}" ] && [ -d "$CUBRID_DATABASES" ] &&
      [ -r "$CUBRID_DATABASES" ] && [ -x "$CUBRID_DATABASES" ] ||
      { echo "ENGINE-AUDIT: database root unavailable" >&2; exit 1; }
    test ! -L "$CUBRID_DATABASES/databases.txt" && test ! -s "$CUBRID_DATABASES/databases.txt" ||
      { echo "ENGINE-AUDIT: database registry nonempty or symlink" >&2; exit 1; }
    test ! -e "$CUBRID_DATABASES/appdb" && test ! -L "$CUBRID_DATABASES/appdb" ||
      { echo "ENGINE-AUDIT: database target exists" >&2; exit 1; }
    echo "ENGINE-UNSTARTED; no registered database"
  ' >"$EVIDENCE_DIR/$name-engine.log" 2>&1
  kubectl -n "$NS" exec "$name-0" -c cubrid -- sh -ec "$NEG_STAGING_AUDIT" sh /var/lib/cubrid/restore-staging \
    >>"$EVIDENCE_DIR/$name-engine.log" 2>&1
  grep -Fxq "STAGING-EMPTY: /var/lib/cubrid/restore-staging" "$EVIDENCE_DIR/$name-engine.log" ||
    fail "restore staging emptiness not proven"
  kubectl -n "$STORE_NS" logs "cut-$mode" >"$EVIDENCE_DIR/$mode-proxy.log"
  if [ "$mode" = download ]; then
    [ "$(grep -c '^CUT_DOWNLOAD bytes=3145728$' "$EVIDENCE_DIR/$mode-proxy.log")" -ge 3 ] || fail "download cuts were not observed across retries"
  else
    [ "$(grep -c '^TAMPER_DOWNLOAD byte=0$' "$EVIDENCE_DIR/$mode-proxy.log")" -ge 3 ] || fail "tamper was not observed across retries"
  fi
  fact "$mode refusal" "observed actual damaged transfer, Failed, Ready false, terminal engine unstarted and no registered database or staging files"
}

step_neg_restore() {
  neg_failed_restore download
  neg_failed_restore tamper
}

step_neg_occupied_rebuild() (
  local uri before after pf
  uri=$(cat "$EVIDENCE_DIR/refusal-manifest-uri")
  kubectl -n "$NS" port-forward --address 127.0.0.1 "pod/$CLUSTER-0" 19090:9090 \
    >"$EVIDENCE_DIR/occupied-port-forward.log" 2>&1 &
  pf=$!
  trap 'kill "$pf" 2>/dev/null || true; wait "$pf" 2>/dev/null || true' EXIT
  for _ in $(seq 30); do
    kill -0 "$pf" || fail "port-forward exited"
    if grep -Fq 'Forwarding from 127.0.0.1:19090' "$EVIDENCE_DIR/occupied-port-forward.log"; then break; fi
    sleep 1
  done
  python3 "$ROOT/hack/$NEG_CLIENT" occupied "$QUAL_PRIVATE_DIR/$CLUSTER.token" "$uri" "$CLUSTER-0" \
    >"$EVIDENCE_DIR/occupied-restore.log" 2>&1
  grep -q '^OCCUPIED-TARGET-REFUSED$' "$EVIDENCE_DIR/occupied-restore.log" || fail "occupied restore control missing"
  before=$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o json)
  jq -e '(.status.memberRebuildOffers // [] | length == 0) and .status.memberRebuild == null and .status.writeQuarantine == null' \
    <<<"$before" >/dev/null
  kubectl -n "$NS" annotate cubridcluster "$CLUSTER" "database.cubrid.io/rebuild-member=$CLUSTER-0:no-standalone-offer" --overwrite
  for i in $(seq 1 12); do
    after=$(kubectl -n "$NS" get cubridcluster "$CLUSTER" -o json)
    jq -e '(.status.memberRebuildOffers // [] | length == 0) and .status.memberRebuild == null and .status.writeQuarantine == null' \
      <<<"$after" >/dev/null || fail "unsupported rebuild changed standalone state"
    expect "member UID" "$(cat "$EVIDENCE_DIR/refusal-source-uid")" "$(jsonpath "pod/$CLUSTER-0" '{.metadata.uid}')"
    expect "claim UID" "$(cat "$EVIDENCE_DIR/refusal-pvc-uid")" "$(jsonpath "pvc/data-$CLUSTER-0" '{.metadata.uid}')"
    printf '%s\n' "$after" | jq -c '{at:now,offers:.status.memberRebuildOffers,rebuild:.status.memberRebuild,quarantine:.status.writeQuarantine}' >>"$EVIDENCE_DIR/rebuild-observations.jsonl"
    sleep 5
  done
  kubectl -n "$NS" annotate cubridcluster "$CLUSTER" database.cubrid.io/rebuild-member-
  qual_client read "$CLUSTER"
  expect "source member restart count" "$(cat "$EVIDENCE_DIR/refusal-source-restarts")" "$(jsonpath "pod/$CLUSTER-0" '{.status.containerStatuses[?(@.name=="cubrid")].restartCount}')"
  expect "source fixture unchanged through failed backup/restores/rebuild request" \
    "$(sed -n 's/^FIXTURE-OK .*digest=//p' "$EVIDENCE_DIR/qualification-seed-source.log")" \
    "$(sed -n 's/^FIXTURE-OK .*digest=//p' "$EVIDENCE_DIR/qualification-read-source.log")"
  fact "Occupied and rebuild controls" "occupied-target refusal, no standalone offers/rebuild/quarantine, unchanged source UID/PVC and row digest"
)

step_neg_cleanup() {
  local p name
  kubectl -n "$NS" get cubridclusters,cubridbackups,pods,events -o yaml >"$EVIDENCE_DIR/refusal-objects-events.yaml"
  for p in $(kubectl -n "$NS" get pods -o name); do
    kubectl -n "$NS" logs "$p" --all-containers --tail=-1 >"$EVIDENCE_DIR/refusal-pod-${p#pod/}.log" 2>&1 ||
      fail "could not collect complete pod logs"
  done
  kubectl -n "$SYSTEM_NS" logs deployment/"$MANAGER" --tail=-1 >"$EVIDENCE_DIR/refusal-manager-full.log" 2>&1
  kubectl -n "$STORE_NS" logs seaweedfs >"$EVIDENCE_DIR/refusal-object-store.log" 2>&1
  kubectl -n "$NS" delete cubridcluster "$CLUSTER" failed-download failed-tamper --wait=true --timeout=10m
  for name in "$CLUSTER" failed-download failed-tamper; do
    kubectl -n "$NS" wait "pvc/data-$name-0" --for=delete --timeout=5m
  done
  kubectl delete namespace "$NS" --wait=true --timeout=8m
  fact "Refusal cleanup" "all three standalone test clusters removed; workflow removes throwaway Kind"
}
