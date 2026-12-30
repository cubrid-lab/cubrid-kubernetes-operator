#!/usr/bin/env bash
# Sourced by reproduce-standalone-candidate.sh only in the opt-in #126 mode.
# All work is done on the already checked fresh Kind cluster; never publish.
QUAL_DBA_SECRET=qualification-dba
QUAL_CLIENT=qualification-client
QUAL_PREFIX=qualification/standalone

qual_token() {
  local name=$1
  local encoded
  encoded=$(kubectl -n "$NS" get secret "$name-im-token" -o jsonpath='{.data.token}')
  [ -n "$encoded" ] || fail "missing token for $name"
  printf '%s' "$encoded" | base64 --decode >"$QUAL_PRIVATE_DIR/$name.token"
  [ -s "$QUAL_PRIVATE_DIR/$name.token" ] || fail "empty token for $name"
  printf '%s\n' "$encoded" >>"$QUAL_PRIVATE_DIR/secret-patterns"
  cat "$QUAL_PRIVATE_DIR/$name.token" >>"$QUAL_PRIVATE_DIR/secret-patterns"
  printf '\n' >>"$QUAL_PRIVATE_DIR/secret-patterns"
}

qual_manifest() {
  cluster_manifest "$1" "$(jq -cn --arg secret "$QUAL_DBA_SECRET" --argjson extra "$2" \
    '{dbaPasswordSecretRef:{name:$secret,key:"password"},storage:{retentionPolicy:"Delete"}} * $extra')"
}

qual_client() {
  local action=$1 target=$2 name="qualification-$1-$2" phase='' n=0 podcheck
  # Pod names for IP-based network checks must not contain the IP.
  if [ "$action" = network ]; then name=qualification-network; fi
  jq -cn --arg name "$name" --arg namespace "$NS" --arg secret "$QUAL_DBA_SECRET" \
    --arg action "$action" --arg target "$target" --arg cm "$QUAL_CLIENT" '
    {apiVersion:"v1",kind:"Pod",metadata:{name:$name,namespace:$namespace},
      spec:{restartPolicy:"Never",automountServiceAccountToken:false,
      containers:[{name:"client",image:"docker.io/library/python:3.12-slim",
        env:([{name:"POD_NAMESPACE",value:$namespace}] + (if $action == "network" then [] else [{name:"DBA_PASSWORD",valueFrom:{secretKeyRef:{name:$secret,key:"password"}}}] end)),
        command:["sh","-c"],
        args:[(if $action == "network" then "exec python /qual/client.py \"$1\" \"$2\""
          else "pip install --quiet --no-cache-dir pycubrid==1.9.0 && exec python /qual/client.py \"$1\" \"$2\"" end),
          "_",$action,$target],
        volumeMounts:[{name:"script",mountPath:"/qual",readOnly:true}]}],
      volumes:[{name:"script",configMap:{name:$cm}}]}}' | kubectl apply -f -
  while :; do
    phase=$(jsonpath "pod/$name" '{.status.phase}')
    case "$phase" in Succeeded|Failed) break ;; esac
    if [ "$action" = workload ]; then
      podcheck=$(kubectl -n "$NS" get "pod/$CLUSTER-0" -o json | jq -ce \
        '{uid:.metadata.uid,db:(.status.containerStatuses[]|select(.name=="cubrid")|{ready,restartCount})}')
      jq -e --arg baseline "$(cat "$EVIDENCE_DIR/workload-member-baseline.json")" \
        '.db.ready == true and .uid == ($baseline|fromjson|.uid) and .db.restartCount == ($baseline|fromjson|.db.restartCount)' \
        <<<"$podcheck" >/dev/null || fail "member not continuously ready or UID/restart changed"
      printf '%s\t%s\n' "$(date -u +%FT%TZ)" "$podcheck" >>"$EVIDENCE_DIR/workload-member-samples.tsv"
      kubectl -n "$NS" exec "$CLUSTER-0" -c cubrid -- sh -c \
        'cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/cpu.stat' \
        >>"$EVIDENCE_DIR/workload-cgroup.log" 2>&1 || fail "cgroup measurement unavailable"
      n=$((n+1))
      sleep 50
    else
      sleep 3
    fi
  done
  kubectl -n "$NS" logs "$name" >"$EVIDENCE_DIR/$name.log" 2>&1
  fact "$name imageID" "$(jsonpath "pod/$name" '{.status.containerStatuses[0].imageID}')"
  if [ "$action" = workload ] && [ "$phase" != Succeeded ]; then
    # Preserve bounded broker status for a failed client without logging
    # arbitrary SQL, driver exception strings, or credential values.
    {
      kubectl -n "$NS" get pods -o wide
      for broker in $(kubectl -n "$NS" get pods -o name | grep "^pod/$CLUSTER-broker-" || true); do
        printf '\n=== %s ===\n' "$broker"
        timeout --kill-after=5 20 kubectl -n "$NS" exec "$broker" -- cubrid broker status ||
          printf 'BROKER-STATUS-UNAVAILABLE\n'
        # Print only fixed marker matches/numeric error codes: no raw SQL,
        # passwords, addresses, exception text or arbitrary CAS log lines.
        timeout --kill-after=5 20 kubectl -n "$NS" exec "$broker" -- sh -c '
          for kind in sql_log error_log; do
            printf "CAS-LOG-MARKERS %s\n" "$kind"
            for f in /home/cubrid/CUBRID/log/broker/"$kind"/*; do
              [ -f "$f" ] && [ -r "$f" ] || continue
              grep -Eio "CHANGE CLIENT|SESSION TIMEOUT|CAS RESTART|CHECK_CAS|COMMUNICATION ERROR|CONNECTION RESET|error[=:][[:space:]]*-?[0-9]+" "$f" | tail -30
            done
          done
        ' || printf 'CAS-LOG-MARKERS-UNAVAILABLE\n'
      done
    } >"$EVIDENCE_DIR/workload-broker-status.log" 2>&1 || true
  fi
  expect "$name phase" Succeeded "$phase"
  case "$action" in
    workload)
      [ "$n" -ge 60 ] || fail "fewer than 60 workload readiness observations"
      [ "$(grep -c '^ack ' "$EVIDENCE_DIR/$name.log")" -eq 3600 ] || fail "not exactly 3600 acknowledged commits"
      [ "$(grep -c '^periodic exact read rw+ro ' "$EVIDENCE_DIR/$name.log")" -eq 120 ] || fail "missing periodic read"
      grep -q '^WORKLOAD-OK acknowledged=3600 elapsed=' "$EVIDENCE_DIR/$name.log" || fail "workload verdict absent";;
    verify|restored) grep -q "^VERIFY-OK $target rows=3600 digest=" "$EVIDENCE_DIR/$name.log" || fail "verification verdict absent";;
    network) grep -q '^NETWORKPOLICY-PROBE-OK' "$EVIDENCE_DIR/$name.log" || fail "network-policy probe absent";;
  esac
  kubectl -n "$NS" delete "pod/$name" --wait=true --timeout=2m
}

step_qual_prepare() {
  expect "qualification context" "kind-$KIND_CLUSTER" "$(kubectl config current-context)"
  kubectl -n "$NS" create secret generic "$QUAL_DBA_SECRET" --from-file=password="$QUAL_PRIVATE_DIR/dba"
  kubectl -n "$NS" create configmap "$QUAL_CLIENT" --from-file=client.py="$ROOT/hack/standalone-qualification-client.py"
  qual_manifest "$CLUSTER" '{}' | tee "$EVIDENCE_DIR/qualification-source.yaml"
  kubectl -n "$NS" apply -f "$EVIDENCE_DIR/qualification-source.yaml"
  wait_cluster_ready "$CLUSTER" 10m
  expect_image_digest "Qualification source" "$INSTANCE_MANAGER_IMAGE" \
    "$(jsonpath "pod/$CLUSTER-0" '{.status.containerStatuses[?(@.name=="cubrid")].imageID}')"
  qual_token "$CLUSTER"
  kubectl -n "$NS" get pod "$CLUSTER-0" -o json |
    jq -ce '{uid:.metadata.uid,db:(.status.containerStatuses[]|select(.name=="cubrid")|{ready,restartCount})}' \
    >"$EVIDENCE_DIR/workload-member-baseline.json"
  # Validate the actual security boundaries. The port-forward is a local
  # API test path, not a NetworkPolicy test.
  kubectl -n "$NS" get networkpolicy "$CLUSTER-database" "$CLUSTER-broker" -o yaml >"$EVIDENCE_DIR/networkpolicies.yaml"
  kubectl -n "$NS" get pods -o yaml >"$EVIDENCE_DIR/qualification-source-pods.yaml"
  kubectl -n "$SYSTEM_NS" get deployment "$MANAGER" -o yaml >"$EVIDENCE_DIR/qualification-manager.yaml"
  kubectl -n "$NS" exec "$CLUSTER-0" -c cubrid -- id -u | grep -qx 1000 || fail "Instance Manager is not UID 1000"
}

step_qual_workload() {
  qual_client workload "$CLUSTER"
}

step_qual_auth_network() (
  kubectl -n "$NS" port-forward --address 127.0.0.1 "pod/$CLUSTER-0" 19090:9090 \
    >"$EVIDENCE_DIR/port-forward.log" 2>&1 &
  local pf=$!
  trap 'kill "$pf" 2>/dev/null || true; wait "$pf" 2>/dev/null || true' EXIT
  for _ in $(seq 30); do
    kill -0 "$pf" || fail "port-forward exited"
    if grep -Fq 'Forwarding from 127.0.0.1:19090' "$EVIDENCE_DIR/port-forward.log"; then break; fi
    sleep 1
  done
  python3 "$ROOT/hack/standalone-qualification-client.py" http "$QUAL_PRIVATE_DIR/$CLUSTER.token" \
    >"$EVIDENCE_DIR/instance-manager-auth.log" 2>&1
  local ip
  ip=$(jsonpath "pod/$CLUSTER-0" '{.status.podIP}')
  [ -n "$ip" ] || fail "no member IP"
  qual_client network "$ip"
  # The same positive auth control after the network probe prevents a dead
  # endpoint from counting as isolation.
  python3 "$ROOT/hack/standalone-qualification-client.py" http "$QUAL_PRIVATE_DIR/$CLUSTER.token" \
    >"$EVIDENCE_DIR/instance-manager-auth-after.log" 2>&1
  kubectl -n "$NS" get "pod/$CLUSTER-0" -o json |
    jq -e --arg baseline "$(cat "$EVIDENCE_DIR/workload-member-baseline.json")" \
      '.metadata.uid == ($baseline|fromjson|.uid) and
       (.status.containerStatuses[]|select(.name=="cubrid")|.ready == true and .restartCount == ($baseline|fromjson|.db.restartCount))' \
    >/dev/null || fail "source restarted during denied requests"
)

step_qual_backup_restore() {
  local phase='' uri start
  kubectl patch --local -f "$ROOT/config/samples/database_v1alpha1_cubridbackup.yaml" --type=merge -o yaml \
    -p "$(jq -cn --arg n "$BACKUP" --arg c "$CLUSTER" --arg d "$DB" --arg b "$BUCKET" --arg p "$QUAL_PREFIX" \
      '{metadata:{name:$n},spec:{clusterRef:{name:$c},database:$d,destination:{objectStorage:{bucket:$b,prefix:$p}}}}')" \
    | tee "$EVIDENCE_DIR/qualification-backup.yaml"
  kubectl -n "$NS" apply -f "$EVIDENCE_DIR/qualification-backup.yaml"
  start=$SECONDS
  while [ "$((SECONDS-start))" -lt 900 ]; do
    phase=$(jsonpath "cubridbackup/$BACKUP" '{.status.phase}')
    case "$phase" in Completed|Failed) break ;; esac
    sleep 2
  done
  kubectl -n "$NS" get cubridbackup "$BACKUP" -o yaml >"$EVIDENCE_DIR/qualification-backup-status.yaml"
  expect "qualification backup" Completed "$phase"
  uri=$(jsonpath "cubridbackup/$BACKUP" '{.status.artifact.uri}')
  case "$uri" in "s3://$BUCKET/$QUAL_PREFIX/"*/manifest.json) ;; *) fail "unexpected artifact URI";; esac
  printf '%s\n' "$uri" >"$EVIDENCE_DIR/qualification-manifest-uri"
  qual_manifest "$RESTORED" "$(jq -cn --arg u "$uri" '{bootstrap:{recovery:{manifestUri:$u}}}')" \
    | tee "$EVIDENCE_DIR/qualification-restored.yaml"
  kubectl -n "$NS" apply -f "$EVIDENCE_DIR/qualification-restored.yaml"
  wait_cluster_ready "$RESTORED" 20m
  expect "restored bootstrap" Complete "$(jsonpath "cubridcluster/$RESTORED" '{.status.bootstrap.phase}')"
  expect "restored manifest" "$uri" "$(jsonpath "cubridcluster/$RESTORED" '{.status.bootstrap.manifestUri}')"
  expect_image_digest "Qualification restored" "$INSTANCE_MANAGER_IMAGE" \
    "$(jsonpath "pod/$RESTORED-0" '{.status.containerStatuses[?(@.name=="cubrid")].imageID}')"
  qual_token "$RESTORED"
  qual_client restored "$RESTORED"
  grep -q '^RESTORED-WRITE-OK$' "$EVIDENCE_DIR/qualification-restored-$RESTORED.log" || fail "restored write not verified"
  qual_client verify "$CLUSTER"
  local expected_digest source_digest restore_digest
  expected_digest=$(sed -n 's/^WORKLOAD-OK .*digest=//p' "$EVIDENCE_DIR/qualification-workload-$CLUSTER.log")
  source_digest=$(sed -n 's/^VERIFY-OK .*digest=//p' "$EVIDENCE_DIR/qualification-verify-$CLUSTER.log")
  restore_digest=$(sed -n 's/^VERIFY-OK .*digest=//p' "$EVIDENCE_DIR/qualification-restored-$RESTORED.log")
  [[ "$expected_digest" =~ ^[0-9a-f]{64}$ ]] || fail "missing workload digest"
  expect "source digest preserved" "$expected_digest" "$source_digest"
  expect "restore digest equal" "$expected_digest" "$restore_digest"
  kubectl -n "$NS" get cubridcluster "$RESTORED" -o yaml >"$EVIDENCE_DIR/qualification-restored-status.yaml"
}

step_qual_evidence_cleanup() {
  local p
  kubectl -n "$NS" get cubridclusters,cubridbackups,pods,events -o yaml >"$EVIDENCE_DIR/qualification-objects-events.yaml"
  for p in $(kubectl -n "$NS" get pods -o name); do
    kubectl -n "$NS" logs "$p" --all-containers --tail=-1 >"$EVIDENCE_DIR/qualification-${p#pod/}.log" 2>&1 ||
      fail "could not collect complete pod logs"
  done
  kubectl -n "$SYSTEM_NS" logs deployment/"$MANAGER" --tail=-1 >"$EVIDENCE_DIR/qualification-manager-full.log" 2>&1
  # Keep the exact strings in a private directory, not the evidence or runner
  # console. The parent repeats the check on all diagnostics before upload.
  local rc=0
  grep -rqF -f "$QUAL_PRIVATE_DIR/secret-patterns" "$EVIDENCE_DIR" || rc=$?
  [ "$rc" -eq 1 ] || fail "credential scan found a value or could not search"
  fact "Credential scan" "no exact generated DBA/store/token values in collected object/event/pod/manager logs (not encoded variants or backup files)"
  kubectl -n "$NS" delete cubridcluster "$CLUSTER" "$RESTORED" --wait=true --timeout=10m
  for p in "$CLUSTER" "$RESTORED"; do
    kubectl -n "$NS" wait "pvc/data-$p-0" --for=delete --timeout=5m
  done
  kubectl delete namespace "$NS" --wait=true --timeout=8m
  fact "Qualification cleanup" "source/restore resources and namespace removed; Kind cluster removed by workflow"
}

# Scans immutable public image references; vulnerability matches are evidence,
# not a finding waiver. Tool errors or missing reports fail. A new finding
# needs review against the prior conditional disposition; do not hide it.
step_qual_image_security() (
  local dir="$EVIDENCE_DIR/image-security" scanner=aquasec/trivy:0.77.0 img name binary cid rc rev
  mkdir -p "$dir" "$QUAL_PRIVATE_DIR/trivy-cache"
  # The hosted runner must be able to remove the scanner cache and read its
  # evidence. Do not create root-owned directories under QUAL_PRIVATE_DIR.
  local -a trivy_run=(docker run --rm --user "$(id -u):$(id -g)"
    --workdir /tmp -e HOME=/tmp -v "$QUAL_PRIVATE_DIR/trivy-cache:/cache")
  docker pull "$scanner"
  docker image inspect --format '{{json .RepoDigests}}' "$scanner" >"$dir/trivy-image-digests.json"
  "${trivy_run[@]}" "$scanner" --cache-dir /cache --version >"$dir/trivy-version.txt"
  (cd "$CANDIDATE_DIR" && make govulncheck)
  for name in manager instance-manager; do
    if [ "$name" = manager ]; then img=$MANAGER_IMAGE; binary=/manager
    else img=$INSTANCE_MANAGER_IMAGE; binary=/usr/local/bin/instance-manager; fi
    docker pull "$img"
    docker image inspect "$img" >"$dir/$name-image-inspect.json"
    rev=$(jq -er '.[0].Config.Labels["org.opencontainers.image.revision"]' "$dir/$name-image-inspect.json")
    expect "$name source label" "$CANDIDATE_SHA" "$rev"
    cid=$(docker create "$img")
    trap 'docker rm -f "$cid" >/dev/null 2>&1 || true' EXIT
    docker cp "$cid:$binary" "$QUAL_PRIVATE_DIR/$name"
    docker rm "$cid"
    trap - EXIT
    go version -m "$QUAL_PRIVATE_DIR/$name" >"$dir/$name-go-buildinfo.txt"
    grep -Fq 'go1.26.12' "$dir/$name-go-buildinfo.txt" || fail "unexpected Go toolchain in $name"
    grep -Fq 'CGO_ENABLED=0' "$dir/$name-go-buildinfo.txt" || fail "CGO provenance not as expected"
    rc=0
    "$CANDIDATE_DIR/bin/govulncheck" -mode=binary "$QUAL_PRIVATE_DIR/$name" >"$dir/$name-govulncheck.txt" 2>&1 || rc=$?
    printf '%s\n' "$rc" >"$dir/$name-govulncheck-exit-code"
    [ "$rc" -eq 0 ] || [ "$rc" -eq 3 ] || fail "binary govulncheck tool error"
    "${trivy_run[@]}" -v "$dir:/output" "$scanner" --cache-dir /cache image --image-src remote --scanners vuln \
      --format json --output "/output/$name-trivy.json" --exit-code 0 "$img"
    "${trivy_run[@]}" "$scanner" --cache-dir /cache --version >"$dir/$name-trivy-version-and-db.txt"
    jq -e '.Results | type == "array" and length > 0' "$dir/$name-trivy.json" >/dev/null ||
      fail "missing Trivy scan results"
    fact "$name scan" "exact digest, original Trivy JSON and binary govulncheck kept; security disposition pending"
  done
)

