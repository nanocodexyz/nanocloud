#!/usr/bin/env bash
set -euo pipefail
mode=${1:-sandboxless}
cluster=${CLUSTER:-nanocloud}
ns=nanocloud
seconds=${SECONDS_PER_DRILL:-20}
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

if [ -z "${NO_KIND:-}" ]; then
  kind get clusters | grep -qx "$cluster" || kind create cluster --name "$cluster" --wait 120s
  kubectl config use-context "kind-$cluster" >/dev/null
fi
if [ -z "${SKIP_BUILD:-}" ]; then
  docker build ${DOCKER_BUILD_FLAGS:-} --target api -t nanocloud:dev .
  docker build ${DOCKER_BUILD_FLAGS:-} --target hand -t nanocloud-hand:dev .
fi
[ -n "${NO_KIND:-}" ] || kind load docker-image nanocloud:dev nanocloud-hand:dev --name "$cluster"

if [ "$mode" = kata ] && [ -z "${REAL_KATA:-}" ]; then
  kubectl apply -f - <<EOF
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata:
  name: kata
handler: runc
EOF
fi

helm upgrade --install nc charts/nanocloud -n "$ns" --create-namespace \
  --set image.repository=nanocloud --set image.tag=dev \
  --set handImage.repository=nanocloud-hand --set handImage.tag=dev \
  --set hands.mode="$mode" --set api.chaos=true \
  --set hands.kata.runtimeClassName="${RUNTIME_CLASS:-kata}" \
  --set postgres.resources.requests.cpu=250m --set api.resources.requests.cpu=100m \
  --set hands.kata.cpu=250m --set hands.kata.memory=256Mi \
  --wait --timeout 10m
kubectl -n "$ns" rollout status deploy/nc-nanocloud --timeout 5m

kubectl -n "$ns" port-forward svc/nc-nanocloud 18080:80 >/dev/null 2>&1 &
forward=$!
trap 'kill $forward 2>/dev/null || true' EXIT
for _ in $(seq 30); do curl -sf localhost:18080/healthz >/dev/null && break; sleep 1; done

api=http://localhost:18080
first=$(curl -sf -m 300 -XPOST "$api/scope/e2e-$mode/run" -d '{"k":"r1","v":"echo persisted > note; cat note; id -u"}')
echo "run: $first"
echo "$first" | grep -q '"exit":0'
again=$(curl -sf -m 60 -XPOST "$api/scope/e2e-$mode/run" -d '{"k":"r1","v":"echo nope"}')
echo "replay: $again"
echo "$again" | grep -q '"replayed":true'
second=$(curl -sf -m 300 -XPOST "$api/scope/e2e-$mode/run" -d '{"k":"r2","v":"cat note"}')
echo "persist: $second"
echo "$second" | grep -q 'persisted'
if [ "$mode" = kata ]; then
  kubectl -n nanocloud-hands get statefulsets,pods,pvc -o wide
fi

ips() { kubectl -n "$ns" get pods -l app.kubernetes.io/name=nanocloud-api --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.status.podIP}:8080,{end}' | sed 's/,$//'; }

drill() {
  local name=$1 extra=$2
  local replicas
  replicas=$(ips)
  kubectl -n "$ns" delete job "drive-$name" --ignore-not-found >/dev/null
  kubectl -n "$ns" apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: drive-$name
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      enableServiceLinks: false
      containers:
        - name: drive
          image: nanocloud:dev
          imagePullPolicy: IfNotPresent
          command: ["/usr/local/bin/nanocloud", "drive", "\$(DATABASE_URL)", "replicas=$replicas", "parts=32", "seconds=$seconds" $extra]
          env:
            - name: DATABASE_URL
              valueFrom: {secretKeyRef: {name: nc-nanocloud-db, key: DATABASE_URL}}
EOF
}

finish() {
  local name=$1 succeeded="" failed=""
  for _ in $(seq 300); do
    succeeded=$(kubectl -n "$ns" get job "drive-$name" -o jsonpath='{.status.succeeded}')
    failed=$(kubectl -n "$ns" get job "drive-$name" -o jsonpath='{.status.failed}')
    [ -n "$succeeded$failed" ] && break
    sleep 1
  done
  kubectl -n "$ns" logs "job/drive-$name" > "/tmp/nanocloud-$mode-$name.log" || true
  [ "$succeeded" = 1 ] || tail -20 "/tmp/nanocloud-$mode-$name.log"
  grep '^{' "/tmp/nanocloud-$mode-$name.log" | tail -1 > "/tmp/nanocloud-$mode-$name.json"
  echo "$name: $(jq -c '{acked, acked_missing, acked_duplicates, acked_mismatched, log_gaps, unreadable_scopes, ops_per_s, p99_ms, max_ms, errors}' "/tmp/nanocloud-$mode-$name.json")"
  jq -e '.acked > 0 and .acked_missing == 0 and .acked_duplicates == 0 and .acked_mismatched == 0 and .log_gaps == 0 and .unreadable_scopes == 0' "/tmp/nanocloud-$mode-$name.json" >/dev/null
  [ "$succeeded" = 1 ]
}

victim=$(ips | cut -d, -f3)
drill kill ', "kill=http@8", "victim='"$victim"'"'
finish kill
kubectl -n "$ns" rollout status deploy/nc-nanocloud --timeout 5m
for _ in $(seq 60); do [ "$(ips | tr ',' '\n' | wc -l)" -ge 3 ] && break; sleep 1; done

drill term ''
sleep 10
kubectl -n "$ns" delete pod "$(kubectl -n "$ns" get pods -l app.kubernetes.io/name=nanocloud-api -o jsonpath='{.items[1].metadata.name}')" --wait=false
finish term
echo "nanocloud e2e $mode ok"
