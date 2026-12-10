#!/usr/bin/env bash
set -uo pipefail
out=${1:-/tmp/nanocloud-dump}
mkdir -p "$out"
kubectl get nodes,runtimeclasses -o wide
kubectl get pods,statefulsets,pvc,jobs -A -o wide
kubectl get events -A --sort-by=.lastTimestamp | tail -80
for ns in nanocloud nanocloud-hands; do
  for pod in $(kubectl -n "$ns" get pods -o name 2>/dev/null); do
    name=${pod#pod/}
    kubectl -n "$ns" describe "$pod" > "$out/$ns-$name.describe.txt" 2>&1
    kubectl -n "$ns" logs "$pod" --all-containers --prefix --tail=2000 > "$out/$ns-$name.log" 2>&1
    kubectl -n "$ns" logs "$pod" --all-containers --prefix --previous --tail=2000 > "$out/$ns-$name.previous.log" 2>/dev/null
  done
done
kubectl -n kube-system logs -l name=kata-deploy --tail=200 > "$out/kata-deploy.log" 2>&1
for f in "$out"/nanocloud-*.log; do
  [ -s "$f" ] && { echo "== $f"; tail -40 "$f"; }
done
true
