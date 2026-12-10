#!/usr/bin/env bash
set -euo pipefail
bin=${TOOLS_BIN:-$HOME/.local/bin}
mkdir -p "$bin"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for tool in "$@"; do
  case $tool in
    helm)
      curl -fsSLo "$tmp/helm.tgz" "https://get.helm.sh/helm-$HELM_VERSION-linux-amd64.tar.gz"
      echo "$HELM_SHA256  $tmp/helm.tgz" | sha256sum -c -
      tar -xzf "$tmp/helm.tgz" -C "$tmp" linux-amd64/helm
      install "$tmp/linux-amd64/helm" "$bin/helm"
      ;;
    kind)
      curl -fsSLo "$tmp/kind" "https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-linux-amd64"
      echo "$KIND_SHA256  $tmp/kind" | sha256sum -c -
      install "$tmp/kind" "$bin/kind"
      ;;
    kubectl)
      curl -fsSLo "$tmp/kubectl" "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/amd64/kubectl"
      echo "$KUBECTL_SHA256  $tmp/kubectl" | sha256sum -c -
      install "$tmp/kubectl" "$bin/kubectl"
      ;;
    *)
      echo "unknown tool $tool" >&2
      exit 2
      ;;
  esac
done
[ -z "${GITHUB_PATH:-}" ] || echo "$bin" >> "$GITHUB_PATH"
