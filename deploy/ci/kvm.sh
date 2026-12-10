#!/usr/bin/env bash
set -euo pipefail
if [ ! -e /dev/kvm ]; then
  echo "::error::/dev/kvm is missing on this runner, and kata hands boot a VM per pod"
  exit 1
fi
echo 'KERNEL=="kvm", GROUP="kvm", MODE="0666", OPTIONS+="static_node=kvm"' | sudo tee /etc/udev/rules.d/99-kvm.rules >/dev/null
sudo udevadm control --reload-rules
sudo udevadm trigger --name-match=kvm
sudo modprobe vhost_vsock
sudo modprobe vhost_net
ls -l /dev/kvm /dev/vhost-vsock /dev/vhost-net
grep -m1 -o -w -E 'vmx|svm' /proc/cpuinfo
