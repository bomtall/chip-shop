#!/bin/bash
# Boots the Ubuntu cloud image in QEMU and runs the playbook in it twice. It
# runs in the one-off container `fryer-machine test` starts, so the disks and
# keys it makes go when the container does
set -euo pipefail

here=$(dirname "$0")
# How much of the console a failure prints, as tail -n reads it
console_lines=$1
work=$(mktemp -d)
port=2222
# Long enough for a cold boot without KVM's help to show as a failure, not a hang
boot_seconds=300
play_seconds=300

if [ ! -r /dev/kvm ] || [ ! -w /dev/kvm ]; then
  echo "machine test: /dev/kvm cannot be opened in the container; the VM needs KVM" >&2
  exit 3
fi

qemu=
finish() {
  local status=$?
  if [ "$status" -ne 0 ]; then
    echo "machine test: failed; the VM's console:" >&2
    tail -n "$console_lines" "$work/console.log" >&2 2>/dev/null || true
  fi
  if [ -n "$qemu" ]; then
    kill "$qemu" 2>/dev/null || true
  fi
  # Any other failure, such as ansible-playbook's own 3 for an unreachable
  # host, is 1, so 3 always means no KVM
  if [ "$status" -ne 0 ]; then
    exit 1
  fi
}
trap finish EXIT

# Both keys are made here, so the VM trusts only this run, and this run only the VM
ssh-keygen -q -t ed25519 -N '' -C client -f "$work/client"
ssh-keygen -q -t ed25519 -N '' -C host -f "$work/host"
echo "[127.0.0.1]:$port $(cat "$work/host.pub")" >"$work/known_hosts"

mkdir "$work/seed"
cat >"$work/seed/meta-data" <<EOF
instance-id: fryer-machine-test
local-hostname: machine-test
EOF
cat >"$work/seed/user-data" <<EOF
#cloud-config
users:
  - name: tester
    shell: /bin/bash
    sudo: "ALL=(ALL) NOPASSWD:ALL"
    lock_passwd: true
    ssh_authorized_keys:
      - $(cat "$work/client.pub")
ssh_pwauth: false
ssh_genkeytypes: [ed25519]
ssh_keys:
  ed25519_public: $(cat "$work/host.pub")
  ed25519_private: |
$(sed 's/^/    /' "$work/host")
EOF
genisoimage -quiet -output "$work/seed.iso" -volid cidata -joliet -rock "$work/seed"

qemu-img create -q -f qcow2 -b /opt/images/ubuntu-24.04.img -F qcow2 "$work/root.qcow2" 10G
# The second disk is left empty, as a new data disk arrives. With it the
# firmware no longer finds the root disk unless told where to boot from
qemu-img create -q -f raw "$work/data.raw" 1G

qemu-system-x86_64 \
  -machine q35 -accel kvm -cpu host -smp 2 -m 2048 \
  -display none -serial "file:$work/console.log" \
  -drive "file=$work/root.qcow2,if=none,id=root,format=qcow2" \
  -device virtio-blk-pci,drive=root,bootindex=0 \
  -drive "file=$work/data.raw,if=none,id=data,format=raw" \
  -device virtio-blk-pci,drive=data,serial=fryer-data \
  -drive "file=$work/seed.iso,if=virtio,format=raw,readonly=on" \
  -nic "user,model=virtio-net-pci,hostfwd=tcp:127.0.0.1:$port-:22" &
qemu=$!

vm() {
  ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 \
    -o StrictHostKeyChecking=yes -o UserKnownHostsFile="$work/known_hosts" \
    -i "$work/client" -p "$port" tester@127.0.0.1 "$@"
}

deadline=$((SECONDS + boot_seconds))
until vm true 2>/dev/null; do
  if ! kill -0 "$qemu" 2>/dev/null; then
    echo "machine test: QEMU exited before the VM answered" >&2
    exit 1
  fi
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "machine test: the VM did not answer over SSH in $boot_seconds seconds" >&2
    exit 1
  fi
  sleep 2
done
# A warning, such as user-data the schema refuses, fails the wait too
if ! vm timeout "$boot_seconds" cloud-init status --wait >/dev/null; then
  echo "machine test: cloud-init did not finish cleanly:" >&2
  vm cloud-init status --long >&2 || true
  exit 1
fi
echo "machine test: the VM is up after $SECONDS seconds"

cat >"$work/inventory.ini" <<EOF
vm ansible_host=127.0.0.1 ansible_port=$port ansible_user=tester ansible_ssh_private_key_file=$work/client ansible_python_interpreter=/usr/bin/python3
EOF
export ANSIBLE_NOCOLOR=1
# ansible-core imports cryptography's DSA, which this cryptography warns of on
# every run, where it would bury a real error
export PYTHONWARNINGS="ignore:DSA is deprecated"
export ANSIBLE_SSH_ARGS="-o StrictHostKeyChecking=yes -o UserKnownHostsFile=$work/known_hosts"

play() {
  timeout "$play_seconds" ansible-playbook -i "$work/inventory.ini" "$here/playbook.yml" | tee "$work/$1.log"
}
recap() {
  grep -F 'vm ' "$work/$1.log" | grep -F ' unreachable=' | tail -n 1
}

play first
# A first run that changed nothing would make the second run's check prove nothing
if recap first | grep -qF ' changed=0 '; then
  echo "machine test: the first run changed nothing" >&2
  exit 1
fi
play second
if ! recap second | grep -qF ' changed=0 '; then
  echo "machine test: the second run changed something; the playbook is not idempotent" >&2
  exit 1
fi
echo "machine test: passed"
