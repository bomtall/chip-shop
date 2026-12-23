#!/bin/bash

function log {
    local -r level="$1"
    shift
    local -ra message=("$@")
    local -r timestamp="$(date +"%Y-%m-%d %H:%M:%S")"
    local -r scriptname="${0##*/}"

    >&2 echo -e "${timestamp} [${level}] [${scriptname}] ${message[*]}"
}

function die {
    log "FATAL" "$@"
    exit 1
}

function log_info {
    log "INFO" "$@"
}

function log_warn {
    log "WARN" "$@"
}

log_info "starting setup.sh script"

sudo apt update && apt upgrade
sudo apt-get install openssh-server
sudo systemctl enable ssh
sudo service ssh start
sudo systemctl daemon-reload

sudo apt install build-essential
sudo apt install git
sudo apt install pre-commit
sudo apt install shellcheck
sudo apt install vim

# uv at the version pyproject.toml requires, installed only if the download matches the release checksum
UV_VERSION="0.13.0"
UV_SHA256="1468ebd5a5541121837c5a2817b9972ba6090fa6caa3d142620850a47fb75154"
UV_TMP="$(mktemp -d)" || die "could not make a temporary directory for uv"
curl -fsSL -o "$UV_TMP/uv.tar.gz" "https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-x86_64-unknown-linux-gnu.tar.gz" || die "could not download uv ${UV_VERSION}"
echo "${UV_SHA256}  ${UV_TMP}/uv.tar.gz" | sha256sum -c - || die "uv ${UV_VERSION} does not match its checksum"
tar -xzf "$UV_TMP/uv.tar.gz" -C "$UV_TMP" || die "could not unpack uv"
sudo install -m 755 "$UV_TMP/uv-x86_64-unknown-linux-gnu/uv" "$UV_TMP/uv-x86_64-unknown-linux-gnu/uvx" /usr/bin/ || die "could not install uv"
rm -rf "$UV_TMP"

sudo ln -sf /usr/bin/python3 /usr/bin/python

# GitHub's CLI from its own apt repository, as Ubuntu's lags by years. The
# repository's signing key is installed only if it matches this checksum, so a
# rotated key stops the setup for someone to check, as a new uv does. It holds
# the key from 2026-04-07, fingerprint 7F38 BBB5 9D06 4DBC B3D8 4D72 5612 B364 6231 3325
GH_KEYRING="/etc/apt/keyrings/githubcli-archive-keyring.gpg"
GH_KEYRING_SHA256="6084d5d7bd8e288441e0e94fc6275570895da18e6751f70f057485dc2d1a811b"
GH_TMP="$(mktemp -d)" || die "could not make a temporary directory for the GitHub CLI key"
curl -fsSL -o "$GH_TMP/keyring.gpg" https://cli.github.com/packages/githubcli-archive-keyring.gpg || die "could not download the GitHub CLI key"
echo "${GH_KEYRING_SHA256}  ${GH_TMP}/keyring.gpg" | sha256sum -c - || die "the GitHub CLI key does not match its checksum"
sudo install -m 0755 -d /etc/apt/keyrings
sudo install -m 644 "$GH_TMP/keyring.gpg" "$GH_KEYRING" || die "could not install the GitHub CLI key"
rm -rf "$GH_TMP"
echo "deb [arch=$(dpkg --print-architecture) signed-by=${GH_KEYRING}] https://cli.github.com/packages stable main" | \
  sudo tee /etc/apt/sources.list.d/github-cli.list > /dev/null
sudo apt-get update
sudo apt-get install gh
# Each account logs in itself, so a token is never shared: gh auth login

# Add Docker's official GPG key:
sudo apt-get install ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc

# Add the repository to Apt sources:
# shellcheck disable=SC1091
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
  $(source /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

sudo groupadd docker
sudo usermod -aG docker "$USER"

sudo systemctl enable docker.service
sudo systemctl enable containerd.service

DATA_DIR="/media/linkside/hdd/data"
SCRATCH_DIR="/media/linkside/hdd/scratch"
CODE_DIR="/media/linkside/hdd/code"

sudo chown root:root /media/linkside/hdd
sudo chmod 755 /media/linkside/hdd

log_info "creating data area on HDD"
mkdir -p "$DATA_DIR"
sudo chown -R "$USER" "$DATA_DIR"
chmod 770 "$DATA_DIR"

log_info "creating code area on HDD"
mkdir -p "$CODE_DIR"
sudo chown -R "$USER" "$CODE_DIR"
chmod 770 "$CODE_DIR"

log_info "creating scratch area on HDD"
mkdir -p "$SCRATCH_DIR"
chown "$USER" -R "$SCRATCH_DIR"

log_info "creating user group hdd-data-read"
groupadd -f hdd-data-read
usermod -aG hdd-data-read "$USER"
sudo setfacl -m g:hdd-data-read:rx "$DATA_DIR"
sudo setfacl -d -m g:hdd-data-read:rx "$DATA_DIR"   # Default ACL for future files


log_info "creating user group hdd-data-write"
groupadd -f hdd-data-write
usermod -aG hdd-data-write "$USER"
sudo setfacl -m g:hdd-data-write:rwx "$DATA_DIR"
sudo setfacl -d -m g:hdd-data-write:rwx "$DATA_DIR"

log_info "creating user group hdd-code-read"
groupadd -f hdd-code-read
usermod -aG hdd-code-read "$USER"
sudo setfacl -m g:hdd-code-read:rx "$CODE_DIR"
sudo setfacl -d -m g:hdd-code-read:rx "$CODE_DIR"


log_info "creating user group hdd-code-write"
groupadd -f hdd-code-write
usermod -aG hdd-code-write "$USER"
sudo setfacl -m g:hdd-code-write:rwx "$CODE_DIR"
sudo setfacl -d -m g:hdd-code-write:rwx "$CODE_DIR"
