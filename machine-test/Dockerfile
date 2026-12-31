# The throwaway VM's host: QEMU, the Ubuntu cloud image it boots and the
# Ansible that drives it. `uv run fryer-machine test` builds and runs it
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd

# The archive as it stood on this date, so every package, and every package
# it pulls in, is the version it was then, however often the image is rebuilt
ARG SNAPSHOT=20261215T000000Z
RUN apt-get update --snapshot "$SNAPSHOT" \
    && DEBIAN_FRONTEND=noninteractive apt-get install --yes --no-install-recommends \
        genisoimage \
        openssh-client \
        python3-venv \
        qemu-system-x86 \
        qemu-utils \
    && rm -rf /var/lib/apt/lists/*

# Ansible is the harness's, so it is pinned here, with every dependency's
# hash, and never enters uv.lock
COPY requirements.txt /opt/ansible/requirements.txt
RUN python3 -m venv /opt/ansible \
    && /opt/ansible/bin/pip install --no-cache-dir --require-hashes --only-binary :all: \
        --requirement /opt/ansible/requirements.txt
ENV PATH="/opt/ansible/bin:$PATH"

# A dated release, at the hash its SHA256SUMS gives, so the VM boots the same
# image until this line changes
ADD --checksum=sha256:ce8aacfc51dca2628edf87901336f21d0443bb9961d8523e727f33d76c2c77e2 \
    https://cloud-images.ubuntu.com/releases/noble/release-20261213/ubuntu-24.04-server-cloudimg-amd64.img \
    /opt/images/ubuntu-24.04.img

# Last, so a change to either leaves every layer above in the cache
COPY vm-test.sh playbook.yml /opt/machine-test/
ENTRYPOINT ["/opt/machine-test/vm-test.sh"]
