#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

#
# Reclaim root-disk space on the hosted Linux Rust runner before the
# all-features build. The 145 GB root disk is shared by the restored Cargo
# cache, the all-features test binaries, and the Docker images that
# feature-tests pull (LocalStack); the margin has repeatedly shrunk to zero
# mid-extraction. This job only needs bash, Rust, protoc, clang-18, mold and
# Docker, so the preinstalled language toolchains it never uses are removed,
# and Docker image storage is moved onto the runner's separate ephemeral
# disk (/mnt) when one is present.
#

set -euo pipefail

echo "== disk before cleanup =="
df -h / /mnt 2>/dev/null || df -h /

# Preinstalled toolchains this job does not use. Paths follow the
# ubuntu-24.04 runner image layout; absent paths are skipped.
toolchain_paths=(
    /usr/local/lib/android
    /usr/share/dotnet
    /usr/share/swift
    /opt/ghc
    /usr/local/julia
    /usr/local/share/vcpkg
    /usr/local/share/chromium
    /usr/share/miniconda
    /opt/hostedtoolcache
    /opt/pipx
    /usr/local/share/powershell
    /usr/share/apache-maven-3.10.2
    /usr/share/gradle-9.9.3
    /home/linuxbrew
)
for path in "${toolchain_paths[@]}"; do
    if [ -e "$path" ]; then
        echo "removing $path"
        sudo rm -rf "$path"
    fi
done

echo "== disk after toolchain cleanup =="
df -h / /mnt 2>/dev/null || df -h /

# Docker images and containers are disposable within one job. Move Docker's
# data-root onto the ephemeral disk when /mnt is backed by a device separate
# from the root filesystem and has enough free space for the LocalStack
# image plus container writes. Runner VMs occasionally come without the
# ephemeral disk; the fallback keeps Docker on the root filesystem, which
# the toolchain reclamation above already relieves.
docker_data_root="$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || echo /var/lib/docker)"
mnt_required_kib=$((12 * 1024 * 1024))
if [ -d /mnt ] \
    && [ "$(stat -c '%d' /)" != "$(stat -c '%d' /mnt)" ] \
    && [ "$(df --output=avail -k /mnt | tail -1 | tr -d ' ')" -ge "$mnt_required_kib" ]; then
    echo "moving Docker data-root from ${docker_data_root} to /mnt/docker"
    sudo systemctl stop docker docker.socket containerd 2>/dev/null || true
    sudo mkdir -p /mnt/docker
    if [ -d "$docker_data_root" ]; then
        sudo cp -a "$docker_data_root/." /mnt/docker/
        sudo rm -rf "${docker_data_root:?}"/*
    fi
    sudo mkdir -p /etc/docker
    printf '{\n  "data-root": "/mnt/docker"\n}\n' | sudo tee /etc/docker/daemon.json > /dev/null
    sudo systemctl start docker
    docker info --format 'docker root dir: {{.DockerRootDir}}'
else
    echo "keeping Docker data-root at ${docker_data_root} (no usable ephemeral disk at /mnt)"
fi

echo "== disk after cleanup =="
df -h / /mnt 2>/dev/null || df -h /
