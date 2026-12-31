#!/bin/bash
# Runs at each start of the VM. Mounts the shared disk, and installs MongoDB and the NFS server once.
set -euo pipefail
disk=/dev/disk/by-id/google-jfr-runs
blkid $disk || mkfs.ext4 -q -m 0 $disk
mkdir -p /mnt/disks/jfr
mountpoint -q /mnt/disks/jfr || mount -o discard $disk /mnt/disks/jfr
if [ ! -f /etc/apt/sources.list.d/mongodb-org-8.0.list ]; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get update
    apt-get install -y curl git gnupg nfs-kernel-server
    curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | gpg --dearmor --yes -o /usr/share/keyrings/mongodb-server-8.0.gpg
    echo "/mnt/disks/jfr 10.42.0.0/20(rw,sync,no_subtree_check,no_root_squash)" > /etc/exports
    echo "deb [ signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] http://repo.mongodb.org/apt/debian bookworm/mongodb-org/8.0 main" > /etc/apt/sources.list.d/mongodb-org-8.0.list
fi
if ! command -v mongod > /dev/null; then
    apt-get update
    apt-get install -y mongodb-org
fi
systemctl enable --now mongod
systemctl restart nfs-server
echo "startup done"
