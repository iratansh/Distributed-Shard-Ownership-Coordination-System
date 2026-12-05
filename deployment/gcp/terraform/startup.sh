#!/bin/bash
# Startup script for dsoc node VMs (Ubuntu 24.04). Runs as root at every boot and is idempotent.
# All per-node settings come from instance metadata set by Terraform (main.tf).
set -euo pipefail

md() {
    curl -sf -H "Metadata-Flavor: Google" \
        "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"
}

# 1. Data disk: format it only if it has no filesystem yet, mount it at /var/lib/dsoc.
dev=/dev/disk/by-id/google-dsoc-data
if ! blkid "$dev" >/dev/null 2>&1; then
    mkfs.ext4 -q -m 0 -E lazy_itable_init=0,lazy_journal_init=0 "$dev"
fi
mkdir -p /var/lib/dsoc
uuid=$(blkid -s UUID -o value "$dev")
grep -q "$uuid" /etc/fstab || echo "UUID=$uuid /var/lib/dsoc ext4 defaults,nofail 0 2" >> /etc/fstab
mountpoint -q /var/lib/dsoc || mount /var/lib/dsoc
mkdir -p /var/lib/dsoc/data

# 2. Docker, from Ubuntu's archive (through Cloud NAT).
if ! command -v docker >/dev/null; then
    apt-get update -q
    DEBIAN_FRONTEND=noninteractive apt-get install -y -q docker.io
fi

# 3. Node configuration (docs/configuration.md). Members use GCE internal DNS names.
mkdir -p /etc/dsoc
{
    echo "node_id        = $(md dsoc-node-id)"
    echo "cluster_id     = $(md dsoc-cluster-id)"
    echo "peer_listen    = 0.0.0.0:7001"
    echo "client_listen  = 0.0.0.0:8001"
    echo "metrics_listen = 0.0.0.0:9001"
    echo "data_dir       = /var/lib/dsoc/data"
    echo "log_level      = info"
    md dsoc-members | tr ',' '\n' | sed 's/^/member = /'
    echo
} > /etc/dsoc/node.conf.new
mv /etc/dsoc/node.conf.new /etc/dsoc/node.conf

# 4. dsoc-run: pulls the current image and runs the node in the foreground, for systemd.
cat > /usr/local/bin/dsoc-run <<'RUN'
#!/bin/bash
set -euo pipefail
md() {
    curl -sf -H "Metadata-Flavor: Google" \
        "http://metadata.google.internal/computeMetadata/v1/instance/$1"
}
image=$(md attributes/dsoc-image)
registry=${image%%/*}
md service-accounts/default/token \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])' \
    | docker login -u oauth2accesstoken --password-stdin "https://$registry" >/dev/null
docker pull -q "$image"

# Format only while bootstrapping a new cluster, and only storage that does not exist yet.
# Otherwise a node with missing storage exits with status 1 and needs an operator
# (docs/operations.md): it must not rejoin with empty storage under its old identity.
args=()
if [ "$(md attributes/dsoc-bootstrap || echo false)" = "true" ] && [ -z "$(ls -A /var/lib/dsoc/data)" ]; then
    args+=(--format)
fi

docker rm -f dsoc-node >/dev/null 2>&1 || true
exec docker run --rm --name dsoc-node --network host --log-driver journald \
    -e DSOC_NODE_OPTS="-XX:MaxRAMPercentage=50 -Xlog:gc,safepoint:file=/var/lib/dsoc/gc.log:time,uptime:filecount=5,filesize=10m" \
    -v /var/lib/dsoc:/var/lib/dsoc -v /etc/dsoc:/etc/dsoc:ro \
    "$image" --config /etc/dsoc/node.conf "${args[@]}"
RUN
chmod 755 /usr/local/bin/dsoc-run

# 5. systemd unit. Exit status 78 means this node was removed from the group: do not restart
# it (ADR-0012). Anything else, including a missing image, is retried every 10 s.
cat > /etc/systemd/system/dsoc-node.service <<'UNIT'
[Unit]
Description=dsoc node
After=docker.service network-online.target
Requires=docker.service
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
ExecStart=/usr/local/bin/dsoc-run
ExecStop=/usr/bin/docker stop -t 20 dsoc-node
Restart=on-failure
RestartSec=10
RestartPreventExitStatus=78
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable dsoc-node.service
systemctl start dsoc-node.service
