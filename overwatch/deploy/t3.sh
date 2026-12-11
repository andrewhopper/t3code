#!/bin/bash
# T3 Code server (box B): runs T3 and relays its Overwatch agent to the node over the bus.
# Run as root:  OVERWATCH_WHEEL_URL=... NODE_IP=<node tailnet IP> overwatch/deploy/t3.sh
# Optional: NODE_NAME (ec2-claude), T3_REPO, T3_BRANCH.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
: "${NODE_IP:?node tailnet IP}"
export TS_HOSTNAME="${TS_HOSTNAME:-t3ow-t3}"
"$HERE/common.sh"
NODE_NAME="${NODE_NAME:-ec2-claude}"
T3_REPO="${T3_REPO:-https://github.com/andrewhopper/t3code.git}"
T3_BRANCH="${T3_BRANCH:-claude/t3code-on-overwatch}"
U=ubuntu; H=/home/$U

# The web build needs more than a t3.medium's RAM
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  grep -q /swapfile /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

npm i -g pnpm@12.14.0
[ -d $H/t3code ] || sudo -u $U -H git clone --depth 1 -b "$T3_BRANCH" "$T3_REPO" $H/t3code
sudo -u $U -H bash -lc "cd ~/t3code && pnpm install --frozen-lockfile && cd apps/web && pnpm run build"

cat > /etc/systemd/system/t3ow-t3.service <<U
[Unit]
Description=T3 Code server on Overwatch
After=network-online.target tailscaled.service
[Service]
User=$U
WorkingDirectory=$H/t3code/apps/server
Environment=HOME=$H
Environment=PATH=/usr/local/bin:/usr/bin:/bin
Environment=PYTHONPATH=/opt/t3ow/src
Environment="T3_OVERWATCH_BRIDGE_CMD=/opt/t3ow/bin/python -m t3_overwatch.bridge"
Environment=OVERWATCH_BUS_PUB=tcp://$NODE_IP:7701
Environment=OVERWATCH_BUS_SUB=tcp://$NODE_IP:7702
Environment=T3_OVERWATCH_NODE=$NODE_NAME
Environment=T3_OVERWATCH_ONLY=1
ExecStart=/usr/local/bin/node src/bin.ts serve --lan
Restart=on-failure
[Install]
WantedBy=multi-user.target
U
systemctl daemon-reload
systemctl enable --now t3ow-t3
echo "T3 on http://$(cat /etc/t3ow-tailscale-ip):3773"
echo "pair: sudo -u $U -H bash -lc 'cd ~/t3code/apps/server && node src/bin.ts pair --ttl 1h'"
