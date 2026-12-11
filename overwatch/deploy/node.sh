#!/bin/bash
# Execution node (box A): bus, overwatchd, Claude via ACP, control API, console, bus tap.
# Run as root from a checkout of this repo:
#   OVERWATCH_WHEEL_URL=... VIEWER_TGZ_URL=... overwatch/deploy/node.sh
# Needs: OVERWATCH_WHEEL_URL, VIEWER_TGZ_URL (the overwatch repo's viewer/ as a tarball).
# Optional: NODE_NAME (ec2-claude), ANTHROPIC_KEY_PARAM (/app/ai/anthropic_api_key).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
: "${VIEWER_TGZ_URL:?}"
export TS_HOSTNAME="${TS_HOSTNAME:-t3ow-claude-node}"
"$HERE/common.sh"
AWS_REGION="${AWS_REGION:-us-east-1}"
NODE_NAME="${NODE_NAME:-ec2-claude}"
ANTHROPIC_KEY_PARAM="${ANTHROPIC_KEY_PARAM:-/app/ai/anthropic_api_key}"
IP=$(cat /etc/t3ow-tailscale-ip)
U=ubuntu; H=/home/$U; CFG=$H/.config/overwatch

apt-get install -y valkey-server
systemctl enable --now valkey-server
npm install -g @agentclientprotocol/claude-agent-acp@0.117.0
install -d -o $U -g $U $H/workspace $H/ow-home $H/viewer
install -d -o $U -g $U -m 700 $H/.config $CFG

# Claude's key from SSM, never echoed
/opt/t3ow/bin/python -c "import boto3;v=boto3.client('ssm',region_name='$AWS_REGION').get_parameter(Name='$ANTHROPIC_KEY_PARAM',WithDecryption=True)['Parameter']['Value'];open('/etc/t3ow-claude.env','w').write('ANTHROPIC_API_KEY='+v+'\n')"
chown $U:$U /etc/t3ow-claude.env && chmod 600 /etc/t3ow-claude.env

# Console token: made once, kept on the box
[ -s $CFG/console-token ] || head -c 24 /dev/urandom | base64 | tr -d '/+=' > $CFG/console-token
chmod 600 $CFG/console-token
printf 'apiVersion: overwatch/v1\nkind: Node\nspec:\n  control:\n    url: valkey://127.0.0.1:6379\n' > $CFG/node.yml
chown -R $U:$U $CFG

# Console (overwatch viewer) with the control API routed through its own origin at /ctl
curl -fsSL "$VIEWER_TGZ_URL" | tar -xz -C $H/viewer --strip-components=1
grep -q "'/ctl'" $H/viewer/vite.config.ts || sed -i "s|    strictPort: false,|    strictPort: false,\n    proxy: { '/ctl': { target: 'http://$IP:8787', changeOrigin: true, rewrite: (p) => p.replace(/^\\\\/ctl/, '') } },|" $H/viewer/vite.config.ts
chown -R $U:$U $H/viewer
sudo -u $U -H bash -lc "cd ~/viewer && npm install --no-audit --no-fund"

unit() { cat > "/etc/systemd/system/$1.service"; }
unit t3ow-bus <<U
[Unit]
Description=Overwatch bus for T3
After=network-online.target tailscaled.service
[Service]
User=$U
ExecStart=/opt/t3ow/bin/ow-broker broker --no-fifo --pub-endpoint tcp://0.0.0.0:7701 --sub-endpoint tcp://0.0.0.0:7702
Restart=always
[Install]
WantedBy=multi-user.target
U
unit t3ow-overwatchd <<U
[Unit]
Description=overwatchd (node daemon)
After=valkey-server.service
[Service]
User=$U
Environment=OVERWATCH_HOME=$H/ow-home OVERWATCH_NODE_CONFIG=$CFG/node.yml
ExecStart=/opt/t3ow/bin/overwatchd -v
Restart=always
[Install]
WantedBy=multi-user.target
U
unit t3ow-exec-node <<U
[Unit]
Description=T3 execution node (spawns Claude via ACP)
After=t3ow-bus.service t3ow-overwatchd.service
[Service]
User=$U
WorkingDirectory=$H/workspace
EnvironmentFile=/etc/t3ow-claude.env
Environment=OVERWATCH_HOME=$H/ow-home PYTHONPATH=/opt/t3ow/src OVERWATCH_HOOK_CMD=/opt/t3ow/bin/ow-broker-hook PATH=/usr/local/bin:/usr/bin:/bin HOME=$H
ExecStart=/opt/t3ow/bin/python -m t3_overwatch.exec_node --name $NODE_NAME --workspace $H/workspace --pub tcp://127.0.0.1:7701 --sub tcp://127.0.0.1:7702 -- /usr/local/bin/claude-agent-acp
Restart=always
[Install]
WantedBy=multi-user.target
U
unit t3ow-control <<U
[Unit]
Description=Overwatch control API
After=network-online.target valkey-server.service
[Service]
User=$U
ExecStart=/opt/t3ow/bin/overwatch-control serve --url valkey://127.0.0.1:6379 --host $IP --port 8787 --token-file $CFG/console-token --cors-origin http://$IP:3456
Restart=on-failure
[Install]
WantedBy=multi-user.target
U
unit t3ow-viewer <<U
[Unit]
Description=Overwatch console
After=t3ow-control.service
[Service]
User=$U
WorkingDirectory=$H/viewer
Environment=HOME=$H PATH=/usr/local/bin:/usr/bin:/bin OVERWATCH_EVENTS_DIR=$H/ow-home/events OVERWATCH_LOG_DIR=$H/ow-home/events VITE_CONTROL_API=http://$IP:3456/ctl/api/v1
ExecStart=/usr/local/bin/npx vite --host 0.0.0.0 --port 3456
Restart=on-failure
[Install]
WantedBy=multi-user.target
U
unit t3ow-bustap <<U
[Unit]
Description=Live view of raw Overwatch bus traffic
After=t3ow-bus.service
[Service]
User=$U
Environment=PYTHONPATH=/opt/t3ow/src
ExecStart=/opt/t3ow/bin/python -m t3_overwatch.bus_tap --sub tcp://127.0.0.1:7702 --host $IP --port 7711
Restart=on-failure
[Install]
WantedBy=multi-user.target
U
systemctl daemon-reload
systemctl enable --now t3ow-bus t3ow-overwatchd t3ow-control
sleep 3
systemctl enable --now t3ow-exec-node t3ow-viewer t3ow-bustap
systemctl restart t3ow-overwatchd t3ow-exec-node
echo "node ready on $IP: console :3456, bus :7701/7702, bus tap :7711, control API $IP:3456/ctl/api/v1"
