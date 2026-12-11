#!/bin/bash
# Shared base for both boxes: Node, Tailscale, the Overwatch venv and t3_overwatch.
# Needs: OVERWATCH_WHEEL_URL, TS_HOSTNAME. Optional: AWS_REGION, TS_KEY_PARAM.
set -euo pipefail
: "${OVERWATCH_WHEEL_URL:?}" "${TS_HOSTNAME:?}"
AWS_REGION="${AWS_REGION:-us-east-1}"
TS_KEY_PARAM="${TS_KEY_PARAM:-/t3ow-proof/tailscale-auth-key}"
HERE="$(cd "$(dirname "$0")" && pwd)"
export DEBIAN_FRONTEND=noninteractive HOME="${HOME:-/root}"

apt-get update -y
apt-get install -y python3-venv python3-pip curl git jq xz-utils build-essential procps

# Node (T3 pins 26.13.1)
if [ "$(node --version 2>/dev/null)" != "v26.13.1" ]; then
  curl -fsSL https://nodejs.org/dist/v26.13.1/node-v26.13.1-linux-x64.tar.xz -o /tmp/node.txz
  tar -xJf /tmp/node.txz -C /usr/local --strip-components=1
fi

command -v tailscale >/dev/null || curl -fsSL https://tailscale.com/install.sh | sh

[ -x /opt/t3ow/bin/python ] || python3 -m venv /opt/t3ow
curl -fsSL "$OVERWATCH_WHEEL_URL" -o /tmp/overwatch_broker-0.2.0-py3-none-any.whl
/opt/t3ow/bin/pip install -q "/tmp/overwatch_broker-0.2.0-py3-none-any.whl[cli,node,ws,control]" boto3
install -d /opt/t3ow/src
cp -r "$HERE/../t3_overwatch" /opt/t3ow/src/

# Tailscale key from SSM, never echoed
if ! tailscale ip -4 >/dev/null 2>&1; then
  TSKEY=$(/opt/t3ow/bin/python -c "import boto3;print(boto3.client('ssm',region_name='$AWS_REGION').get_parameter(Name='$TS_KEY_PARAM',WithDecryption=True)['Parameter']['Value'])")
  tailscale up --authkey="$TSKEY" --hostname="$TS_HOSTNAME" --ssh=false
  unset TSKEY
fi
tailscale ip -4 | head -1 > /etc/t3ow-tailscale-ip
