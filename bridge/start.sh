#!/bin/bash
# Start cc-bridge with the user's Claude proxy in effect (hard guard inside
# bridge.py) and the VM egress proxy recorded for the image relay routes.
# The egress proxy value is captured from the shell env and never printed.
set -e
IMG_PROXY="${HTTPS_PROXY:-}"
cd ~/workspace/cc-bridge
# Restart semantics: stop any bridge already holding 8787 first, or the new
# process dies on bind and the old code keeps serving (bit us 2026-12-04).
pkill -f "python3 bridge.py" 2>/dev/null || true
sleep 1
CC_BRIDGE_IMG_PROXY="$IMG_PROXY" \
HTTPS_PROXY=http://127.0.0.1:7890 HTTP_PROXY=http://127.0.0.1:7890 \
https_proxy=http://127.0.0.1:7890 http_proxy=http://127.0.0.1:7890 \
NO_PROXY=localhost,127.0.0.1 no_proxy=localhost,127.0.0.1 \
python3 bridge.py >> bridge.log 2>&1 &
echo "bridge pid $!"
