#!/bin/sh
# Roll back one step: stop the Loam gateway, restore the Node connector on 18796.
set -eu
ROOT=/home/ajmwagar/work/mcp-gateway-loam-1214/gateway
UNIT_DIR="$HOME/.config/systemd/user"
BACKEND_DROPIN="$UNIT_DIR/fpl-mcp-backend.service.d/60-loam-gateway-upstream.conf"

systemctl --user stop loam-mcp-gateway.service 2>/dev/null || true
rm -f "$BACKEND_DROPIN"
systemctl --user daemon-reload
systemctl --user restart fpl-mcp-backend.service
systemctl --user stop loam-mcp-loamd.service 2>/dev/null || true
sleep 1
curl -fsS http://127.0.0.1:18796/health >/dev/null
echo "rollback complete: Node connector owns 18796 again"
