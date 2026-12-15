#!/bin/sh
# Cut over 127.0.0.1:18796 to the Loam gateway with one-step rollback.
#
# Before:  Node connector 18796
# After:   Loam gateway 18796 -> Node connector 18798 (proxy fallback)
#          loamd + persistent Theseus image own native Director reads.
set -eu
ROOT=/home/ajmwagar/work/mcp-gateway-loam-1214/gateway
UNIT_DIR="$HOME/.config/systemd/user"
BACKEND_DROPIN="$UNIT_DIR/fpl-mcp-backend.service.d/60-loam-gateway-upstream.conf"

mkdir -p "$UNIT_DIR" "$HOME/.local/share/loam" "$HOME/.local/state/loam/logs"
cp "$ROOT/deploy/loam-gateway.env" "$HOME/.config/mycelium/loam-gateway.env"
cp "$ROOT/deploy/systemd/loam-mcp-gateway.service" "$UNIT_DIR/"
cp "$ROOT/deploy/systemd/loam-mcp-loamd.service" "$UNIT_DIR/"

mkdir -p "$UNIT_DIR/fpl-mcp-backend.service.d"
cat > "$BACKEND_DROPIN" <<'EOF'
[Service]
# Loam gateway owns 18796; the existing connector remains as the proxied
# fallback for tools not yet migrated to native Loam handlers.
ExecStart=
ExecStart=/home/ajmwagar/work/mcp-gateway-loam-1214/gateway/scripts/run-backend-fallback.sh
EOF

systemctl --user daemon-reload
systemctl --user stop fpl-mcp-backend.service
systemctl --user start loam-mcp-loamd.service
"$ROOT/scripts/ensure-theseus-image.sh"
systemctl --user start fpl-mcp-backend.service
systemctl --user start loam-mcp-gateway.service
sleep 1

for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18796/health >/dev/null 2>&1 && curl -fsS http://127.0.0.1:18798/health >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done
curl -fsS http://127.0.0.1:18796/health >/dev/null
curl -fsS http://127.0.0.1:18798/health >/dev/null
echo "cutover complete: gateway 18796 -> connector 18798 + loamd image"
