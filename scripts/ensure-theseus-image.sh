#!/bin/sh
# Idempotently ensure the persistent Theseus image exists in loamd.
set -eu
SOCKET=${LOAM_GATEWAY_SOCKET:-/home/ajmwagar/.local/share/loam/loamd.sock}
IMAGE=${LOAM_GATEWAY_IMAGE:-theseus}
SPORE=${THESEUS_IMAGE_SPORE:-/home/ajmwagar/work/mcp-gateway-loam-1214/gateway/deploy}
LOAMD=${LOAMD_BIN:-/home/ajmwagar/.local/bin/loamd-gateway}

mkdir -p "$(dirname "$SOCKET")" "$HOME/.local/state/loam/logs"
i=0
while ! "$LOAMD" ping --socket "$SOCKET" >/dev/null 2>&1; do
  i=$((i + 1))
  [ "$i" -ge 50 ] && { echo "loamd did not become ready at $SOCKET" >&2; exit 1; }
  sleep 0.1
done

if status=$("$LOAMD" image status "$IMAGE" --socket "$SOCKET" 2>/dev/null); then
  # A persisted image view survives a loamd restart, but the newly spawned
  # runtime starts unattached. `image status` still succeeds and reports
  # runtime.ok=false, so existence alone is not proof the image can serve.
  if printf '%s' "$status" | python3 -c 'import json,sys; data=json.load(sys.stdin); sys.exit(0 if data.get("data",{}).get("runtime",{}).get("ok") is True else 1)' 2>/dev/null; then
    echo "image $IMAGE already attached"
    exit 0
  fi
  echo "image $IMAGE exists but runtime is not attached; recycling" >&2
  "$LOAMD" image stop "$IMAGE" --socket "$SOCKET" >/dev/null 2>&1 || true
fi
"$LOAMD" image start "$SPORE" --id "$IMAGE" --socket "$SOCKET"
