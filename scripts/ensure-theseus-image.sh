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

if "$LOAMD" image status "$IMAGE" --socket "$SOCKET" >/dev/null 2>&1; then
  echo "image $IMAGE already attached"
  exit 0
fi
"$LOAMD" image start "$SPORE" --id "$IMAGE" --socket "$SOCKET"
