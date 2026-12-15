#!/bin/sh
# Run the gateway on 18797 in front of the live connector on 18796.
set -eu
ROOT=/home/ajmwagar/work/mcp-gateway-loam-1214/gateway
set -a
. /home/ajmwagar/.config/mycelium/mcp-backend.env
set +a
LOAM_GATEWAY_LISTEN=127.0.0.1:18797 \
LOAM_GATEWAY_UPSTREAM=http://127.0.0.1:18796 \
LOAM_GATEWAY_SOCKET=${LOAM_GATEWAY_SOCKET:-/home/ajmwagar/.local/share/loam/loamd.sock} \
LOAM_GATEWAY_IMAGE=theseus \
LOAM_GATEWAY_NATIVE=directors \
exec "$ROOT/target/release/loam-mcp-gateway"
