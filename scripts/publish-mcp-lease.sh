#!/bin/sh
# Publish the MCP gateway as a Mycelium application service lease.
#
# The lease label comes from the Spore manifest's `[anycast]` table:
#   name = "mcp", kind = "mcp", ttl_secs = 240
# This keeps Loam's manifest as the single source of the logical name and lets
# existing mycelium-lease renew it without a second label mechanism.
set -eu
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
LEASER=${MYCELIUM_LEASE_BIN:-"$HOME/.local/bin/mycelium-lease"}
: "${MYCELIUM_LEASE_NODE_ID:?MYCELIUM_LEASE_NODE_ID is required}"
: "${MYCELIUM_LEASE_ENDPOINT:?MYCELIUM_LEASE_ENDPOINT is required}"
NODE_NAME=${MYCELIUM_LEASE_NODE_NAME:-$(hostname)}
exec "$LEASER" publish \
  --node-id "$MYCELIUM_LEASE_NODE_ID" \
  --manifest "$ROOT/deploy/spore.toml" \
  --endpoint "$MYCELIUM_LEASE_ENDPOINT" \
  --attribute healthz=/health \
  --attribute readyz=/health \
  --attribute protocol=2024-11-05 \
  --attribute "node_name=$NODE_NAME" \
  --ttl 240 \
  --every 80
