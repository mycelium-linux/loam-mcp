#!/bin/sh
# Existing deployed Node connector, moved behind the Loam gateway as the
# proxied fallback for tools not yet migrated to native Loam handlers.
set -a
. "$HOME/.config/mycelium/mcp-backend.env"
set +a
MYCELIUM_MCP_PORT="${LOAM_FALLBACK_PORT:-18798}"
export MYCELIUM_MCP_PORT
exec /usr/bin/node "$HOME/.local/share/mycelium/mcp-src/integrations/mcp/mycelium-mcp.mjs" --http
