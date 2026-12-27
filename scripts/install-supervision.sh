#!/bin/sh
# Install the Loam MCP gateway supervision units at *user* scope.
#
# The gateway runs as a user service, not a system service: it reads the
# per-user Mycelium credentials and the per-user loamd socket, and the fleet
# hosts enable login lingering so it survives reboot without a login session.
# The system-scope units historically kept in deploy/systemd/ are the shape
# this replaces; see docs/supervision.md for why user scope is the real one.
#
# Idempotent: re-running reinstalls identical units and restarts only what
# changed. Nothing here stops a healthy gateway unless its unit file changed.
#
# By default this installs unit files and reloads the manager but does NOT
# restart a running unit: a changed file takes effect at the next natural
# restart, and a serving gateway should not be blipped for a cosmetic edit.
# Pass --restart to restart the units whose files actually changed.
set -eu

RESTART=0
for arg in "$@"; do
  case "$arg" in
    --restart) RESTART=1 ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) printf 'error: unknown argument %s\n' "$arg" >&2; exit 2 ;;
  esac
done

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
USER_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
LEASE_ENV="${XDG_CONFIG_HOME:-$HOME/.config}/mycelium/mcp-lease.env"
UNITS="loam-mcp-gateway loam-mcp-loamd loam-mcp-lease"

say() { printf '%s\n' "$*"; }

fail() { printf 'error: %s\n' "$*" >&2; exit 1; }

[ "$(id -u)" != "0" ] || fail "install at user scope as the serving user, not as root"
command -v systemctl >/dev/null 2>&1 || fail "systemctl not found"

if [ ! -d "$USER_DIR" ]; then
  mkdir -p "$USER_DIR"
  say "created $USER_DIR"
fi

# The lease unit reads its node id and advertised endpoint from an env file.
# Without it the unit fails to start, so refuse to install it half-configured.
if [ ! -f "$LEASE_ENV" ]; then
  say "warning: $LEASE_ENV is missing; copying the example."
  say "warning: fill in MYCELIUM_LEASE_NODE_ID and MYCELIUM_LEASE_ENDPOINT,"
  say "warning: then run: systemctl --user restart loam-mcp-lease"
  mkdir -p "$(dirname "$LEASE_ENV")"
  cp "$ROOT/deploy/mcp-lease.env.example" "$LEASE_ENV"
  chmod 600 "$LEASE_ENV"
fi

changed=""
for unit in $UNITS; do
  src="$ROOT/deploy/systemd/user/$unit.service"
  [ -f "$src" ] || fail "missing unit file $src"
  dst="$USER_DIR/$unit.service"
  if [ -f "$dst" ] && cmp -s "$src" "$dst"; then
    say "unchanged $unit"
    continue
  fi
  cp "$src" "$dst"
  say "installed $unit"
  changed="$changed $unit"
done
# Drop-ins carry the memory containment added after the 2026-12-20 OOM loop.
# They live beside the unit so a fresh host gets the same containment.
for dropin in "$ROOT"/deploy/systemd/user/*.service.d/*.conf; do
  [ -e "$dropin" ] || continue
  # .../<unit>.service.d/<name>.conf -> <unit>
  dropin_dir=$(basename "$(dirname "$dropin")")
  unit=${dropin_dir%.service.d}
  [ "$unit" != "$dropin_dir" ] || continue
  case "$unit" in
    loam-mcp-*) ;;
    *) continue ;;
  esac
  name=$(basename "$dropin")
  dst_dir="$USER_DIR/$dropin_dir"
  dst="$dst_dir/$name"
  if [ -f "$dst" ] && cmp -s "$dropin" "$dst"; then
    say "unchanged $unit.d/$name"
    continue
  fi
  mkdir -p "$dst_dir"
  cp "$dropin" "$dst"
  say "installed $unit.d/$name"
  case " $changed " in
    *" $unit "*) ;;
    *) changed="$changed $unit" ;;
  esac
done

systemctl --user daemon-reload

# Restart only units whose files actually changed, and only when asked. A
# changed drop-in counts. Without --restart the new files take effect at the
# next natural restart, so a serving gateway is never blipped by accident.
for unit in $UNITS; do
  case " $changed " in
    *" $unit "*) changed_unit=yes ;;
    *) changed_unit= ;;
  esac
  if systemctl --user is-active --quiet "$unit"; then
    if [ -n "$changed_unit" ] && [ "$RESTART" = "1" ]; then
      say "restarting $unit (its unit files changed)"
      systemctl --user restart "$unit"
    elif [ -n "$changed_unit" ]; then
      say "$unit files changed; takes effect at its next restart (pass --restart to apply now)"
    else
      say "left $unit running"
    fi
  else
    say "starting $unit"
    systemctl --user start "$unit" || say "warning: $unit did not start"
  fi
  systemctl --user enable "$unit" >/dev/null 2>&1 || true
done

# Lingering is what makes user-scope supervision survive a reboot. Without it
# the units only run while a login session exists.
if command -v loginctl >/dev/null 2>&1; then
  state=$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null || echo unknown)
  if [ "$state" != "yes" ]; then
    say "warning: lingering is '$state'; the units will not survive a reboot."
    say "warning: enable it with: sudo loginctl enable-linger $(id -un)"
  else
    say "lingering enabled"
  fi
fi

say ""
say "verify:"
say "  systemctl --user status $UNITS"
say "  curl -fsS http://127.0.0.1:18805/healthz"

exit 0