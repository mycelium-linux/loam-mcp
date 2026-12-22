# Supervision

The Loam MCP gateway runs as a **systemd user service**, not a system service.
This is the shape that is actually deployed and the shape `deploy/systemd/user/`
reproduces. The older `deploy/systemd/*.service` files at the top of that
directory are system-scope and are kept only as history; they do not match what
runs.

## Why user scope

- The gateway reads per-user Mycelium credentials and the per-user `loamd`
  socket (`~/.local/share/loam/loamd.sock`).
- The persistent Theseus image is owned by a per-user `loamd-gateway`, started
  by `loam-mcp-loamd.service` with `--image-runtime`.
- The lease is published as the serving user's Mycelium node id.

User-scope units only survive a reboot if lingering is on:

```sh
loginctl show-user "$USER" -p Linger   # must be `yes`
sudo loginctl enable-linger "$USER"    # if it is not
```

`scripts/install-supervision.sh` checks this and warns rather than silently
leaving a host that dies on reboot.

## Units

| Unit | Role |
|---|---|
| `loam-mcp-gateway` | the Rust/tokio MCP ingress |
| `loam-mcp-loamd` | `loamd-gateway` hosting the persistent image, via `mcp-image-runtime` |
| `loam-mcp-lease` | publishes the Mycelium `mcp` anycast lease |

All three are `Restart=always`. The gateway adds `NoNewPrivileges=true` and
`OOMScoreAdjust=-700`.

## Install

```sh
scripts/install-supervision.sh
```

Idempotent. It reinstalls a unit only when the file differs, and restarts only
units whose file actually changed, so re-running it does not blip a healthy
gateway or drop a live image session.

## Configuration

The gateway reads `~/.config/mycelium/loam-gateway.env` and
`~/.config/mycelium/mcp-backend.env`. The lease reads
`~/.config/mycelium/mcp-lease.env` (see `deploy/mcp-lease.env.example`) so the
node id and advertised endpoint are not hardcoded in a unit file.

Note the deployed gateway binds `0.0.0.0:18805` and advertises that address on
its lease; the `127.0.0.1:18796` in the README's cutover description is the
historical connector handoff port, not the listen address.

## Memory containment

`loam-mcp-gateway.service.d/60-memory-cap.conf` sets `MemoryHigh=1G`,
`MemoryMax=2G`, `MemorySwapMax=256M`, added after the 2026-12-20 OOM loop.

Edit the file in the repo, not the running unit. `systemctl --user
set-property` writes a *runtime* shadow under
`/run/user/<uid>/systemd/user.control/` which is lost on reboot; the persistent
drop-in is what survives.

## Verify

```sh
systemctl --user status loam-mcp-gateway loam-mcp-loamd loam-mcp-lease
systemctl --user show loam-mcp-gateway -p NRestarts -p MemoryMax
curl -fsS http://127.0.0.1:18805/healthz
```

`NRestarts=0` with a long `ExecMainStartTimestamp` means it is stable, not
flapping.