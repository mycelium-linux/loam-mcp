# Loam MCP gateway

Rust/tokio replacement ingress for the FPL Mycelium MCP endpoint at
`127.0.0.1:18796/mcp`, with native Director reads over a persistent Loam Soil
image and the existing Node connector behind it as a proxied fallback.

```text
MCP client / OAuth gateway
        │  POST /mcp  (stateless JSON-RPC, unchanged contract)
        ▼
loam-mcp-gateway (Rust/tokio)
  ├─ native: directors_list / directors_get / directors_inspect
  │     └─ loamd Unix IPC ── persistent Theseus Soil image (one Store)
  └─ proxy: every other tool/method verbatim ── existing MJS connector
                                                (moved to 127.0.0.1:18798)
```

No new MJS is written. The deployed connector stays the parity reference for
tools that are not migrated yet. Authorization for native reads goes through the
connector's own `tool_list` with the caller's identity/tenant/consent headers,
and the principal's Director allowlist is enforced in the gateway.

## Layout

- `src/` — gateway (`config.rs`, `loam.rs`, `directors.rs`, `main.rs`).
- `runtime/soil-image-theseus.py` — transport adapter for loamd's external
  image protocol. Starts the canonical Soil interpreter once with the harness
  preloaded; it is not a second evaluator.
- `deploy/` — image Spore manifest, gateway env, systemd units.
- `scripts/` — cutover, one-step rollback, shadow launcher, fallback backend,
  image ensure.
- `tests/parity.py` — live field-for-field parity gate against the connector.
- `tests/dispatch_write_proof.py` — writes and reads back a synthetic record
  through the live image (touches only `loam:gateway:synthetic`).
- `bench/bench.py` — same-call before/after benchmark.

## Run (shadow)

```sh
./scripts/start-shadow.sh          # gateway on 18797 -> connector on 18796
python3 tests/parity.py
python3 bench/bench.py
```

## Cutover / rollback

```sh
./scripts/cutover.sh               # gateway 18796 -> connector 18798 + loamd image
./scripts/rollback.sh              # stop gateway, connector owns 18796 again
```

Cutover and rollback are one step apart and keep the same MCP endpoint.

## Configuration

`~/.config/mycelium/loam-gateway.env` (see `deploy/loam-gateway.env`):

```text
LOAM_GATEWAY_LISTEN=127.0.0.1:18796
LOAM_GATEWAY_UPSTREAM=http://127.0.0.1:18798
LOAM_GATEWAY_SOCKET=/home/ajmwagar/.local/share/loam/loamd.sock
LOAM_GATEWAY_IMAGE=theseus
LOAM_GATEWAY_NATIVE=directors
LOAM_GATEWAY_MAX_CONCURRENCY=32
LOAM_GATEWAY_CONTROL_RESERVE=4
```

Control tools (`directors_*`, `agents_*`, `tasks_*`, `capabilities_*`, catalog)
use the full concurrency budget; data tools are bounded to `max - reserve`, so
data work cannot starve the reserved control plane. Saturation returns a typed
`429` busy error instead of queueing without bound.

## Performance note

The Soil JSON decoder is slow per lane record (`dm/lane-list-result` ~2s).
Native list reads raw record entry bodies (~70-105ms) and decodes JSON in Rust.
Single-director reads use `ds/get-at` + `dm/view-current-at` (~130ms) with a
500ms projection cache invalidated after proxied Director writes.
