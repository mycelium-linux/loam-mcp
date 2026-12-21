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
- `src/bin/mcp-image-runtime.rs` — native Rust transport runtime for loamd's
  external image protocol. Starts the canonical Soil interpreter once with the
  harness preloaded, loads `runtime/wit-projection.soil`, and restarts/reloads
  the child on exit. It is not a second evaluator.
- `legacy/soil-image-theseus.py` — retired Python transport kept only for
  provenance/rollback reference; it is not deployed or required.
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

### External MCP providers

The gateway can merge external Streamable HTTP MCP catalogs (for example the
`unibus-mcp` bridge that fronts Blender, Ghidra and SolidCraft, or a Beeper
Desktop MCP bridge) into its own `tools/list` and route their calls by tool
name. Configure a declarative `.soil` config image directory with
`LOAM_GATEWAY_CONFIG_IMAGE_DIR`:

```soil
(mcp-config
  (:id "studio-unibus")
  (:title "Unibus MCP")
  (:transport "http")
  (:url "http://unibus.myc:18791/mcp"))

(mcp-config
  (:id "beeper")
  (:title "Beeper Desktop")
  (:transport "http")
  (:url "http://100.108.9.93:18895/v0/mcp")
  (:prefix "beeper__")
  (:allow-principals "avery@fpl.dev")
  (:bearer-token-file "/home/ajmwagar/.config/mycelium/beeper-mcp.token"))
```

The gateway parses `*.soil` config images without evaluating code, caches the
merged catalog for `LOAM_GATEWAY_EXTERNAL_MCP_CACHE_MS` (default 15000), and
forwards matching `tools/call` requests to that upstream. Direct URLs can also
be supplied with `LOAM_GATEWAY_EXTERNAL_MCP_URLS` (legacy, unrestricted).

Provider options:

- `:prefix` prefixes upstream tool names (`beeper__search`, ...). Names
  containing `__` require `mcp:write` on the caller's token.
- `:allow-principals` restricts both catalog visibility and `tools/call` to the
  listed authenticated principals (comma/whitespace separated or a list).
  Empty/omitted means every authenticated `mcp:write` caller.
- `:bearer-token-file` (preferred) reads an upstream Bearer token from a
  protected file on each catalog/call request; `:bearer-token-env` reads it
  from the gateway environment. The gateway injects the Bearer header while
  keeping the credential out of agent-visible configuration.

### Local key authentication

For first-party clients on trusted Mycelium hosts (for example `mcp.myc` and
pi on a workstation), the gateway accepts a static bearer key in addition to
public OAuth. Configure these environment variables on the gateway:

```text
MYCELIUM_MCP_LOCAL_TOKEN=<random secret>
MYCELIUM_MCP_LOCAL_PRINCIPAL=avery@fpl.dev
# Optional; defaults are read from MYCELIUM_MCP_IDENTITIES for the principal.
MYCELIUM_MCP_LOCAL_SUBJECT=<oidc subject>
MYCELIUM_MCP_LOCAL_ISSUER=https://sso.fpl.dev
MYCELIUM_MCP_LOCAL_TENANT=fpl
MYCELIUM_MCP_LOCAL_SCOPES=mcp:read mcp:write mcp:desktop mcp:dispatch mcp:interrupt mcp:tasks:write mcp:tasks:sensitive
MYCELIUM_MCP_LOCAL_CLIENT=local-key
```

A matching `Authorization: Bearer <key>` is mapped to the same internal
identity headers produced by fpl-auth vouch; non-matching tokens still go
through normal OAuth vouch. Keep the key out of config files checked into git
and inject it from the service environment or a secret store.

## Performance note

The Soil JSON decoder is slow per lane record (`dm/lane-list-result` ~2s).
Native list reads raw record entry bodies (~70-105ms) and decodes JSON in Rust.
Single-director reads use `ds/get-at` + `dm/view-current-at` (~130ms) with a
500ms projection cache invalidated after proxied Director writes.

## WIT family projection (incremental migration)

The residual tool families are contracted under `wit/mcp-tools/families.wit`.
`scripts/gen-wit-contracts.py` generated the checked-in contracts from the live
MCP catalog snapshot; `src/wit.rs` decodes them at startup with `wit-parser` and
builds the MCP catalog from WIT docs/types (no hand-maintained duplicate table).

Enable families per environment (`LOAM_GATEWAY_WIT_FAMILIES`, comma-separated):

```text
desktops  desktops_list
vfs       vfs_list, vfs_stat, vfs_read   (write/upload/search/get/media proxy)
docs      docs_list, docs_read, sheets_read (writes proxy)
tasks     tasks_list, tasks_get, tasks_objective, tasks_manifest, tasks_stats (writes proxy)
```

`LOAM_GATEWAY_WIT_CATALOG=1` merges WIT-generated entries into `tools/list` for
enabled families. Every native call still authorizes through the connector's
`tool_list` with the caller's headers (cached), and WIT reads execute in the
persistent Loam Soil image via `runtime/wit-projection.soil`. Results are cached
for `LOAM_GATEWAY_WIT_CACHE_MS` (default 1000ms) and invalidated after any
proxied tool call. `tasks_list` projects the complete authorized Records book
through a bounded `mb list --all | jq` window, reports exact matched totals with
a true offset cursor (no 200-row prefix cutoff), and marks bounded-cap results
with `complete`/`continuation_required`. `tasks_stats` exposes existing `mb
stats`/`mb portfolio` counts; `tasks_move` is proxied to the connector's
within-Desktop native move path. Removing a family from `LOAM_GATEWAY_WIT_FAMILIES` and
restarting is the per-family rollback; `scripts/rollback.sh` remains full
rollback to the Node connector.

Gates:

```sh
python3 tests/wit_parity.py      # WIT catalog + per-tool parity vs connector
python3 bench/wit_bench.py       # p50/p95 per migrated tool (cold + warm)
```

## Automatic installed-Spore WIT projection

Every installed Spore component embeds its exported WIT. With
`LOAM_GATEWAY_INSTALLED_WIT=1` (default), the gateway scans
`LOAM_GATEWAY_INSTALLED_SPORE_ROOTS` (default `~/.local/share/fungos/spores`),
decodes each component's exported interfaces, and projects their functions as
MCP tools without a parallel manifest or per-tool adapter. The catalog is
rescanned live (`LOAM_GATEWAY_INSTALLED_WIT_CACHE_MS`, default 2000 ms), so
installing or updating a Spore does not restart the gateway or `loamd`.

Calls go through `LOAM_GATEWAY_PROVIDER_CALL_BIN` (default
`~/.local/bin/loam-provider-call`), which instantiates the provider with the
same host grants Loam uses (WASI p2, `soil:records`, `soil:vfs`, `soil:time`,
and `loam:plugin/ipc` when the manifest declares a sidecar) and invokes the
selected exported function. Sidecar IPC stays behind the WIT export; the
projector never names or calls a sidecar directly. Tool names follow
`<interface>_<function>` (with a leading interface prefix collapsed once), so
`marbles:tasks/tasks@0.1.0` exports `tasks_list`, `tasks_get`, ..., and
`mycelium:projects/projects@0.1.0` exports `projects_list_projects`, etc.

Installed providers live alongside Projects in the same root and lifecycle:

```text
dev.fungos.marbles           marbles:tasks/tasks@0.1.0
dev.mycelium.projects        mycelium:projects/projects@0.1.0
dev.fungos.vfs-provider      vfs:vfs/vfs@0.1.0
dev.fungos.loam-ipc-provider loam:ipc/loam@0.1.0
```

`tasks_*` now comes from the installed Marbles Spore; the hand-written tasks
family is disabled (`LOAM_GATEWAY_WIT_FAMILIES` omits `tasks`) and remains only
as a rollback path.

## Live image REPL and codemode over MCP

The `loam` family exposes direct, dispatch-free access to live Soil images held
by `loamd`:

- `loam_images_list` — list live images and their roots/principal context.
- `loam_image_plan` — validate and plan a Spore manifest before starting it.
- `loam_image_start` — create and start a new live image from a Spore manifest
  path, with an optional new image id and host execution context.
- `loam_image_stop` — stop and remove one live image by id.
- `loam_image_attach` — attach to (inspect) one live image and return its view,
  runtime status, loaded sources, and available REPL/codemode helpers. Attachment
  is stateless because the image keeps running in `loamd`.
- `loam_image_read` — read a relative workspace file through the image's
  `codemode/read-file` helper.
- `loam_image_edit` — write a relative workspace file live through the image's
  `codemode/write-file` helper; returns image, path, byte count, and actor.
- `loam_image_eval` — evaluate one bounded Soil form in the persistent image
  REPL/codemode session. State and definitions persist; helpers include
  `codemode/read-file`, `codemode/write-file`, `codemode/exec`, `codemode/reload`,
  `codemode/list-artifacts`, and `codemode/done`.

Image lifecycle tools use the existing loamd control protocol
(`image-plan`, `image-start`, `image-stop`). `LOAM_GATEWAY_SPORE_ROOTS`
(colon-separated absolute paths on the gateway host) can restrict which Spore
manifest directories `loam_image_plan` and `loam_image_start` may read.

All image tools authorize against the caller's OAuth scopes and approved consent:
attach/list/read are read operations, while edit/eval require write consent.
Paths are relative to the image workspace and refuse parent traversal. These
calls go straight to the image through `loamd`; no agent dispatch is needed.

Remaining proxied paths are explicit: mutating tools (idempotency/sensitive/
write gates), agents/providers/journals families (signed delegation and fleet
state), and vfs transfer/media tools. The Soil image is still hosted through
loamd's external source-image runtime rather than the compiled in-process WASM
image.

## Federated spore routing and Mycelium anycast

Every gateway can expose the union of the Spore catalogs advertised by other
MCP gateways and forward a `tools/call` to a peer that actually hosts the
requested Spore. Discovery reads fresh `kind: mcp` application leases from
`mycelium services --json`; static peers are supported for bootstrapping and
tests.

```text
LOAM_GATEWAY_SERVICE_DISCOVERY=1
LOAM_GATEWAY_DISCOVERY_BIN=/home/ajmwagar/.mycelium/bin/mycelium
LOAM_GATEWAY_NODE_ID=<this node id>
LOAM_GATEWAY_ADVERTISE_URL=http://<mesh-ip>:18805
LOAM_GATEWAY_PEER_URLS=http://peer-a:18805,http://peer-b:18805
LOAM_GATEWAY_PEER_REFRESH_MS=10000
LOAM_GATEWAY_PEER_TOKEN=<fallback: MYCELIUM_MCP_LOCAL_TOKEN>
# Set to 0 on a connector that has no local live Loam image and should forward
# image tools to a peer that does.
LOAM_GATEWAY_LOAM_IMAGE=1
```

Each peer fetch uses `tools/list` with the internal
`x-loam-local-catalog: 1` marker so the response is that peer's local catalog,
not a recursive catalog union. `tools/call` forwards the original request and
caller bearer to a healthy owner peer; a forwarded request carries
`x-loam-federation-hop: 1` and is never forwarded again, so a missing or
unreachable owner fails closed instead of looping.

The gateway's own lease comes from the Spore manifest `[anycast]` table in
`deploy/spore.toml` (`name = "mcp"`, `kind = "mcp"`) and is renewed with the
existing Loam/Mycelium lease publisher:

```sh
MYCELIUM_LEASE_NODE_ID=<node-id> \
MYCELIUM_LEASE_ENDPOINT=http://<mesh-ip>:18805 \
MYCELIUM_LEASE_NODE_NAME=<host> \
scripts/publish-mcp-lease.sh
```

Palisade's `mycelium_service_discovery` + `mcp_failover` features can then point
`mcp.myc` at the local gateway first and fail over to a healthy, protocol-
compatible `mcp` lease on another node while preserving the caller's
`Authorization` header.
## Spore Store tools

When a signed Spore Store service is available, the gateway exposes native
`store_*` tools in `tools/list` (no proxy hop):

- `store_catalog` — list/search the signed catalog with available/installed/update state.
- `store_search` — use the Store service's own ranked search.
- `store_installed` — list Spores installed on this host.
- `store_plan` — read the classified update plan (`live`/`restart`/`consent`/`system`/`hold`).
- `store_reviews` — read digest-bound ratings and comments for one Spore build.
- `store_review_add` — post/edit a digest-bound review or comment as the calling principal (requires `mcp:write`).
- `store_install` — install or update one Spore by id through the host's `soil install` authority (requires `mcp:write`).

Configure the Store service base URL with `LOAM_GATEWAY_STORE_URL` (default
`http://127.0.0.1:8800`). The Store remains the authority for signature and
package verification; the MCP tools only call its loopback API and forward the
caller's `x-mycelium-principal` header for review attribution.
