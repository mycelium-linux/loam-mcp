#!/usr/bin/env node
/**
 * Single MCP public origin gate for `mcp.fpl.dev`.
 *
 * This is not a new control plane. It forwards the existing MCP/OAuth HTTP
 * contract to an origin chosen from gateway `/health` truth:
 *   - OAuth state endpoints are pinned to the primary, always;
 *   - read-class `/mcp` (directors_list/get/inspect, auth_whoami,
 *     tools/list, ping, plus session-establish initialize /
 *     notifications/initialized) goes
 *     to the least-loaded capable origin by health `load.v1` weight
 *     (shed last), with bounded per-attempt timeout and retry to the next
 *     origin only on transport failure, HTTP 429/502/503/504, or JSON-RPC
 *     -32011/-32012 (busy/deadline) / -32002 (dependency_unavailable,
 *     e.g. fpl-auth vouch down — 2026-12-26 flap; the gateway emits it
 *     as HTTP 503 today, which already retries, this covers a 200-body
 *     wrapping) — reads and session-establish are
 *     replay-safe (2026-12-26 soak: init on primary + tool call on pris
 *     split worked all soak; pinning init to a restarting primary was
 *     the one 503, seq97 notifications/initialized primary_unavailable);
 *   - every other `/mcp` call (writes/effectful/unknown) is single-attempt
 *     on the primary, or on the best compatible standby only when the
 *     primary is unhealthy. Writes are never replayed to a second origin.
 * A standby must be healthy and compat-exact (catalog signature/protocol/
 * version) to receive any `/mcp` traffic; for read routing it must also
 * not report `load.capable=false` (native directors + Loam image). An
 * origin with no load signal (old gateway) ranks unknown mid-pack
 * (weight 500, capable unknown) below known-capable origins.
 * When no compatible standby exists, `/mcp` still tries the primary even
 * if the last health probe timed out; a transient probe timeout must not
 * break a live gateway.
 *
 * Env: MCP_FAILOVER_PRIMARY, MCP_FAILOVER_STANDBY (legacy single),
 * MCP_FAILOVER_STANDBYS (comma list, `name=url` or bare url),
 * MCP_FAILOVER_READ_TIMEOUT_MS (default 10000),
 * MCP_FAILOVER_PRIMARY_BIAS (default 50 permille, anti-flap).
 */
import * as http from "node:http";
import { pathToFileURL, fileURLToPath } from "node:url";
import { realpathSync } from "node:fs";

const HOST = process.env.MCP_FAILOVER_HOST || "127.0.0.1";
const PORT = Number(process.env.MCP_FAILOVER_PORT || 18005);
const PUBLIC_HOST = process.env.MCP_FAILOVER_PUBLIC_HOST || "mcp.fpl.dev";
const PRIMARY = parseOrigin(process.env.MCP_FAILOVER_PRIMARY || "http://127.0.0.1:18805", "primary");
const STANDBYS = parseStandbys(process.env.MCP_FAILOVER_STANDBYS, process.env.MCP_FAILOVER_STANDBY);
const ORIGINS = [PRIMARY, ...STANDBYS].filter(Boolean);
const HEALTH_INTERVAL_MS = Number(process.env.MCP_FAILOVER_HEALTH_INTERVAL_MS || 2000);
const HEALTH_TIMEOUT_MS = Number(process.env.MCP_FAILOVER_HEALTH_TIMEOUT_MS || 1500);
const MAX_BODY = Number(process.env.MCP_FAILOVER_MAX_BODY || 16 * 1024 * 1024);
const FAIL_THRESHOLD = Number(process.env.MCP_FAILOVER_FAIL_THRESHOLD || 3);
const PROMOTE_THRESHOLD = Number(process.env.MCP_FAILOVER_PROMOTE_THRESHOLD || 2);
const READ_TIMEOUT_MS = Number(process.env.MCP_FAILOVER_READ_TIMEOUT_MS || 10000);
const PRIMARY_BIAS = Number(process.env.MCP_FAILOVER_PRIMARY_BIAS || 50);
const REQUIRED_PROTOCOL = process.env.MCP_FAILOVER_REQUIRED_PROTOCOL || "2024-11-05";
const OAUTH_STATE_PATHS = new Set(["/authorize", "/oauth/callback", "/consent", "/token", "/register", "/revoke"]);
// auth_whoami is a pure identity read (gateway classifies it
// identity/whoami/read); it was single-attempt on primary during the
// 2026-12-26 vouch flap, so a dead vouch path there failed whoami
// even when another origin could serve it.
const READ_ONLY_TOOLS = new Set(["directors_list", "directors_get", "directors_inspect", "auth_whoami"]);
// Read-class = routable + retryable: true reads plus session-establish.
// initialize/notifications/initialized carry no tool effect and no OAuth
// state; a retry after transport/503/busy just establishes the session on
// the next origin (session split across origins proven in the soak).
// Every other notification/method stays effectful-class below.
const ROUTABLE_METHODS = new Set(["tools/list", "ping", "initialize", "notifications/initialized"]);
const RETRYABLE_STATUS = new Set([429, 502, 503, 504]);
const RETRYABLE_RPC = new Set([-32011, -32012, -32002]); // busy/deadline/dependency_unavailable

function parseOrigin(value, name) {
  if (!value) return null;
  let url;
  try { url = new URL(String(value)); } catch { throw new Error(`${name} origin is not a URL`); }
  if (!["http:", "https:"].includes(url.protocol)) throw new Error(`${name} origin must be http(s)`);
  return { name, url: url.toString().replace(/\/$/, "") };
}

export function parseStandbys(list, legacySingle) {
  const entries = String(list || "").split(",").map((s) => s.trim()).filter(Boolean);
  if (!entries.length && legacySingle) entries.push(String(legacySingle).trim());
  const seen = new Set(["primary"]);
  return entries.map((entry, index) => {
    const eq = entry.indexOf("=");
    const named = eq > 0 && !entry.slice(0, eq).includes("://");
    const name = named ? entry.slice(0, eq).trim() : (entries.length === 1 ? "standby" : `standby${index + 1}`);
    if (!name || seen.has(name)) throw new Error(`duplicate or empty standby name: ${name}`);
    seen.add(name);
    return parseOrigin(named ? entry.slice(eq + 1).trim() : entry, name);
  });
}

/** Read-class (routable/retryable) classification of an `/mcp` JSON-RPC
 * body: read-only tools/methods + session-establish. Anything
 * unparseable or unlisted is effectful: single-attempt, never replayed. */
export function isRoutableMcp(body) {
  let request;
  try { request = JSON.parse(body.toString("utf8")); } catch { return false; }
  if (!request || typeof request !== "object" || Array.isArray(request)) return false;
  if (ROUTABLE_METHODS.has(request.method)) return true;
  return request.method === "tools/call" && READ_ONLY_TOOLS.has(request.params?.name);
}

/** Back-compat alias (pre session-establish name). */
export const isReadOnlyMcp = isRoutableMcp;

/** Retryable read failure: busy/deadline/dependency, never auth or
 * validation outcomes (deterministic on every origin). */
export function isRetryableRead(status, body) {
  // Auth negatives are deterministic on every origin: never retry,
  // even if the body carries a retryable-looking RPC code.
  if (status === 401 || status === 403) return false;
  if (RETRYABLE_STATUS.has(status)) return true;
  if (status !== 200) return false;
  try {
    const value = JSON.parse(body.toString("utf8"));
    return RETRYABLE_RPC.has(value?.error?.code);
  } catch { return false; }
}

const health = new Map();

function mark(origin, ok, detail = null, statefulReady = undefined, compat = undefined, load = undefined) {
  if (!origin) return;
  const previous = health.get(origin.name);
  const next = {
    ok: previous ? previous.ok === true : ok,
    at: Date.now(),
    detail: ok ? null : detail,
    fails: ok ? 0 : (previous?.fails || 0) + 1,
    streak: ok && previous && previous.ok === false ? (previous.streak || 0) + 1 : 0,
    statefulReady: statefulReady === undefined
      ? (previous ? previous.statefulReady !== false : true)
      : statefulReady,
    compat: compat === undefined ? (previous?.compat || null) : compat,
    load: load === undefined ? (previous?.load || null) : load,
    originHealthy: ok,
  };
  if (ok && previous && previous.ok === false) next.ok = next.streak >= PROMOTE_THRESHOLD;
  if (!ok && previous && previous.ok === true) next.ok = next.fails < FAIL_THRESHOLD;
  if (previous && previous.ok !== next.ok) {
    console.error(`origin ${origin.name} ${next.ok ? "serving" : "withdrawn"}${next.detail ? ` (${next.detail})` : ""} after ${next.fails || next.streak} probe(s)`);
  }
  health.set(origin.name, next);
}

function compatibilityOf(body) {
  const nested = body?.compat || body?.backend?.compat || null;
  const protocol = nested?.protocol || (typeof body?.protocol === "string" ? body.protocol : null);
  const version = nested?.version || (typeof body?.version === "string" ? body.version : null);
  const catalogSignature = nested?.catalog_signature || body?.catalog_signature || null;
  if (!protocol && !version && !catalogSignature) return null;
  return { protocol: protocol || null, version: version || null, catalog_signature: catalogSignature || null };
}

export function parseLoad(body) {
  const load = body?.load;
  if (!load || typeof load !== "object") return null;
  const weight = Number(load.weight_permille);
  return {
    weight: Number.isFinite(weight) ? Math.min(1000, Math.max(0, weight)) : 500,
    shed: load.shed === true,
    known: load.known !== false,
    capable: load.capable === true ? true : load.capable === false ? false : null,
  };
}

async function probe(origin) {
  if (!origin) return;
  try {
    const response = await fetch(`${origin.url}/health`, {
      headers: { accept: "application/json" },
      signal: AbortSignal.timeout(HEALTH_TIMEOUT_MS),
    });
    const text = await response.text();
    let body = {};
    try { body = JSON.parse(text); } catch {}
    const ok = response.ok && body.ok === true && body.ready !== false;
    const statefulReady = body.stateful_ready === false ? false : body.stateful_ready === true ? true : undefined;
    const compat = compatibilityOf(body);
    mark(origin, ok, ok ? null : `${response.status} ${text.slice(0, 120)}`, statefulReady, compat, parseLoad(body));
  } catch (error) {
    mark(origin, false, String(error?.message || error).slice(0, 160));
  }
}

function healthy(origin, entries = health) {
  if (!origin) return false;
  return entries.get(origin.name)?.ok === true;
}

function statefulCapable(origin) {
  const entry = origin ? health.get(origin.name) : null;
  return Boolean(entry?.ok === true && entry?.statefulReady !== false && entry?.originHealthy === true);
}

function compatible(origin, entries = health, primary = PRIMARY) {
  if (!origin) return false;
  if (origin === primary) return true;
  const a = entries.get(primary.name)?.compat;
  const b = entries.get(origin.name)?.compat;
  // Lane D 2026-12-23: health qualification is exact, not protocol-only.
  // Both origins must advertise a catalog_signature and it must match;
  // missing signature = fail closed (pris empty-grant flap).
  if (!a?.catalog_signature || !b?.catalog_signature) return false;
  if (a.catalog_signature !== b.catalog_signature) return false;
  if (!a.protocol || !b.protocol || a.protocol !== b.protocol) return false;
  if (a.protocol !== REQUIRED_PROTOCOL) return false;
  if (a.version && b.version && a.version !== b.version) return false;
  return true;
}

/** Least-loaded first: capable-known before capable-unknown, shed last,
 * then weight descending (primary gets a small anti-flap bias). */
export function orderReadOrigins(origins, entries, primary, bias = PRIMARY_BIAS) {
  const rank = (origin) => {
    const load = entries.get(origin.name)?.load || null;
    return {
      capable: load?.capable === true ? 0 : load?.capable === false ? 2 : 1,
      shed: load?.shed ? 1 : 0,
      weight: (load?.known === false ? 500 : load?.weight ?? 500)
        + (origin === primary ? bias : 0),
    };
  };
  return [...origins].sort((a, b) => {
    const ra = rank(a);
    const rb = rank(b);
    return ra.capable - rb.capable || ra.shed - rb.shed || rb.weight - ra.weight;
  });
}

function summarise(origin) {
  if (!origin) return { configured: false };
  const entry = health.get(origin.name);
  return {
    configured: true,
    ok: entry?.ok === true,
    checked_ms_ago: entry ? Date.now() - entry.at : null,
    detail: entry?.detail || null,
    compatible_with_primary: origin === PRIMARY ? true : compatible(origin),
    catalog_signature: entry?.compat?.catalog_signature || null,
    load: entry?.load || null,
  };
}

function originsSummary() {
  return {
    primary: summarise(PRIMARY),
    standby: summarise(STANDBYS[0] || null),
    standbys: Object.fromEntries(STANDBYS.map((origin) => [origin.name, summarise(origin)])),
  };
}

/** Stateful election: primary, else best compatible standby. */
function elected(entries = health) {
  if (healthy(PRIMARY, entries)) return PRIMARY;
  return orderReadOrigins(
    STANDBYS.filter((origin) => healthy(origin, entries) && compatible(origin, entries)),
    entries, PRIMARY,
  )[0] || null;
}

export function routesFor(pathname, routable = false, entries = health) {
  // OAuth state writes and token/consent endpoints exist only on the primary.
  if (OAUTH_STATE_PATHS.has(pathname)) {
    if (!PRIMARY) return { chosen: null, attempts: [], pinned: true };
    // Probe timeout is not proof the request path is dead: try the
    // primary; a real fetch failure returns typed 503.
    return { chosen: PRIMARY, attempts: [PRIMARY], pinned: true, probeTimedOut: !healthy(PRIMARY, entries) };
  }
  if (pathname === "/mcp" && routable) {
    // Eligible: primary always (last resort even if probe-shed/down),
    // standbys only healthy + compat-exact + not incapable.
    const standbys = STANDBYS.filter((origin) =>
      healthy(origin, entries) && compatible(origin, entries)
      && entries.get(origin.name)?.load?.capable !== false);
    const pool = healthy(PRIMARY, entries) ? [PRIMARY, ...standbys] : standbys;
    const attempts = orderReadOrigins(pool, entries, PRIMARY);
    if (!healthy(PRIMARY, entries) && PRIMARY) attempts.push(PRIMARY);
    if (!attempts.length) return { chosen: null, attempts: [], pinned: true };
    return {
      chosen: attempts[0],
      attempts,
      pinned: true,
      readOnly: true,
      routable: true,
      probeTimedOut: !healthy(PRIMARY, entries) && attempts[0] === PRIMARY,
    };
  }
  if (pathname === "/mcp") {
    // Effectful: single attempt, never replayed. Primary unless unhealthy,
    // then best compatible standby, else primary (probe timeout is not
    // proof the request path is dead).
    if (healthy(PRIMARY, entries)) return { chosen: PRIMARY, attempts: [PRIMARY], pinned: true };
    const standby = elected(entries);
    if (standby && standby !== PRIMARY) return { chosen: standby, attempts: [standby], pinned: true };
    if (PRIMARY) return { chosen: PRIMARY, attempts: [PRIMARY], pinned: true, probeTimedOut: true };
    return { chosen: null, attempts: [], pinned: true };
  }
  const pickNow = elected(entries);
  if (!pickNow) return { chosen: null, attempts: [], pinned: false };
  const attempts = [pickNow, ...ORIGINS.filter((origin) =>
    origin !== pickNow && healthy(origin, entries) && compatible(origin, entries))];
  return { chosen: pickNow, attempts, pinned: false };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY) {
        req.destroy();
        reject(new Error("request body too large"));
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

async function forward(origin, req, body, timeoutMs) {
  const headers = {};
  for (const [key, value] of Object.entries(req.headers)) {
    if (["host", "content-length", "connection", "transfer-encoding"].includes(key.toLowerCase())) continue;
    if (value !== undefined) headers[key] = value;
  }
  headers.host = PUBLIC_HOST;
  headers["x-fpl-mcp-failover"] = origin.name;
  const response = await fetch(`${origin.url}${req.url}`, {
    method: req.method,
    headers,
    body: body.length ? body : undefined,
    redirect: "manual",
    signal: AbortSignal.timeout(timeoutMs),
  });
  return {
    status: response.status,
    headers: Object.fromEntries(response.headers.entries()),
    body: Buffer.from(await response.arrayBuffer()),
  };
}

function copyHeaders(headers) {
  const out = {};
  for (const [key, value] of Object.entries(headers || {})) {
    if (["connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade"].includes(key.toLowerCase())) continue;
    if (value !== undefined) out[key] = value;
  }
  return out;
}

function reply(res, status, headers, body) {
  res.writeHead(status, {
    ...copyHeaders(headers),
    "cache-control": "no-store",
    pragma: "no-cache",
  });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  let body;
  try { body = await readBody(req); }
  catch (error) { return reply(res, 413, { "content-type": "application/json" }, JSON.stringify({ error: "request_too_large", detail: String(error.message) })); }
  const pathname = new URL(req.url || "/", `http://${PUBLIC_HOST}`).pathname;

  if (pathname === "/health") {
    const pickNow = elected();
    const readRoute = routesFor("/mcp", true);
    return reply(res, 200, { "content-type": "application/json" }, JSON.stringify({
      ok: true,
      elected: pickNow ? pickNow.name : null,
      origin: pickNow ? pickNow.name : null,
      read_origin: readRoute.chosen ? readRoute.chosen.name : null,
      read_attempts: readRoute.attempts.map((origin) => origin.name),
      origins: originsSummary(),
    }));
  }
  if (pathname === "/ready" || pathname === "/readyz") {
    const ready = Boolean(PRIMARY && healthy(PRIMARY) && statefulCapable(PRIMARY));
    return reply(res, ready ? 200 : 503, { "content-type": "application/json" }, JSON.stringify({
      ok: ready,
      elected: ready ? PRIMARY.name : null,
      origin: ready ? PRIMARY.name : null,
      error: ready ? undefined : "primary_unavailable",
      detail: ready ? undefined : "primary OAuth/MCP origin is not stateful-ready",
      origins: originsSummary(),
    }));
  }

  const routable = pathname === "/mcp" && isRoutableMcp(body);
  const route = routesFor(pathname, routable);
  if (!route.chosen || !route.attempts.length) {
    return reply(res, 503, { "content-type": "application/json", "retry-after": "2" }, JSON.stringify({
      error: "primary_unavailable",
      detail: "stateful MCP/OAuth traffic is pinned to the primary origin",
      origins: originsSummary(),
    }));
  }
  let lastError = null;
  let lastUpstream = null;
  for (const [index, origin] of route.attempts.entries()) {
    const last = index === route.attempts.length - 1;
    try {
      const upstream = await forward(origin, req, body, routable ? READ_TIMEOUT_MS : 120000);
      upstream.headers["x-fpl-mcp-failover"] = origin.name;
      if (routable && !last && isRetryableRead(upstream.status, upstream.body)) {
        console.error(`routable retry: ${origin.name} -> ${route.attempts[index + 1].name} (${pathname} status=${upstream.status})`);
        lastUpstream = upstream;
        continue;
      }
      if (origin !== route.chosen) console.error(`request failed over to ${origin.name} (${pathname})`);
      return reply(res, upstream.status, upstream.headers, upstream.body);
    } catch (error) {
      lastError = error;
      if (origin === route.chosen && !routable) {
        mark(origin, false, String(error?.message || error).slice(0, 160));
      }
      // Transport failure: read-class and non-stateful paths may try the next
      // origin; effectful /mcp has a single attempt by construction.
      if (!routable && route.pinned) break;
    }
  }
  if (lastUpstream) {
    return reply(res, lastUpstream.status, lastUpstream.headers, lastUpstream.body);
  }
  const statefulOAuth = OAUTH_STATE_PATHS.has(pathname);
  const status = statefulOAuth || route.pinned ? 503 : 502;
  return reply(res, status, { "content-type": "application/json", "retry-after": "2" }, JSON.stringify({
    error: statefulOAuth || route.pinned ? "primary_unavailable" : "upstream_unavailable",
    detail: String(lastError?.message || lastError || "no upstream answered").slice(0, 200),
    origins: originsSummary(),
  }));
});

function prime(origin) {
  if (!origin) return;
  health.set(origin.name, { ok: true, at: 0, detail: null, fails: 0, streak: 0, statefulReady: true, compat: null, load: null, originHealthy: true });
}

// realpath both sides: agora serves this via a symlinked mcp-src dir, so
// argv[1] (symlink path) != import.meta.url (resolved) and a naive compare
// exits 0 without listening (observed agora 2026-12-26 deploy).
const isMain = (() => {
  if (!process.argv[1]) return false;
  try { return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url)); }
  catch { return import.meta.url === pathToFileURL(process.argv[1]).href; }
})();
if (isMain) {
  for (const origin of ORIGINS) prime(origin);
  const timer = setInterval(() => {
    for (const origin of ORIGINS) probe(origin);
  }, HEALTH_INTERVAL_MS);
  timer.unref();
  Promise.all(ORIGINS.map((origin) => probe(origin))).then(() => server.listen(PORT, HOST, () => {
    console.error(`mcp-origin-failover http://${HOST}:${PORT} primary=${PRIMARY?.url || "none"} standbys=${STANDBYS.map((o) => `${o.name}=${o.url}`).join(",") || "none"} fail=${FAIL_THRESHOLD} promote=${PROMOTE_THRESHOLD} read_timeout=${READ_TIMEOUT_MS} mode=load-ordered-reads`);
  }));
}
