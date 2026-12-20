#!/usr/bin/env node
/**
 * Single MCP public origin gate for `mcp.fpl.dev`.
 *
 * This is not a new control plane. It forwards the existing MCP/OAuth HTTP
 * contract to the elected origin. OAuth state, consent and the rev9 catalog
 * are authoritative only on the primary, so:
 *   - OAuth state endpoints are pinned to the primary;
 *   - `/mcp` prefers the primary and only falls back to a healthy standby whose
 *     advertised catalog signature/protocol/version exactly match the primary;
 *   - an unhealthy primary probe never silently sends a rev9 bearer token to a
 *     stale standby (the previous bug returned 401/empty VFS/missing journals).
 * When no compatible standby exists, `/mcp` still tries the primary even if the
 * last health probe timed out; a transient probe timeout must not break a live
 * gateway.
 */
import * as http from "node:http";
import * as https from "node:https";

const HOST = process.env.MCP_FAILOVER_HOST || "127.0.0.1";
const PORT = Number(process.env.MCP_FAILOVER_PORT || 18005);
const PUBLIC_HOST = process.env.MCP_FAILOVER_PUBLIC_HOST || "mcp.fpl.dev";
const PRIMARY = parseOrigin(process.env.MCP_FAILOVER_PRIMARY || "http://127.0.0.1:18805", "primary");
const STANDBY = parseOrigin(process.env.MCP_FAILOVER_STANDBY || "", "standby");
const HEALTH_INTERVAL_MS = Number(process.env.MCP_FAILOVER_HEALTH_INTERVAL_MS || 2000);
const HEALTH_TIMEOUT_MS = Number(process.env.MCP_FAILOVER_HEALTH_TIMEOUT_MS || 1500);
const MAX_BODY = Number(process.env.MCP_FAILOVER_MAX_BODY || 16 * 1024 * 1024);
const FAIL_THRESHOLD = Number(process.env.MCP_FAILOVER_FAIL_THRESHOLD || 3);
const PROMOTE_THRESHOLD = Number(process.env.MCP_FAILOVER_PROMOTE_THRESHOLD || 2);
const REQUIRED_PROTOCOL = process.env.MCP_FAILOVER_REQUIRED_PROTOCOL || "2024-11-05";
const OAUTH_STATE_PATHS = new Set(["/authorize", "/oauth/callback", "/consent", "/token", "/register", "/revoke"]);

function parseOrigin(value, name) {
  if (!value) return null;
  let url;
  try { url = new URL(String(value)); } catch { throw new Error(`${name} origin is not a URL`); }
  if (!["http:", "https:"].includes(url.protocol)) throw new Error(`${name} origin must be http(s)`);
  return { name, url: url.toString().replace(/\/$/, "") };
}

const health = new Map();
function isStateful(pathname) {
  return pathname === "/mcp" || OAUTH_STATE_PATHS.has(pathname);
}

function compatibilityOf(body) {
  const nested = body?.compat || body?.backend?.compat || null;
  const protocol = nested?.protocol || (typeof body?.protocol === "string" ? body.protocol : null);
  const version = nested?.version || (typeof body?.version === "string" ? body.version : null);
  const catalogSignature = nested?.catalog_signature || body?.catalog_signature || null;
  if (!protocol && !version && !catalogSignature) return null;
  return { protocol: protocol || null, version: version || null, catalog_signature: catalogSignature || null };
}

function mark(origin, ok, detail = null, statefulReady = undefined, compat = undefined) {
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
    compat: compat === undefined ? (ok ? previous?.compat || null : previous?.compat || null) : compat,
    originHealthy: ok,
  };
  if (ok && previous && previous.ok === false) next.ok = next.streak >= PROMOTE_THRESHOLD;
  if (!ok && previous && previous.ok === true) next.ok = next.fails < FAIL_THRESHOLD;
  if (previous && previous.ok !== next.ok) {
    console.error(`origin ${origin.name} ${next.ok ? "serving" : "withdrawn"}${next.detail ? ` (${next.detail})` : ""} after ${next.fails || next.streak} probe(s)`);
  }
  health.set(origin.name, next);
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
    mark(origin, ok, ok ? null : `${response.status} ${text.slice(0, 120)}`, statefulReady, compat);
  } catch (error) {
    mark(origin, false, String(error?.message || error).slice(0, 160));
  }
}

function healthy(origin) {
  if (!origin) return false;
  return health.get(origin.name)?.ok === true;
}

function statefulCapable(origin) {
  const entry = origin ? health.get(origin.name) : null;
  return Boolean(entry?.ok === true && entry?.statefulReady !== false && entry?.originHealthy === true);
}

function compatible(origin) {
  if (!origin) return false;
  if (origin === PRIMARY) return true;
  const a = health.get(PRIMARY.name)?.compat;
  const b = health.get(origin.name)?.compat;
  // Fixtures/tests may not advertise compat at all. When both origins advertise
  // a field, require it to match so a stale standby (old consent revision/tools)
  // cannot receive live MCP traffic. A mixed deployment where the primary
  // advertises only its top-level protocol (the Rust loam-mcp gateway) still
  // fails over on protocol compatibility when no catalog signature is known.
  if (!a && !b) return true;
  if (!a) return Boolean(b?.protocol && b.protocol === REQUIRED_PROTOCOL);
  if (!b) return false;
  if (!a.protocol || !b.protocol || a.protocol !== b.protocol) return false;
  if (a.version && b.version && a.version !== b.version) return false;
  if (a.catalog_signature && b.catalog_signature
      && a.catalog_signature !== b.catalog_signature) return false;
  return true;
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
  };
}

function elected() {
  if (healthy(PRIMARY)) return PRIMARY;
  if (STANDBY && healthy(STANDBY) && compatible(STANDBY)) return STANDBY;
  return null;
}

function other(origin) {
  if (origin === PRIMARY) return STANDBY;
  if (origin === STANDBY) return PRIMARY;
  return null;
}

function routesFor(pathname) {
  // OAuth state writes and token/consent endpoints exist only on the primary.
  if (OAUTH_STATE_PATHS.has(pathname)) {
    if (!PRIMARY) return { chosen: null, attempts: [], pinned: true };
    if (!healthy(PRIMARY)) return { chosen: PRIMARY, attempts: [], pinned: true, unavailable: true };
    return { chosen: PRIMARY, attempts: [PRIMARY], pinned: true };
  }
  // `/mcp` carries bearer tokens and effectful calls. Prefer the primary even
  // when a probe timed out; only use a standby whose catalog is compatible.
  if (pathname === "/mcp") {
    const standbyOk = Boolean(STANDBY && healthy(STANDBY) && compatible(STANDBY));
    if (healthy(PRIMARY)) {
      const attempts = [PRIMARY];
      if (standbyOk) attempts.push(STANDBY);
      return { chosen: PRIMARY, attempts, pinned: true };
    }
    if (standbyOk) {
      return { chosen: STANDBY, attempts: [STANDBY], pinned: true };
    }
    if (PRIMARY) {
      // Probe timeout is not proof the request path is dead; try primary.
      return { chosen: PRIMARY, attempts: [PRIMARY], pinned: true, probeTimedOut: true };
    }
    if (STANDBY && healthy(STANDBY)) return { chosen: STANDBY, attempts: [STANDBY], pinned: true };
    return { chosen: null, attempts: [], pinned: true };
  }
  const pickNow = elected();
  if (!pickNow) return { chosen: null, attempts: [], pinned: false };
  const attempts = [pickNow];
  if (other(pickNow) && healthy(other(pickNow)) && compatible(other(pickNow))) attempts.push(other(pickNow));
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

async function forward(origin, req, body) {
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
    signal: AbortSignal.timeout(120000),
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
    return reply(res, 200, { "content-type": "application/json" }, JSON.stringify({
      ok: true,
      elected: pickNow ? pickNow.name : null,
      origin: pickNow ? pickNow.name : null,
      origins: { primary: summarise(PRIMARY), standby: summarise(STANDBY) },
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
      origins: { primary: summarise(PRIMARY), standby: summarise(STANDBY) },
    }));
  }

  const route = routesFor(pathname);
  if (!route.chosen || !route.attempts.length) {
    return reply(res, 503, { "content-type": "application/json", "retry-after": "2" }, JSON.stringify({
      error: "primary_unavailable",
      detail: "stateful MCP/OAuth traffic is pinned to the primary origin",
      origins: { primary: summarise(PRIMARY), standby: summarise(STANDBY) },
    }));
  }
  let lastError = null;
  for (const origin of route.attempts) {
    try {
      const upstream = await forward(origin, req, body);
      upstream.headers["x-fpl-mcp-failover"] = origin.name;
      if (origin !== route.chosen) console.error(`request failed over to ${origin.name} (${pathname})`);
      return reply(res, upstream.status, upstream.headers, upstream.body);
    } catch (error) {
      lastError = error;
      if (origin === route.chosen) mark(origin, false, String(error?.message || error).slice(0, 160));
    }
  }
  const statefulOAuth = OAUTH_STATE_PATHS.has(pathname);
  const status = statefulOAuth || (route.pinned && route.probeTimedOut) ? 503 : 502;
  return reply(res, status, { "content-type": "application/json", "retry-after": "2" }, JSON.stringify({
    error: statefulOAuth || route.pinned ? "primary_unavailable" : "upstream_unavailable",
    detail: String(lastError?.message || lastError || "no upstream answered").slice(0, 200),
    origins: { primary: summarise(PRIMARY), standby: summarise(STANDBY) },
  }));
});

function prime(origin) {
  if (!origin) return;
  health.set(origin.name, { ok: true, at: 0, detail: null, fails: 0, streak: 0, statefulReady: true, compat: null, originHealthy: true });
}
for (const origin of [PRIMARY, STANDBY]) prime(origin);

const timer = setInterval(() => {
  for (const origin of [PRIMARY, STANDBY]) if (origin) probe(origin);
}, HEALTH_INTERVAL_MS);
timer.unref();

Promise.all([PRIMARY, STANDBY].filter(Boolean).map((origin) => probe(origin))).then(() => server.listen(PORT, HOST, () => {
  console.error(`mcp-origin-failover http://${HOST}:${PORT} primary=${PRIMARY?.url || "none"} standby=${STANDBY?.url || "none"} fail=${FAIL_THRESHOLD} promote=${PROMOTE_THRESHOLD} mode=primary-compatible`);
}));
