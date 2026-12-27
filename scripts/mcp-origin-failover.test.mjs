#!/usr/bin/env node
/** Gate tests: `node --test scripts/mcp-origin-failover.test.mjs` */
import { test } from "node:test";
import assert from "node:assert/strict";
import * as http from "node:http";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

process.env.MCP_FAILOVER_PRIMARY = "http://127.0.0.1:18805";
process.env.MCP_FAILOVER_STANDBYS = "pris=http://127.0.0.1:18806,batty=http://127.0.0.1:18807";
const gate = await import("./mcp-origin-failover.mjs");

const COMPAT = { catalog_signature: "abc", protocol: "2024-11-05", version: "0.1.0" };
function entry({ ok = true, weight = 500, shed = false, capable = true, compat = COMPAT } = {}) {
  return { ok, compat, load: { weight, shed, known: true, capable } };
}
// 2026-12-26 live shape: agora shed w0, pris w768 capable, batty w360.
function liveEntries(overrides = {}) {
  return new Map(Object.entries({
    primary: entry({ weight: 0, shed: true }),
    pris: entry({ weight: 768 }),
    batty: entry({ weight: 360 }),
    ...overrides,
  }));
}
const names = (route) => route.attempts.map((origin) => origin.name);

test("standby env parsing: named, legacy, duplicates rejected", () => {
  assert.deepEqual(
    gate.parseStandbys("pris=http://a:1,batty=http://b:2", "").map((o) => o.name),
    ["pris", "batty"],
  );
  assert.deepEqual(gate.parseStandbys("", "http://a:1").map((o) => o.name), ["standby"]);
  assert.deepEqual(gate.parseStandbys("http://a:1,http://b:2", "").map((o) => o.name), ["standby1", "standby2"]);
  assert.throws(() => gate.parseStandbys("pris=http://a:1,pris=http://b:2", ""));
  assert.deepEqual(gate.parseStandbys("", ""), []);
});

test("read-class classification is a closed list (reads + session-establish)", () => {
  const body = (value) => Buffer.from(JSON.stringify(value));
  for (const name of ["directors_list", "directors_get", "directors_inspect", "auth_whoami"]) {
    assert.equal(gate.isRoutableMcp(body({ method: "tools/call", params: { name } })), true, name);
  }
  assert.equal(gate.isRoutableMcp(body({ method: "tools/list" })), true);
  assert.equal(gate.isRoutableMcp(body({ method: "ping" })), true);
  // Session-establish is routable/retryable (2026-12-26 soak seq97: pinned
  // notifications/initialized 503'd on a restarting primary; split session
  // init-primary/tool-pris worked all soak, so init may land anywhere
  // capable and retry on transport/503/busy).
  assert.equal(gate.isRoutableMcp(body({ method: "initialize", params: {} })), true);
  assert.equal(gate.isRoutableMcp(body({ method: "notifications/initialized" })), true);
  assert.equal(gate.isReadOnlyMcp, gate.isRoutableMcp, "back-compat alias");
  for (const name of ["directors_send", "directors_assign", "tasks_create", "vfs_write"]) {
    assert.equal(gate.isRoutableMcp(body({ method: "tools/call", params: { name } })), false, name);
  }
  // Closed list: no other notification/method becomes routable by analogy.
  for (const method of ["notifications/cancelled", "notifications/progress", "resources/list", "prompts/get", "logging/setLevel"]) {
    assert.equal(gate.isRoutableMcp(body({ method })), false, method);
  }
  assert.equal(gate.isRoutableMcp(Buffer.from("not json")), false);
  assert.equal(gate.isRoutableMcp(body([{ method: "initialize" }])), false);
  assert.equal(gate.isRoutableMcp(body([{ method: "ping" }])), false);
});

test("session-establish routes least-loaded; writes/OAuth stay pinned primary", () => {
  const body = (value) => Buffer.from(JSON.stringify(value));
  const route = (payload, entries = liveEntries()) =>
    names(gate.routesFor("/mcp", gate.isRoutableMcp(body(payload)), entries));
  assert.deepEqual(route({ method: "initialize", params: {} }), ["pris", "batty", "primary"]);
  assert.deepEqual(route({ method: "notifications/initialized" }), ["pris", "batty", "primary"]);
  assert.deepEqual(route({ method: "ping" }), ["pris", "batty", "primary"]);
  // Primary down (restart window): init still has standby attempts first.
  const down = liveEntries({ primary: entry({ ok: false, weight: 0, shed: true }) });
  assert.deepEqual(route({ method: "initialize", params: {} }, down), ["pris", "batty", "primary"]);
  assert.deepEqual(route({ method: "notifications/initialized" }, down), ["pris", "batty", "primary"]);
  // Effectful + OAuth semantics untouched by the session-establish change.
  assert.deepEqual(route({ method: "tools/call", params: { name: "directors_send" } }), ["primary"]);
  assert.deepEqual(names(gate.routesFor("/token", true, liveEntries())), ["primary"]);
  assert.deepEqual(names(gate.routesFor("/authorize", true, down)), ["primary"]);
});

test("retryable read failures: busy/deadline only", () => {
  const rpc = (code) => Buffer.from(JSON.stringify({ error: { code } }));
  assert.equal(gate.isRetryableRead(503, Buffer.from("{}")), true);
  assert.equal(gate.isRetryableRead(429, Buffer.from("{}")), true);
  assert.equal(gate.isRetryableRead(504, Buffer.from("{}")), true);
  assert.equal(gate.isRetryableRead(200, rpc(-32011)), true);
  assert.equal(gate.isRetryableRead(200, rpc(-32012)), true);
  assert.equal(gate.isRetryableRead(401, rpc(-32011)), false);
  assert.equal(gate.isRetryableRead(200, rpc(-32003)), false);
  assert.equal(gate.isRetryableRead(200, Buffer.from('{"result":{}}')), false);
});

test("vouch dependency_unavailable (-32002) retryable; auth_whoami routable; 401/403 never", () => {
  const rpc = (code) => Buffer.from(JSON.stringify({ error: { code } }));
  const body = (value) => Buffer.from(JSON.stringify(value));
  // 2026-12-26 vouch flap: gateway emits HTTP 503 + -32002 (already
  // retryable via status); a 200-body -32002 must retry too.
  assert.equal(gate.isRetryableRead(503, rpc(-32002)), true);
  assert.equal(gate.isRetryableRead(200, rpc(-32002)), true);
  // Auth negatives never retry, whatever the body claims.
  assert.equal(gate.isRetryableRead(401, rpc(-32002)), false);
  assert.equal(gate.isRetryableRead(403, rpc(-32002)), false);
  assert.equal(gate.isRetryableRead(401, rpc(-32011)), false);
  // auth_whoami is read-class; writes stay effectful.
  assert.equal(gate.isRoutableMcp(body({ method: "tools/call", params: { name: "auth_whoami" } })), true);
  for (const name of ["directors_send", "tasks_create", "vfs_write", "auth_revoke"]) {
    assert.equal(gate.isRoutableMcp(body({ method: "tools/call", params: { name } })), false, name);
  }
  // whoami routes least-loaded like other reads; OAuth still pinned.
  const route = (payload, entries = liveEntries()) =>
    names(gate.routesFor("/mcp", gate.isRoutableMcp(body(payload)), entries));
  assert.deepEqual(route({ method: "tools/call", params: { name: "auth_whoami" } }), ["pris", "batty", "primary"]);
  assert.deepEqual(names(gate.routesFor("/token", true, liveEntries())), ["primary"]);
});

test("reads go least-loaded capable, shed primary last", () => {
  assert.deepEqual(names(gate.routesFor("/mcp", true, liveEntries())), ["pris", "batty", "primary"]);
});

test("incapable standby excluded from reads (pris image-off regression)", () => {
  const entries = liveEntries({ pris: entry({ weight: 768, capable: false }) });
  assert.deepEqual(names(gate.routesFor("/mcp", true, entries)), ["batty", "primary"]);
});

test("compat-mismatched standby excluded; unknown-load ranks below capable", () => {
  const stale = liveEntries({ pris: entry({ weight: 900, compat: { ...COMPAT, catalog_signature: "old" } }) });
  assert.deepEqual(names(gate.routesFor("/mcp", true, stale)), ["batty", "primary"]);
  // Unknown capability (old gateway, no load signal) ranks below every
  // known-capable origin, even shed primary: fail-closed until the
  // standby runs a gateway that reports load truth.
  const unknown = liveEntries({ pris: { ok: true, compat: COMPAT, load: null } });
  assert.deepEqual(names(gate.routesFor("/mcp", true, unknown)), ["batty", "primary", "pris"]);
});

test("healthy unshed primary keeps reads (bias anti-flap)", () => {
  const entries = liveEntries({ primary: entry({ weight: 800 }) });
  assert.deepEqual(names(gate.routesFor("/mcp", true, entries)), ["primary", "pris", "batty"]);
});

test("writes single-attempt primary; standby only when primary down", () => {
  assert.deepEqual(names(gate.routesFor("/mcp", false, liveEntries())), ["primary"]);
  const down = liveEntries({ primary: entry({ ok: false, weight: 0, shed: true }) });
  assert.deepEqual(names(gate.routesFor("/mcp", false, down)), ["pris"]);
  const downNoStandby = liveEntries({
    primary: entry({ ok: false }),
    pris: entry({ ok: false }),
    batty: entry({ ok: false }),
  });
  const route = gate.routesFor("/mcp", false, downNoStandby);
  assert.deepEqual(names(route), ["primary"]);
  assert.equal(route.probeTimedOut, true);
});

test("OAuth pinned primary, still attempted when probe down", () => {
  assert.deepEqual(names(gate.routesFor("/token", false, liveEntries())), ["primary"]);
  const down = liveEntries({ primary: entry({ ok: false }) });
  const route = gate.routesFor("/authorize", false, down);
  assert.deepEqual(names(route), ["primary"]);
  assert.equal(route.probeTimedOut, true);
});

test("missing catalog_signature fails closed (Lane D empty-grant flap)", () => {
  const noSig = liveEntries({ pris: entry({ weight: 900, compat: { protocol: "2024-11-05", version: "0.1.0" } }) });
  assert.deepEqual(names(gate.routesFor("/mcp", true, noSig)), ["batty", "primary"]);
  const primaryNoSig = liveEntries({ primary: entry({ weight: 0, shed: true, compat: { protocol: "2024-11-05" } }) });
  assert.deepEqual(names(gate.routesFor("/mcp", true, primaryNoSig)), ["primary"]);
});

test("reads with primary down: standbys first, primary last resort", () => {
  const down = liveEntries({ primary: entry({ ok: false, weight: 0, shed: true }) });
  assert.deepEqual(names(gate.routesFor("/mcp", true, down)), ["pris", "batty", "primary"]);
});

// --- Integration: stub origins + real gate subprocess ---
function stubOrigin(state) {
  const server = http.createServer((req, res) => {
    if (req.url === "/health") {
      res.writeHead(200, { "content-type": "application/json" });
      return res.end(JSON.stringify({
        ok: true, ready: true, stateful_ready: true, compat: COMPAT,
        load: { weight_permille: state.weight, shed: state.shed, known: true, capable: state.capable },
      }));
    }
    let body = "";
    req.on("data", (chunk) => { body += chunk; });
    req.on("end", () => {
      state.hits.push(req.url);
      if (state.mode === "busy") {
        res.writeHead(503, { "content-type": "application/json" });
        return res.end(JSON.stringify({ error: { code: -32011, message: "busy" } }));
      }
      if (state.mode === "hang") return; // never answers; gate must time out
      if (state.mode === "vouch503" || state.mode === "vouch200" || state.mode === "unauth401") {
        // fpl-auth vouch failure shapes (2026-12-26): 503/-32002 as the
        // gateway emits it, 200-body -32002, and 401 carrying -32002.
        const status = state.mode === "vouch503" ? 503 : state.mode === "unauth401" ? 401 : 200;
        res.writeHead(status, { "content-type": "application/json" });
        return res.end(JSON.stringify({
          error: { code: -32002, message: "fpl-auth vouch is unavailable", data: { kind: "dependency_unavailable" } },
        }));
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: state.name, path: req.url }));
    });
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve(server)));
}

test("integration: load-ordered reads, pinned writes/OAuth, retry on busy+hang", async (t) => {
  const states = {
    primary: { name: "primary", weight: 0, shed: true, capable: true, mode: "ok", hits: [] },
    pris: { name: "pris", weight: 768, shed: false, capable: true, mode: "ok", hits: [] },
    batty: { name: "batty", weight: 360, shed: false, capable: true, mode: "ok", hits: [] },
  };
  const servers = {};
  for (const [name, state] of Object.entries(states)) servers[name] = await stubOrigin(state);
  const url = (name) => `http://127.0.0.1:${servers[name].address().port}`;
  const gatePort = 18905;
  const child = spawn(process.execPath, [fileURLToPath(new URL("./mcp-origin-failover.mjs", import.meta.url))], {
    env: {
      ...process.env,
      MCP_FAILOVER_PORT: String(gatePort),
      MCP_FAILOVER_PRIMARY: url("primary"),
      MCP_FAILOVER_STANDBYS: `pris=${url("pris")},batty=${url("batty")}`,
      MCP_FAILOVER_READ_TIMEOUT_MS: "300",
      MCP_FAILOVER_HEALTH_INTERVAL_MS: "200",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => { child.kill(); for (const server of Object.values(servers)) server.close(); });
  const base = `http://127.0.0.1:${gatePort}`;
  for (let i = 0; i < 50; i++) {
    try { if ((await fetch(`${base}/health`)).ok) break; } catch {}
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const post = async (path, payload) => {
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
    });
    return { status: response.status, origin: response.headers.get("x-fpl-mcp-failover"), body: await response.json() };
  };
  const directorsList = { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "directors_list", arguments: {} } };

  const health = await (await fetch(`${base}/health`)).json();
  assert.equal(health.read_origin, "pris");
  assert.deepEqual(health.read_attempts, ["pris", "batty", "primary"]);
  assert.equal(health.elected, "primary");

  assert.equal((await post("/mcp", directorsList)).origin, "pris");
  assert.equal((await post("/mcp", { method: "tools/list" })).origin, "pris");
  // Session-establish follows read ordering, not the primary pin (seq97 fix).
  const initialize = { jsonrpc: "2.0", id: 0, method: "initialize", params: { protocolVersion: "2024-11-05" } };
  const initialized = { jsonrpc: "2.0", method: "notifications/initialized" };
  assert.equal((await post("/mcp", initialize)).origin, "pris");
  assert.equal((await post("/mcp", initialized)).origin, "pris");
  assert.equal((await post("/mcp", { method: "ping" })).origin, "pris");
  assert.equal((await post("/mcp", { method: "tools/call", params: { name: "directors_send" } })).origin, "primary");
  assert.equal((await post("/token", { grant_type: "x" })).origin, "primary");

  states.pris.mode = "busy";
  const retried = await post("/mcp", directorsList);
  assert.equal(retried.origin, "batty", "503/-32011 read retries next origin");
  const initRetried = await post("/mcp", initialize);
  assert.equal(initRetried.origin, "batty", "503 initialize retries next origin");
  assert.equal(initRetried.status, 200);
  const initializedRetried = await post("/mcp", initialized);
  assert.equal(initializedRetried.origin, "batty", "503 notifications/initialized retries next origin");
  assert.equal(initializedRetried.status, 200);

  states.pris.mode = "hang";
  const timedOut = await post("/mcp", directorsList);
  assert.equal(timedOut.origin, "batty", "bounded read timeout retries next origin");
  const initTimedOut = await post("/mcp", initialized);
  assert.equal(initTimedOut.origin, "batty", "bounded timeout retries notifications/initialized");
  states.pris.mode = "ok";

  // Write must not replay even when primary answers busy; session-establish
  // in the same window is unaffected (never pinned to the busy primary).
  states.primary.mode = "busy";
  const write = await post("/mcp", { method: "tools/call", params: { name: "directors_send" } });
  assert.equal(write.status, 503);
  assert.equal(write.origin, "primary");
  assert.equal((await post("/mcp", initialize)).origin, "pris");
  assert.equal((await post("/mcp", initialized)).origin, "pris");
  const oauth = await post("/token", { grant_type: "x" });
  assert.equal(oauth.origin, "primary", "OAuth stays pinned even when primary busy");
  states.primary.mode = "ok";
});

test("integration: vouch -32002 failover, whoami routable, write/OAuth single-attempt, all-503 bounded", async (t) => {
  const states = {
    primary: { name: "primary", weight: 0, shed: true, capable: true, mode: "ok", hits: [] },
    pris: { name: "pris", weight: 768, shed: false, capable: true, mode: "ok", hits: [] },
    batty: { name: "batty", weight: 360, shed: false, capable: true, mode: "ok", hits: [] },
  };
  const servers = {};
  for (const [name, state] of Object.entries(states)) servers[name] = await stubOrigin(state);
  const url = (name) => `http://127.0.0.1:${servers[name].address().port}`;
  const gatePort = 18906;
  const child = spawn(process.execPath, [fileURLToPath(new URL("./mcp-origin-failover.mjs", import.meta.url))], {
    env: {
      ...process.env,
      MCP_FAILOVER_PORT: String(gatePort),
      MCP_FAILOVER_PRIMARY: url("primary"),
      MCP_FAILOVER_STANDBYS: `pris=${url("pris")},batty=${url("batty")}`,
      MCP_FAILOVER_READ_TIMEOUT_MS: "2000",
      MCP_FAILOVER_HEALTH_INTERVAL_MS: "200",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => { child.kill(); for (const server of Object.values(servers)) server.close(); });
  const base = `http://127.0.0.1:${gatePort}`;
  for (let i = 0; i < 50; i++) {
    try { if ((await fetch(`${base}/health`)).ok) break; } catch {}
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const post = async (path, payload) => {
    const started = Date.now();
    const response = await fetch(`${base}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload),
    });
    return {
      status: response.status,
      origin: response.headers.get("x-fpl-mcp-failover"),
      body: await response.json(),
      ms: Date.now() - started,
    };
  };
  const whoami = { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "auth_whoami", arguments: {} } };
  const initialize = { jsonrpc: "2.0", id: 0, method: "initialize", params: { protocolVersion: "2024-11-05" } };
  const resetHits = () => { for (const state of Object.values(states)) state.hits = []; };
  const hitCounts = () => Object.fromEntries(Object.entries(states).map(([n, s]) => [n, s.hits.length]));

  // whoami is routable now: least-loaded pris, not pinned primary.
  resetHits();
  assert.equal((await post("/mcp", whoami)).origin, "pris");

  // pris vouch down as 200-body -32002: initialize fails over to batty.
  states.pris.mode = "vouch200";
  resetHits();
  const initRetried = await post("/mcp", initialize);
  assert.equal(initRetried.status, 200);
  assert.equal(initRetried.origin, "batty", "200/-32002 initialize retries next origin");
  assert.deepEqual(hitCounts(), { primary: 0, pris: 1, batty: 1 });

  // pris vouch down as 503/-32002 (live gateway shape): whoami and
  // tools/list fail over to batty.
  states.pris.mode = "vouch503";
  resetHits();
  const whoamiRetried = await post("/mcp", whoami);
  assert.equal(whoamiRetried.origin, "batty", "503/-32002 auth_whoami retries next origin");
  assert.equal((await post("/mcp", { method: "tools/list" })).origin, "batty");

  // 401 (even carrying -32002) never retries.
  states.pris.mode = "unauth401";
  resetHits();
  const unauth = await post("/mcp", whoami);
  assert.equal(unauth.status, 401);
  assert.equal(unauth.origin, "pris");
  assert.deepEqual(hitCounts(), { primary: 0, pris: 1, batty: 0 }, "401 hits exactly one origin");
  states.pris.mode = "ok";

  // Write returning 503/-32002 on primary: single attempt, no replay.
  states.primary.mode = "vouch503";
  resetHits();
  const write = await post("/mcp", { method: "tools/call", params: { name: "directors_send" } });
  assert.equal(write.status, 503);
  assert.equal(write.origin, "primary");
  assert.deepEqual(hitCounts(), { primary: 1, pris: 0, batty: 0 }, "write never replayed");

  // OAuth /token 503: primary only, pinned.
  resetHits();
  const oauth = await post("/token", { grant_type: "x" });
  assert.equal(oauth.status, 503);
  assert.equal(oauth.origin, "primary");
  assert.deepEqual(hitCounts(), { primary: 1, pris: 0, batty: 0 }, "OAuth pinned primary");

  // All origins vouch-503: client gets the last response, attempts
  // bounded at one per origin (3), no loop, fast.
  states.pris.mode = "vouch503";
  states.batty.mode = "vouch503";
  resetHits();
  const allDown = await post("/mcp", whoami);
  assert.equal(allDown.status, 503);
  assert.equal(allDown.body.error.code, -32002);
  assert.deepEqual(hitCounts(), { primary: 1, pris: 1, batty: 1 }, "bounded: exactly 3 attempts");
  assert.ok(allDown.ms < 5000, `all-503 bounded in time (${allDown.ms}ms)`);
});
