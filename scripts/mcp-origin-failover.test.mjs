// Regression tests for the public MCP origin failover gate.
//
// The gate mixes two origin implementations in production: the Rust
// loam-mcp gateway (top-level protocol, no catalog signature) and the Node
// standby OAuth gateway (nested backend.compat). A standby may only receive
// live bearer traffic when it is healthy and compatible with the primary.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import * as http from "node:http";
import * as net from "node:net";
import { afterEach, test } from "node:test";
import { fileURLToPath } from "node:url";
import * as path from "node:path";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const GATE = path.join(ROOT, "scripts", "mcp-origin-failover.mjs");
const children = new Set();
const servers = new Set();

afterEach(async () => {
  for (const child of children) {
    child.kill("SIGTERM");
    await new Promise((resolve) => {
      const timer = setTimeout(resolve, 500);
      child.once("exit", () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }
  children.clear();
  await Promise.all([...servers].map((server) => new Promise((resolve) => server.close(resolve))));
  servers.clear();
});

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function freePort() {
  const server = net.createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return port;
}

async function fakeOrigin({ health, mcp, authorize } = {}) {
  const hits = { health: 0, mcp: 0, authorize: 0 };
  const server = http.createServer((req, res) => {
    const pathname = new URL(req.url || "/", "http://fixture").pathname;
    if (pathname === "/health") {
      hits.health += 1;
      const reply = health ? health(hits) : { status: 200, body: { ok: true, ready: true } };
      res.writeHead(reply.status || 200, { "content-type": "application/json" });
      res.end(JSON.stringify(reply.body || reply));
      return;
    }
    if (pathname === "/mcp") {
      hits.mcp += 1;
      if (mcp) {
        mcp(req, res, hits);
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "fixture" }));
      return;
    }
    if (pathname === "/authorize") {
      hits.authorize += 1;
      if (authorize) {
        authorize(req, res, hits);
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "fixture-authorize" }));
      return;
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "not_found" }));
  });
  servers.add(server);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  return { url: `http://127.0.0.1:${port}`, hits, server };
}

async function startGate(primary, standby) {
  const port = await freePort();
  let stderr = "";
  const child = spawn(process.execPath, [GATE], {
    env: {
      ...process.env,
      MCP_FAILOVER_HOST: "127.0.0.1",
      MCP_FAILOVER_PORT: String(port),
      MCP_FAILOVER_PRIMARY: primary,
      MCP_FAILOVER_STANDBY: standby || "",
      MCP_FAILOVER_HEALTH_INTERVAL_MS: "25",
      MCP_FAILOVER_HEALTH_TIMEOUT_MS: "150",
      MCP_FAILOVER_FAIL_THRESHOLD: "2",
      MCP_FAILOVER_PROMOTE_THRESHOLD: "1",
    },
    stdio: ["ignore", "ignore", "pipe"],
  });
  children.add(child);
  child.stderr.on("data", (chunk) => {
    stderr += String(chunk);
  });
  const base = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + 3000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`gate exited early (${child.exitCode}): ${stderr}`);
    }
    try {
      const response = await fetch(`${base}/health`);
      if (response.ok) return { base, child, stderr: () => stderr };
    } catch {}
    await sleep(20);
  }
  throw new Error(`gate did not start: ${stderr}`);
}

async function health(base) {
  const response = await fetch(`${base}/health`);
  assert.equal(response.status, 200);
  return response.json();
}

async function waitFor(check, message, timeout = 2500) {
  const deadline = Date.now() + timeout;
  let last;
  while (Date.now() < deadline) {
    last = await check();
    if (last) return last;
    await sleep(20);
  }
  throw new Error(`${message} (last=${JSON.stringify(last)})`);
}

async function mcpPost(base, body = { jsonrpc: "2.0", id: 1, method: "tools/list" }) {
  const response = await fetch(`${base}/mcp`, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: "Bearer test-token" },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  let parsed = null;
  try {
    parsed = JSON.parse(text);
  } catch {}
  return { status: response.status, headers: response.headers, body: parsed, text };
}

test("Rust primary top-level protocol is compatible with a Node standby nested compat", async () => {
  let primaryHealthy = true;
  const primary = await fakeOrigin({
    health: () => primaryHealthy
      ? { status: 200, body: { ok: true, ready: true, protocol: "2024-11-05" } }
      : { status: 500, body: { ok: false, ready: false } },
    mcp: (req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "primary" }));
    },
  });
  const standby = await fakeOrigin({
    health: () => ({
      status: 200,
      body: {
        ok: true,
        ready: true,
        backend: {
          compat: {
            protocol: "2024-11-05",
            version: "0.1.0",
            catalog_signature: "standby-catalog",
          },
        },
      },
    }),
    mcp: (req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "standby" }));
    },
  });
  const gate = await startGate(primary.url, standby.url);

  await waitFor(async () => {
    const value = await health(gate.base);
    return value.elected === "primary"
      && value.origins.standby.compatible_with_primary === true;
  }, "standby should be marked compatible with top-level primary protocol");

  const first = await mcpPost(gate.base);
  assert.equal(first.status, 200);
  assert.equal(first.headers.get("x-fpl-mcp-failover"), "primary");
  assert.equal(first.body.origin, "primary");

  primaryHealthy = false;
  await waitFor(async () => (await health(gate.base)).elected === "standby", "standby should be elected");
  const failedOver = await mcpPost(gate.base);
  assert.equal(failedOver.status, 200);
  assert.equal(failedOver.headers.get("x-fpl-mcp-failover"), "standby");
  assert.equal(failedOver.body.origin, "standby");

  // Stateful OAuth endpoints remain pinned to the primary and fail closed.
  const authorize = await fetch(`${gate.base}/authorize`);
  assert.equal(authorize.status, 503);
  assert.equal(primary.hits.authorize, 0);
  assert.equal(standby.hits.authorize, 0);

  // Readiness still reflects the stateful primary, while /health reports serving.
  const ready = await fetch(`${gate.base}/ready`);
  assert.equal(ready.status, 503);
});

test("cold-start selection uses a compatible standby before the primary ever succeeds", async () => {
  const primary = await fakeOrigin({
    health: () => ({ status: 500, body: { ok: false, ready: false, error: "down" } }),
    mcp: (req, res) => {
      res.writeHead(503, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "primary" }));
    },
  });
  const standby = await fakeOrigin({
    health: () => ({
      status: 200,
      body: {
        ok: true,
        ready: true,
        backend: {
          compat: {
            protocol: "2024-11-05",
            version: "0.1.0",
            catalog_signature: "standby-catalog",
          },
        },
      },
    }),
    mcp: (req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "standby" }));
    },
  });
  const gate = await startGate(primary.url, standby.url);
  await waitFor(async () => (await health(gate.base)).elected === "standby", "cold-start standby election");
  const response = await mcpPost(gate.base);
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("x-fpl-mcp-failover"), "standby");
  assert.equal(response.body.origin, "standby");
});

test("an incompatible standby is never sent live /mcp traffic", async () => {
  const cases = [
    {
      primary: { protocol: "2024-11-05" },
      standby: { protocol: "2025-03-26", version: "0.1.0", catalog_signature: "standby-catalog" },
    },
    {
      primary: { protocol: "2024-11-05", version: "0.1.0" },
      standby: { protocol: "2024-11-05", version: "9.9.9", catalog_signature: "standby-catalog" },
    },
    {
      primary: { protocol: "2024-11-05", catalog_signature: "primary-catalog" },
      standby: { protocol: "2024-11-05", version: "0.1.0", catalog_signature: "different-catalog" },
    },
  ];
  for (const { primary: primaryCompat, standby: incompatible } of cases) {
    const primary = await fakeOrigin({
      health: () => ({
        status: 500,
        body: { ok: false, ready: false, ...primaryCompat },
      }),
      mcp: (req, res) => {
        res.writeHead(503, { "content-type": "application/json" });
        res.end(JSON.stringify({ origin: "primary" }));
      },
    });
    const standby = await fakeOrigin({
      health: () => ({
        status: 200,
        body: { ok: true, ready: true, backend: { compat: incompatible } },
      }),
      mcp: (req, res) => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ origin: "standby" }));
      },
    });
    const gate = await startGate(primary.url, standby.url);
    await waitFor(async () => {
      const value = await health(gate.base);
      return value.origins.standby.compatible_with_primary === false;
    }, `standby should be rejected for ${JSON.stringify(incompatible)}`);
    const response = await mcpPost(gate.base);
    assert.notEqual(response.headers.get("x-fpl-mcp-failover"), "standby");
    assert.notEqual(response.body?.origin, "standby");
    assert.equal(standby.hits.mcp, 0);
  }
});

test("request-time connection failure falls over to a compatible healthy standby", async () => {
  const primary = await fakeOrigin({
    health: () => ({ status: 200, body: { ok: true, ready: true, protocol: "2024-11-05" } }),
    mcp: (req) => {
      req.socket.destroy();
    },
  });
  const standby = await fakeOrigin({
    health: () => ({
      status: 200,
      body: {
        ok: true,
        ready: true,
        backend: {
          compat: {
            protocol: "2024-11-05",
            version: "0.1.0",
            catalog_signature: "standby-catalog",
          },
        },
      },
    }),
    mcp: (req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ origin: "standby" }));
    },
  });
  const gate = await startGate(primary.url, standby.url);
  await waitFor(async () => (await health(gate.base)).elected === "primary", "primary should be serving");
  const response = await mcpPost(gate.base);
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("x-fpl-mcp-failover"), "standby");
  assert.equal(response.body.origin, "standby");
  assert.equal(primary.hits.mcp, 1);
  assert.equal(standby.hits.mcp, 1);
});
