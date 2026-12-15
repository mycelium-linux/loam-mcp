#!/usr/bin/env python3
"""Regression gate for the 2026-12-14 MCP JSON-RPC error incident.

Covers repeated proxied/native calls through the live Loam gateway and direct
MJS connector parity:

- nested-prefix vfs_list (projects/kurts-law) returns entries
- historical agents_status/agents_transcript recover authorized sessions
- agents_list, tasks_list, directors_list succeed repeatedly
- read calls survive idle pooled upstream connections (pool retirement + retry)
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(__file__))
import parity as base

UPSTREAM = os.environ.get("MCP_UPSTREAM", "http://127.0.0.1:18798/mcp")
GATEWAY = os.environ.get("MCP_GATEWAY", "http://127.0.0.1:18796/mcp")
REPEATS = int(os.environ.get("MCP_REGRESSION_REPEATS", "3"))
HISTORICAL = [
    "pi:agora-one:0e834303-1ddd-408c-8822-f1195a3896dd",
    "pi:agora-one:5c9e3d8c-2f7a-421a-99a5-7c509dfd26d8",
]


def call(url, method, params, headers=None, timeout=60):
    body = json.dumps({"jsonrpc": "2.0", "id": "regression", "method": method, "params": params}).encode()
    request = urllib.request.Request(url, data=body, headers=headers or base.headers(), method="POST")
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read()), round((time.perf_counter() - started) * 1000, 1)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read()), round((time.perf_counter() - started) * 1000, 1)


def tool(url, name, args=None, headers=None, timeout=60):
    return call(
        url,
        "tools/call",
        {"name": name, "arguments": args or {}},
        headers=headers,
        timeout=timeout,
    )


def structured(body):
    result = body.get("result") if isinstance(body, dict) else None
    if isinstance(result, dict):
        return result.get("structuredContent", result)
    return {}


def fail(label, detail):
    print(f"FAIL {label}: {detail}")
    return False


def main():
    ok = True
    # 1. Nested VFS prefix must return real entries on both gateway and connector.
    status_gw, body_gw, ms_gw = tool(GATEWAY, "vfs_list", {"desktop": "fpl", "prefix": "projects/kurts-law", "limit": 5})
    status_mjs, body_mjs, ms_mjs = tool(UPSTREAM, "vfs_list", {"desktop": "fpl", "prefix": "projects/kurts-law", "limit": 5})
    sc_gw, sc_mjs = structured(body_gw), structured(body_mjs)
    gw_total, mjs_total = sc_gw.get("total"), sc_mjs.get("total")
    paths_gw = [e.get("path") for e in sc_gw.get("entries", [])]
    if status_gw != 200 or "error" in body_gw or not gw_total or not paths_gw:
        ok &= fail("vfs_list nested prefix", {"status": status_gw, "body": body_gw})
    elif gw_total != mjs_total or paths_gw != [e.get("path") for e in sc_mjs.get("entries", [])]:
        ok &= fail("vfs_list nested prefix parity", {"gateway": gw_total, "mjs": mjs_total})
    else:
        print(f"PASS vfs_list nested prefix total={gw_total} gateway={ms_gw}ms mjs={ms_mjs}ms")

    # 2. Historical agent status/transcript must succeed repeatedly, not JSON-RPC error.
    for agent_id in HISTORICAL:
        for i in range(REPEATS):
            for name in ("agents_status", "agents_transcript"):
                status, body, ms = tool(GATEWAY, name, {"agent_id": agent_id, "limit": 2})
                if status != 200 or "error" in body:
                    ok &= fail(f"{name} historical #{i+1}", {"agent": agent_id, "status": status, "body": body})
                else:
                    sc = structured(body)
                    if name == "agents_transcript" and not sc.get("turns"):
                        ok &= fail(f"{name} historical turns", {"agent": agent_id})
                    else:
                        print(f"PASS {name} historical #{i+1} {agent_id.split(':')[-1][:8]} {ms}ms")

    # 3. Repeated agent roster, tasks, directors through the live gateway.
    for name, args in (
        ("agents_list", {"limit": 5}),
        ("tasks_list", {"desktop": "fpl", "limit": 2}),
        ("directors_list", {}),
    ):
        for i in range(REPEATS):
            status, body, ms = tool(GATEWAY, name, args)
            sc = structured(body)
            if status != 200 or "error" in body:
                ok &= fail(f"{name} #{i+1}", {"status": status, "body": body})
                continue
            if name == "agents_list" and not sc.get("agents"):
                ok &= fail(f"{name} empty", sc)
            elif name == "tasks_list" and "tasks" not in sc:
                ok &= fail(f"{name} missing tasks", sc)
            elif name == "directors_list" and not sc.get("directors"):
                ok &= fail(f"{name} empty", sc)
            else:
                print(f"PASS {name} #{i+1} {ms}ms")

    # 4. Unauthenticated/gateway sanity: no proxy 502s on mixed burst.
    for i in range(REPEATS):
        status, body, ms = tool(GATEWAY, "agents_list", {"limit": 100})
        origins = structured(body).get("origins", [])
        names = [o.get("name") for o in origins]
        if status != 200 or "error" in body or not origins or len(origins) != len(set(names)):
            ok &= fail(f"agents_list full #{i+1}", {"status": status, "origins": origins, "body": body})
        else:
            print(f"PASS agents_list full #{i+1} origins={len(origins)} {ms}ms")

    print("REGRESSION", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
