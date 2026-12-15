#!/usr/bin/env python3
"""Parity gate: live deployed MJS connector vs the Loam gateway.

The gateway must be a drop-in for the same MCP endpoint. Native Director reads
are compared field-for-field after removing only timing/attempt telemetry.
Everything else is proxied and must be byte-identical in structure.
"""
import json
import os
import pathlib
import sys
import urllib.error
import urllib.request

UPSTREAM = os.environ.get("MCP_UPSTREAM", "http://127.0.0.1:18796/mcp")
GATEWAY = os.environ.get("MCP_GATEWAY", "http://127.0.0.1:18797/mcp")


def load_env():
    path = pathlib.Path.home() / ".config/mycelium/mcp-backend.env"
    values = {}
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key] = value.strip("'\"")
    return values


ENV = load_env()


def headers(with_identity=True):
    out = {"content-type": "application/json"}
    token = os.environ.get("MYCELIUM_MCP_TOKEN") or ENV.get("MYCELIUM_MCP_TOKEN")
    if token:
        out["authorization"] = f"Bearer {token}"
    if with_identity:
        out.update(
            {
                "x-mycelium-principal": "avery@fpl.dev",
                "x-mycelium-issuer": "https://sso.fpl.dev",
                "x-mycelium-subject": "a086eb62f416d17fc6bdb1e80354b113362f5bfad03185ae9e5992bcca770b7d",
                "x-mycelium-client": "parity-gate",
                "x-mycelium-audience": "https://mcp.fpl.dev/mcp",
                "x-mycelium-tenant": "fpl",
                "x-mycelium-scopes": "mcp:read mcp:tasks:write mcp:dispatch",
            }
        )
    return out


def call(base, payload, with_identity=True):
    request = urllib.request.Request(
        base,
        data=json.dumps(payload).encode(),
        headers=headers(with_identity),
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def tool(base, name, arguments, request_id="parity"):
    status, body = call(
        base,
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
    )
    return status, body


def strip_telemetry(value):
    if not isinstance(value, dict):
        return value
    value = dict(value)
    for key in (
        "elapsed_ms",
        "deadline_ms",
        "inspected",
        "deadline_exceeded",
        # The live director loop writes these every few seconds; a read is
        # correct if every projection field matches, not if the clock stopped.
        "heartbeat_at",
        "last_wake_at",
    ):
        value.pop(key, None)
    for key in ("directors", "record"):
        if isinstance(value.get(key), dict):
            value[key] = strip_telemetry(value[key])
        elif isinstance(value.get(key), list):
            value[key] = [strip_telemetry(item) for item in value[key]]
    if isinstance(value.get("director"), dict):
        value["director"] = strip_telemetry(value["director"])
    if isinstance(value.get("scheduler"), dict):
        value["scheduler"] = strip_telemetry(value["scheduler"])
    return value


def compare(label, left, right):
    if left == right:
        print(f"PASS {label}")
        return True
    print(f"FAIL {label}")
    import difflib

    a = json.dumps(left, indent=1, sort_keys=True).splitlines()
    b = json.dumps(right, indent=1, sort_keys=True).splitlines()
    print("\n".join(list(difflib.unified_diff(a, b, fromfile="mjs", tofile="gateway"))[:80]))
    return False


def main():
    ok = True
    status_a, init_a = call(UPSTREAM, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    status_b, init_b = call(GATEWAY, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    ok &= status_a == status_b == 200
    ok &= compare("initialize", init_a, init_b)

    status_a, list_a = call(UPSTREAM, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    status_b, list_b = call(GATEWAY, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    ok &= status_a == status_b == 200
    ok &= compare("tools/list", list_a, list_b)
    print(f"catalog tools: {len(list_a.get('result', {}).get('tools', []))}")

    status_a, tools_a = tool(UPSTREAM, "tool_list", {"limit": 100})
    status_b, tools_b = tool(GATEWAY, "tool_list", {"limit": 100})
    ok &= compare("tool_list", strip_telemetry(tools_a), strip_telemetry(tools_b))

    status_a, directors_a = tool(UPSTREAM, "directors_list", {"limit": 50})
    status_b, directors_b = tool(GATEWAY, "directors_list", {"limit": 50})
    ok &= compare(
        "directors_list",
        strip_telemetry(directors_a.get("result", {}).get("structuredContent")),
        strip_telemetry(directors_b.get("result", {}).get("structuredContent")),
    )

    status_a, get_a = tool(UPSTREAM, "directors_get", {"director_id": "director:mycelium-program"})
    status_b, get_b = tool(GATEWAY, "directors_get", {"director_id": "director:mycelium-program"})
    ok &= compare(
        "directors_get",
        get_a.get("result", {}).get("structuredContent"),
        get_b.get("result", {}).get("structuredContent"),
    )

    status_a, inspect_a = tool(UPSTREAM, "directors_inspect", {"director_id": "director:umie"})
    status_b, inspect_b = tool(GATEWAY, "directors_inspect", {"director_id": "director:umie"})
    ok &= compare(
        "directors_inspect",
        inspect_a.get("result", {}).get("structuredContent"),
        inspect_b.get("result", {}).get("structuredContent"),
    )

    status_a, denied_a = tool(UPSTREAM, "directors_get", {"director_id": "director:not-authorized"})
    status_b, denied_b = tool(GATEWAY, "directors_get", {"director_id": "director:not-authorized"})
    ok &= compare("directors_get unauthorized", denied_a, denied_b)

    status_a, unknown_a = call(UPSTREAM, {"jsonrpc": "2.0", "id": 9, "method": "nope", "params": {}})
    status_b, unknown_b = call(GATEWAY, {"jsonrpc": "2.0", "id": 9, "method": "nope", "params": {}})
    ok &= compare("unknown method", unknown_a, unknown_b)

    status_a, unauth_a = call(UPSTREAM, {"jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {}}, False)
    status_b, unauth_b = call(GATEWAY, {"jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {}}, False)
    ok &= status_a == status_b
    ok &= compare("unauthenticated status", status_a, status_b)

    print("PARITY", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
