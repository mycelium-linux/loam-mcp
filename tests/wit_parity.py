#!/usr/bin/env python3
"""WIT family parity gate: live MJS connector vs Loam gateway WIT projection.

Compares both the WIT-generated MCP catalog and every migrated read projection
(structuredContent / typed errors). Upstream defaults to the connector fallback
on 18798; gateway defaults to 18796 (override for shadow on 18797).
"""
import difflib
import json
import os
import sys
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(__file__))
import parity as base

UPSTREAM = os.environ.get("MCP_UPSTREAM", "http://127.0.0.1:18798/mcp")
GATEWAY = os.environ.get("MCP_GATEWAY", "http://127.0.0.1:18796/mcp")
TOKEN_ENV = base.ENV.get("MYCELIUM_MCP_TOKEN") or os.environ.get("MYCELIUM_MCP_TOKEN")


def headers():
    out = {"content-type": "application/json"}
    if TOKEN_ENV:
        out["authorization"] = f"Bearer {TOKEN_ENV}"
    out.update(
        {
            "x-mycelium-principal": "avery@fpl.dev",
            "x-mycelium-issuer": "https://sso.fpl.dev",
            "x-mycelium-subject": "a086eb62f416d17fc6bdb1e80354b113362f5bfad03185ae9e5992bcca770b7d",
            "x-mycelium-client": "wit-parity-gate",
            "x-mycelium-audience": "https://mcp.fpl.dev/mcp",
            "x-mycelium-tenant": "fpl",
            "x-mycelium-scopes": "mcp:read mcp:tasks:write mcp:dispatch",
        }
    )
    return out


def rpc(base_url, payload):
    request = urllib.request.Request(
        base_url, data=json.dumps(payload).encode(), headers=headers(), method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def tool(base_url, name, arguments):
    return rpc(
        base_url,
        {
            "jsonrpc": "2.0",
            "id": "wit-parity",
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
    )


def compare(label, left, right):
    if left == right:
        print(f"PASS {label}")
        return True
    print(f"FAIL {label}")
    a = json.dumps(left, indent=1, sort_keys=True).splitlines()
    b = json.dumps(right, indent=1, sort_keys=True).splitlines()
    print("\n".join(list(difflib.unified_diff(a, b, fromfile="mjs", tofile="wit"))[:60]))
    return False


def check_tool(name, args):
    status_a, body_a = tool(UPSTREAM, name, args)
    status_b, body_b = tool(GATEWAY, name, args)
    left = body_a.get("result", {}).get("structuredContent", body_a) if isinstance(body_a, dict) else body_a
    right = body_b.get("result", {}).get("structuredContent", body_b) if isinstance(body_b, dict) else body_b
    if "error" in body_a or "error" in body_b:
        left, right = body_a, body_b
    return compare(f"{name} {args}", left, right) and status_a == status_b


CASES = [
    ("desktops_list", {}),
    ("vfs_list", {"desktop": "personal", "limit": 3}),
    ("vfs_list", {"desktop": "personal", "prefix": "journals", "limit": 2}),
    ("vfs_list", {"desktop": "fpl", "limit": 2}),
    ("vfs_list", {"desktop": "mycelium", "limit": 1}),
    ("vfs_list", {"desktop": "fpl", "prefix": "projects/kurts-law", "limit": 5}),
    ("vfs_list", {"desktop": "personal", "prefix": "../x"}),
    ("vfs_list", {"desktop": "bogus"}),
    ("vfs_stat", {"desktop": "personal", "path": "journals/personal-private-journal-1209.ipynb"}),
    ("vfs_stat", {"desktop": "personal", "path": "artifacts/.mru/media.json"}),
    ("vfs_stat", {"desktop": "personal"}),
    ("vfs_read", {"desktop": "personal", "path": "journals/personal-private-journal-1209.ipynb"}),
    ("vfs_read", {"desktop": "personal", "path": "journals/personal-private-journal-1209.ipynb", "offset": 0, "limit": 50}),
    ("vfs_read", {"desktop": "personal", "path": "journals/personal-private-journal-1209.ipynb", "offset": 50, "limit": 50}),
    ("vfs_read", {"desktop": "personal", "path": "nope/missing.txt"}),
    ("docs_list", {"desktop": "personal"}),
    ("docs_list", {"desktop": "fpl"}),
    ("docs_read", {"desktop": "personal", "doc_id": "sample"}),
    ("docs_read", {"desktop": "personal", "doc_id": ""}),
    ("sheets_read", {"desktop": "personal", "doc_id": "sample", "sheet_ref": "sheets/x"}),
    ("tasks_manifest", {"desktop": "fpl"}),
    ("tasks_list", {"desktop": "fpl", "limit": 2}),
    ("tasks_list", {"desktop": "fpl", "limit": 2, "cursor": "eyJvZmZzZXQiOjJ9"}),
    ("tasks_list", {"desktop": "fpl", "limit": 2, "query": "auth"}),
    ("tasks_list", {"desktop": "fpl", "limit": 2, "status": "open"}),
    ("tasks_list", {"desktop": "fpl", "project": "transmog", "limit": 1}),
    ("tasks_get", {"desktop": "fpl", "task_id": "transmog-4vkr"}),
    ("tasks_get", {"desktop": "fpl", "task_id": "nope-xxxx"}),
    ("tasks_get", {"desktop": "fpl"}),
    ("tasks_objective", {"desktop": "fpl", "goal_id": "nope"}),
]


def main():
    ok = True
    _, catalog_a = rpc(UPSTREAM, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    _, catalog_b = rpc(GATEWAY, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    ok &= compare("WIT tools/list catalog", catalog_a, catalog_b)
    for name, args in CASES:
        ok &= check_tool(name, args)
    print("WIT PARITY", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
