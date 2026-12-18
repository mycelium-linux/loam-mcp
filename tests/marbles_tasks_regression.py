#!/usr/bin/env python3
"""Authenticated live Marbles task regression: paging, closed/all, filters, get, manifest, dry-run."""
import base64, json, os, pathlib, subprocess, time, urllib.error, urllib.request, uuid

ROOT = pathlib.Path(__file__).resolve().parent.parent
URL = os.environ.get("MCP_GATEWAY", "http://127.0.0.1:18796/mcp")
BOOK = os.environ.get("FPL_MARBLES_BOOK", "fpl/avery/marbles")

def env_file(path):
    out = {}
    for line in pathlib.Path(path).read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1); out[k] = v.strip("'\"")
    return out

ENV = env_file("/home/ajmwagar/.config/mycelium/mcp-backend.env")
HEADERS = {
    "content-type": "application/json",
    "authorization": "Bearer " + ENV["MYCELIUM_MCP_TOKEN"],
    "x-mycelium-principal": "avery@fpl.dev",
    "x-mycelium-issuer": "https://sso.fpl.dev",
    "x-mycelium-subject": "a086eb62f416d17fc6bdb1e80354b113362f5bfad03185ae9e5992bcca770b7d",
    "x-mycelium-client": "marbles-regression",
    "x-mycelium-audience": "https://mcp.fpl.dev/mcp",
    "x-mycelium-tenant": "fpl",
    "x-mycelium-scopes": "mcp:read mcp:tasks:write mcp:dispatch",
}

def rpc(name, args=None, rid=None):
    rid = rid or f"marbles-reg-{name}-{uuid.uuid4().hex[:10]}"
    h = dict(HEADERS); h["x-request-id"] = rid
    body = json.dumps({"jsonrpc": "2.0", "id": rid, "method": "tools/call", "params": {"name": name, "arguments": args or {}}}).encode()
    req = urllib.request.Request(URL, data=body, headers=h, method="POST")
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            status, data = resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as err:
        status, data = err.code, json.loads(err.read().decode())
    ms = round((time.perf_counter() - started) * 1000, 1)
    assert status == 200 and "error" not in data, {"rid": rid, "status": status, "tool": name, "error": data.get("error")}
    return data["result"]["structuredContent"], rid, ms, data

def mb(*args, limit=2000):
    env = dict(os.environ); env["FUNGOS_RECORDS_BOOK"] = BOOK
    p = subprocess.run(["mb", *args], capture_output=True, text=True, env=env, timeout=60)
    assert p.returncode == 0, f"mb {args}: {p.stderr[:300]}"
    return json.loads(p.stdout)

def task_ids(rows): return [r.get("id") for r in rows]

def main():
    manifest = mb("manifest")
    r1 = []
    for round_no in (1, 2):
        # Default page + cursor paging
        p1, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "limit": 2})
        assert task_ids(p1["tasks"]) == task_ids(mb("list", "--json", "--limit", "3")[:2]), p1
        assert p1["next_cursor"], p1
        p2, rid2, ms2, _ = rpc("tasks_list", {"desktop": "fpl", "limit": 2, "cursor": p1["next_cursor"]})
        assert p2["cursor"]["offset"] == 2 and p2["tasks"] and "error" not in p2, p2
        p3, rid3, ms3, _ = rpc("tasks_list", {"desktop": "fpl", "limit": 2, "cursor": p2["next_cursor"]})
        assert p3["cursor"]["offset"] == 4 and p3["tasks"] and "error" not in p3, p3
        assert not ({t["id"] for t in p1["tasks"]} & {t["id"] for t in p2["tasks"]})
        r1.append(("page2", rid2, ms2, len(p2["tasks"])))
        r1.append(("page3", rid3, ms3, len(p3["tasks"])))
        # all=true must include the closed-capable list, matching mb list --all
        allp, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "all": True, "limit": 20})
        expect_all = mb("list", "--all", "--json", "--limit", "21")[:20]
        assert task_ids(allp["tasks"]) == task_ids(expect_all), (task_ids(allp["tasks"]), task_ids(expect_all))
        r1.append(("all", rid, ms, len(allp["tasks"])))
        # project filter (global mb --project before list)
        proj, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "project": "mycelium", "limit": 20})
        expect_proj = mb("--project", "mycelium", "list", "--json", "--limit", "21")[:20]
        assert task_ids(proj["tasks"]) == task_ids(expect_proj), (task_ids(proj["tasks"]), task_ids(expect_proj))
        r1.append(("project-mycelium", rid, ms, len(proj["tasks"])))
        # epic filter
        epic, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "issue_type": "epic", "all": True, "limit": 20})
        expect_epic = mb("search", "--type", "epic", "--all", "--limit", "200", "--json")
        assert task_ids(epic["tasks"]) == task_ids(expect_epic[:20]), epic
        assert epic["total_fetched"] == len(expect_epic), (epic["total_fetched"], len(expect_epic))
        r1.append(("epic", rid, ms, len(epic["tasks"]), epic["total_fetched"]))
        # ready/blocked
        ready, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "ready": True, "limit": 20})
        assert task_ids(ready["tasks"]) == task_ids(mb("ready", "--limit", "21", "--json")[:20]), ready
        r1.append(("ready", rid, ms, len(ready["tasks"])))
        # closed semantics: status=closed must return only closed rows (--all applied)
        closed, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "status": "closed", "limit": 20})
        expect_closed = mb("search", "--status", "closed", "--all", "--limit", "200", "--json")
        assert task_ids(closed["tasks"]) == task_ids(expect_closed[:20]), closed
        assert all(t.get("status") == "closed" for t in closed["tasks"]), closed
        r1.append(("closed", rid, ms, len(closed["tasks"]), closed["total_fetched"]))
        blocked, rid, ms, _ = rpc("tasks_list", {"desktop": "fpl", "blocked": True, "limit": 20})
        expect_blocked = mb("search", "--blocked", "--limit", "200", "--json")
        assert task_ids(blocked["tasks"]) == task_ids(expect_blocked[:20]), blocked
        r1.append(("blocked", rid, ms, len(blocked["tasks"])))
        # manifest/get/dry-run/desktops/directors
        man, rid, ms, _ = rpc("tasks_manifest", {"desktop": "fpl"})
        assert man["manifest"]["version"] == manifest["version"] and len(man["manifest"]["operations"]) == len(manifest["operations"])
        r1.append(("manifest", rid, ms, len(man["manifest"]["operations"])))
        task_id = p1["tasks"][0]["id"]
        got, rid, ms, _ = rpc("tasks_get", {"desktop": "fpl", "task_id": task_id})
        assert got["task"]["id"] == task_id and got.get("revision", {}).get("revision") is not None, got
        r1.append(("get", rid, ms, task_id))
        prop, rid, ms, _ = rpc("tasks_propose", {"desktop": "fpl", "operations": [{"op": "update", "task_id": task_id, "append_notes": "[regression dry-run only]"}]})
        assert prop.get("status") == "proposed" and prop.get("dry_run") is True and prop.get("count") == 1, prop
        r1.append(("dry-run", rid, ms, prop.get("status")))
        desks, rid, ms, _ = rpc("desktops_list", {"desktop": "fpl"})
        assert "fpl" in [d["id"] for d in desks["desktops"]]
        r1.append(("desktops", rid, ms, len(desks["desktops"])))
        directors, rid, ms, _ = rpc("directors_list", {"desktop": "fpl"})
        assert len(directors.get("directors", [])) == 5, directors
        r1.append(("directors", rid, ms, len(directors["directors"])))
    for row in r1:
        print("PASS", json.dumps(row))
    print("MARBLES TASKS REGRESSION PASS")

if __name__ == "__main__":
    main()
