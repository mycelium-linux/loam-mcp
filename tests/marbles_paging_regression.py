#!/usr/bin/env python3
"""Full-book Marbles paging/filter/stats regression; canonical Records comparison."""
import json, os, pathlib, subprocess, time, urllib.error, urllib.request, uuid

ROOT = pathlib.Path(__file__).resolve().parent.parent
URL = os.environ.get("MCP_GATEWAY", "http://127.0.0.1:18796/mcp")
BOOK = os.environ.get("FPL_MARBLES_BOOK", "fpl/avery/marbles")
CAP = 5000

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
    "x-mycelium-client": "marbles-paging-regression",
    "x-mycelium-audience": "https://mcp.fpl.dev/mcp",
    "x-mycelium-tenant": "fpl",
    "x-mycelium-scopes": "mcp:read mcp:tasks:write mcp:dispatch",
}

def rpc(name, args=None, rid=None):
    rid = rid or f"page-reg-{name}-{uuid.uuid4().hex[:10]}"
    h = dict(HEADERS); h["x-request-id"] = rid
    body = json.dumps({"jsonrpc": "2.0", "id": rid, "method": "tools/call", "params": {"name": name, "arguments": args or {}}}).encode()
    req = urllib.request.Request(URL, data=body, headers=h, method="POST")
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            status, data = resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as err:
        status, data = err.code, json.loads(err.read().decode())
    ms = round((time.perf_counter() - t) * 1000, 1)
    assert status == 200 and "error" not in data, {"rid": rid, "status": status, "tool": name, "error": data.get("error")}
    return data["result"]["structuredContent"], rid, ms

def mb(*args):
    env = dict(os.environ); env["FUNGOS_RECORDS_BOOK"] = BOOK
    p = subprocess.run(["mb", *args], capture_output=True, text=True, env=env, timeout=60)
    assert p.returncode == 0, f"mb {args}: {p.stderr[:300]}"
    return json.loads(p.stdout)

def paged(args, limit=50):
    cursor = None; rows = []; cursor_seen = 0
    while True:
        a = dict(args); a["limit"] = limit
        if cursor: a["cursor"] = cursor
        sc, rid, ms = rpc("tasks_list", a)
        page = sc.get("tasks", [])
        rows.extend(page)
        assert sc.get("total_known") is True, {"rid": rid, "total_known": sc.get("total_known")}
        assert sc.get("continuation_required") is False, {"rid": rid, "continuation_required": sc.get("continuation_required")}
        cursor = sc.get("next_cursor")
        if cursor:
            assert sc.get("complete") is False and sc.get("truncated") is True, {"rid": rid, "cursor": cursor, "complete": sc.get("complete")}
            cursor_seen += 1
            assert cursor_seen < 100
        else:
            assert sc.get("complete") is True and sc.get("truncated") is False, {"rid": rid, "complete": sc.get("complete"), "truncated": sc.get("truncated"), "total_matched": sc.get("total_matched")}
            return rows, sc

def main():
    canonical = mb("list", "--all", "--json", "--limit", str(CAP))
    canonical_ids = [r["id"] for r in canonical]
    assert len(canonical) < CAP, "canonical book reached bounded projection cap"
    # 1. True unfiltered all=true paging: every canonical row exactly once, no gaps.
    rows, last = paged({"desktop": "fpl", "all": True})
    ids = [r["id"] for r in rows]
    canonical_after = mb("list", "--all", "--json", "--limit", str(CAP))
    after_ids = [r["id"] for r in canonical_after]
    assert len(ids) == len(set(ids)), (len(ids), len(set(ids)))
    assert set(ids).issubset(set(after_ids)), "paged rows absent from canonical book"
    if after_ids == canonical_ids:
        assert ids == canonical_ids, "unfiltered paging order/gaps mismatch canonical mb list --all"
        assert last["total_matched"] == len(canonical_ids) and last["total_fetched"] == len(canonical_ids), last
    else:
        # Live book grew during the 36-page walk: additions may append; the walked
        # prefix must still be gap-free/unique and every pre-existing row covered.
        assert len(after_ids) >= len(canonical_ids), "book shrank during paging"
        assert set(canonical_ids).issubset(set(ids)), (len(canonical_ids), len(ids))
        assert ids == after_ids[:len(ids)], "concurrent append shifted previous paging order"
        assert last["total_matched"] == len(after_ids) and last["total_fetched"] == len(after_ids), last
        print("NOTE live book mutated during walk", len(canonical_ids), "->", len(after_ids), "no duplicates/gaps in walked prefix")
    print("PASS full unfiltered all=true paging", len(ids), "unique", len(set(ids)), "canonical", len(after_ids), "complete=true")

    # 2. Closed status semantics and filtered full pagination.
    closed = [r for r in canonical if r.get("status") == "closed"]
    closed_rows, last = paged({"desktop": "fpl", "status": "closed"})
    assert [r["id"] for r in closed_rows] == [r["id"] for r in closed], "closed filter mismatch"
    assert all(r.get("status") == "closed" for r in closed_rows)
    print("PASS closed filter paging", len(closed_rows), "rows")

    for label, args, pred in [
        ("epic", {"desktop": "fpl", "issue_type": "epic", "all": True}, lambda r: r.get("issue_type") == "epic"),
        ("in_progress", {"desktop": "fpl", "status": "in_progress"}, lambda r: r.get("status") == "in_progress"),
        ("review", {"desktop": "fpl", "status": "review"}, lambda r: r.get("status") == "review"),
        ("blocked", {"desktop": "fpl", "blocked": True}, lambda r: r.get("status") != "closed" and (r.get("status") == "blocked" or int(r.get("dependency_count") or 0) > 0)),
        ("project=mycelium", {"desktop": "fpl", "project": "mycelium", "all": True}, lambda r: r.get("project") == "mycelium"),
    ]:
        expected = [r["id"] for r in canonical if pred(r)]
        got, last = paged(args)
        got_ids = [r["id"] for r in got]
        assert len(got_ids) == len(set(got_ids)) == len(expected), (label, len(got_ids), len(set(got_ids)), len(expected))
        assert got_ids == expected, (label, "mismatch", len(expected))
        assert last["total_matched"] == len(expected) and last["total_fetched"] >= last["total_matched"], (label, last["total_matched"], last["total_fetched"], len(expected))
        print("PASS filter full paging", label, len(got_ids), "unique", len(set(got_ids)))

    # union of filters must be a subset of canonical and cover >201 rows / many projects.
    union = set()
    projects = set()
    for label, args, pred in [
        ("epic", {"desktop": "fpl", "issue_type": "epic", "all": True}, lambda r: r.get("issue_type") == "epic"),
        ("in_progress", {"desktop": "fpl", "status": "in_progress"}, lambda r: r.get("status") == "in_progress"),
        ("review", {"desktop": "fpl", "status": "review"}, lambda r: r.get("status") == "review"),
        ("blocked", {"desktop": "fpl", "blocked": True}, lambda r: r.get("status") != "closed" and (r.get("status") == "blocked" or int(r.get("dependency_count") or 0) > 0)),
    ]:
        got, _ = paged(args)
        union.update(r["id"] for r in got); projects.update(r.get("project") for r in got)
    assert union.issubset(set(canonical_ids)) and len(union) > 201 and len(projects) >= 23, (len(union), len(projects))
    print("PASS filter union", len(union), "projects", len(projects))

    # 3. Exact project/backlog stats exposure (mb stats/portfolio).
    stats, rid, ms = rpc("tasks_stats", {"desktop": "fpl"})
    raw_stats = mb("stats")
    raw_portfolio = mb("portfolio")
    assert stats["stats"]["total"] == len(canonical) == sum(v["total"] for v in raw_stats.values()), stats["stats"]
    assert stats["stats"]["projects"] == len(raw_stats), stats["stats"]
    assert stats["stats"]["by_project"] == raw_stats, "per-project stats mismatch"
    assert stats["backlog"]["totals"] == raw_portfolio["totals"], (stats["backlog"], raw_portfolio["totals"])
    print("PASS tasks_stats", rid, ms, "projects", stats["stats"]["projects"], "total", stats["stats"]["total"], "ready", stats["backlog"]["totals"]["ready"])

    # 4. Native move operation is exported; update still has no --project.
    manifest, rid, ms = rpc("tasks_manifest", {"desktop": "fpl"})
    ops = {o["name"]: o for o in manifest["manifest"]["operations"]}
    assert "move" in ops, "native move operation missing"
    assert ops["move"].get("mode") == "routine_write" and ops["move"].get("cas") == "--expect-revision", ops["move"]
    assert "--project" not in ops["update"]["args"], "unexpected update --project support"
    assert "project rm" in ops
    print("PASS move manifest: native move present; update lacks --project")
    print("MARBLES PAGING REGRESSION PASS")

if __name__ == "__main__":
    main()
