#!/usr/bin/env python3
"""ACL preservation regression for bounded task projection and stats."""
import json, os, pathlib, subprocess, time

ROOT = pathlib.Path(__file__).resolve().parent.parent
BIN = os.environ.get("MCP_IMAGE_RUNTIME", str(ROOT / "target/release/mcp-image-runtime"))
ADAPTER = os.environ.get("LOAM_IMAGE_WIT_SOIL", str(ROOT / "runtime/wit-projection.soil"))
BENV = {}
for line in pathlib.Path("/home/ajmwagar/.config/mycelium/mcp-backend.env").read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1); BENV[k] = v.strip("'\"")
ENV = os.environ.copy(); ENV.update({
    "LOAM_IMAGE_WORKSPACE": "/home/ajmwagar/.local/share/theseus/vfs",
    "LOAM_IMAGE_RECORDS": "/home/ajmwagar/.local/share/theseus/records",
    "LOAM_IMAGE_BOOK": "soil",
    "THESEUS_IMAGE_SOIL_ROOT": "/home/ajmwagar/work/soil-native-mcp-endpoint",
    "THESEUS_ROOT": "/home/ajmwagar/src/theseus-repl",
    "LOAM_IMAGE_WIT_SOIL": ADAPTER,
})
principals = json.loads(BENV["MYCELIUM_MCP_PRINCIPALS"])
principals["restricted@fpl.test"] = {
    "owner": "restricted@fpl.test", "projects": [], "tasks": ["mycelium"], "write": [],
    "desktops": ["fpl"], "default_desktop": "fpl", "history": [], "tenant": "fpl",
}
CTX = {"principal": "restricted@fpl.test", "env": {
    "home": "/home/ajmwagar", "principals": json.dumps(principals),
    "desktops_dir": "/home/ajmwagar/.config/fungos/desktops",
    "vfs_bin": "/home/ajmwagar/.local/bin/fungos-vfs", "mb_bin": "/usr/local/bin/mb",
    "mb_policy": "/home/ajmwagar/.config/fungos/commands/mb.env",
    "task_projects": "mycelium", "tasks_lineage": "records",
}}

def main():
    p = subprocess.Popen([BIN], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=ENV)
    def req(o):
        p.stdin.write(json.dumps(o) + "\n"); p.stdin.flush()
        return json.loads(p.stdout.readline())
    try:
        assert req({"op": "start", "id": "theseus"})["ok"] is True
        src = f'(wit/call "tasks_list" {json.dumps(json.dumps({"desktop":"fpl","all":True,"limit":50}))} {json.dumps(json.dumps(CTX))})'
        r = req({"op": "eval", "source": src}); assert r["ok"], r
        page = json.loads(r["result"]["result"])
        assert page.get("total_matched", 0) > 0 and len(page.get("tasks", [])) == 50, page
        assert all(t.get("project") == "mycelium" for t in page["tasks"]), sorted({t.get("project") for t in page["tasks"]})
        assert page["scope"]["authorized_task_projects"] == ["mycelium"], page["scope"]
        src2 = f'(wit/call "tasks_stats" "{{}}" {json.dumps(json.dumps(CTX))})'
        r2 = req({"op": "eval", "source": src2}); assert r2["ok"], r2
        stats = json.loads(r2["result"]["result"])
        assert list(stats["stats"]["by_project"].keys()) == ["mycelium"], stats["stats"]["by_project"].keys()
        assert stats["backlog"] is None and stats["backlog_scope"] == "omitted-for-scoped-principal", stats
        print("PASS ACL restricted tasks_list rows only mycelium", page["total_matched"])
        print("PASS ACL restricted tasks_stats only mycelium project, backlog omitted")
        print("MARBLES ACL REGRESSION PASS")
    finally:
        try: req({"op": "stop", "id": "theseus"})
        except Exception: pass
        p.stdin.close(); p.wait(timeout=5)

if __name__ == "__main__":
    main()
