#!/usr/bin/env python3
"""Native Rust image runtime regression: missing projection, child exit/restart."""
import json, os, signal, subprocess, sys, time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("MCP_IMAGE_RUNTIME", os.path.join(ROOT, "target/release/mcp-image-runtime"))
ADAPTER = os.environ.get("LOAM_IMAGE_WIT_SOIL", os.path.join(ROOT, "runtime/wit-projection.soil"))
BASE = os.environ.copy()
BASE.update({
    "LOAM_IMAGE_WORKSPACE": os.environ.get("LOAM_IMAGE_WORKSPACE", "/home/ajmwagar/.local/share/theseus/vfs"),
    "LOAM_IMAGE_RECORDS": os.environ.get("LOAM_IMAGE_RECORDS", "/home/ajmwagar/.local/share/theseus/records"),
    "LOAM_IMAGE_BOOK": os.environ.get("LOAM_IMAGE_BOOK", "soil"),
    "THESEUS_IMAGE_SOIL_ROOT": os.environ.get("THESEUS_IMAGE_SOIL_ROOT", "/home/ajmwagar/work/soil-native-mcp-endpoint"),
    "THESEUS_ROOT": os.environ.get("THESEUS_ROOT", "/home/ajmwagar/src/theseus-repl"),
    "LOAM_IMAGE_WIT_SOIL": ADAPTER,
})

def session(env=None):
    p = subprocess.Popen([BIN], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env or BASE)
    def req(obj):
        p.stdin.write(json.dumps(obj) + "\n"); p.stdin.flush()
        line = p.stdout.readline()
        if not line:
            raise AssertionError(f"runtime exited early: {p.stderr.read()[:500]}")
        return json.loads(line)
    return p, req

def main():
    # 1. Missing projection must fail closed, never start an unprojected child.
    missing = dict(BASE); missing["LOAM_IMAGE_WIT_SOIL"] = "/tmp/missing-wit-projection-regression.soil"
    p, req = session(missing)
    r = req({"op": "start", "id": "theseus"})
    assert r.get("ok") is False and "missing WIT projection adapter" in r.get("error", ""), r
    p.stdin.close(); p.wait(timeout=5)
    print("PASS missing projection fails closed")

    # 2. Start, eval, kill child, verify next eval restarts child and reloads projection.
    p, req = session()
    r = req({"op": "start", "id": "theseus"})
    assert r.get("ok") is True, r
    r = req({"op": "eval", "source": "(+ 20 22)"})
    assert r.get("ok") is True and r["result"]["result"] == "42", r
    st = req({"op": "status", "id": "theseus"})
    pid = st["result"]["child_pid"]
    assert st["result"]["child_alive"] is True and pid, st
    assert any("wit-projection.soil" in x for x in st["result"]["loaded"]), st
    os.kill(pid, signal.SIGKILL)
    time.sleep(0.3)
    st = req({"op": "status", "id": "theseus"})
    assert st["result"]["child_alive"] is False, st
    r = req({"op": "eval", "source": "(+ 1 2)"})
    assert r.get("ok") is True and r["result"]["result"] == "3", r
    st2 = req({"op": "status", "id": "theseus"})
    assert st2["result"]["child_alive"] is True and st2["result"]["child_pid"] != pid, st2
    assert any("wit-projection.soil" in x for x in st2["result"]["loaded"]), st2
    # Adapter must be usable after restart (authorization error is a valid typed projection response).
    src = '(wit/call "tasks_list" "{\\"desktop\\":\\"fpl\\",\\"limit\\":1}" "{\\"principal\\":\\"avery@fpl.dev\\",\\"env\\":{}}")'
    r = req({"op": "eval", "source": src})
    assert r.get("ok") is True and "__mcp_error" in r["result"]["result"], r
    req({"op": "stop", "id": "theseus"})
    p.stdin.close(); p.wait(timeout=5)
    print("PASS child exit/restart reloads projection and reuses service without restart")
    print("NATIVE RUNTIME REGRESSION PASS")

if __name__ == "__main__":
    main()
