#!/usr/bin/env python3
# SPDX-License-Identifier: MIT OR Apache-2.0
"""External Loam image runtime backed by the existing Soil interpreter.

This is transport only: it starts soil-lang --repl with the existing WIT
bindings and forwards the Loam external-image load/eval/flush protocol. It does
not implement a second evaluator, registry, or scheduler.
"""
import json
import os
import pathlib
import select
import subprocess
import sys
import tempfile
import threading
import time
import uuid

ROOT = pathlib.Path(__file__).resolve().parent.parent
SOIL_ROOT = pathlib.Path(os.environ.get("THESEUS_IMAGE_SOIL_ROOT", "/home/ajmwagar/work/soil-native-mcp-endpoint"))
SOIL_LANG = os.environ.get("THESEUS_IMAGE_SOIL_LANG", "/home/ajmwagar/.local/share/soil/bin/soil-lang")
THESEUS_ROOT = pathlib.Path(os.environ.get("THESEUS_ROOT", "/home/ajmwagar/src/theseus-repl"))
FUNGOS_VFS = os.environ.get("THESEUS_IMAGE_FUNGOS_VFS", "/home/ajmwagar/.local/bin/fungos-vfs")
INFERENCE_CONFIG = os.environ.get("THESEUS_IMAGE_INFERENCE_CONFIG", "/home/ajmwagar/.config/theseus/inference.toml")
INFERENCE_PROFILE = os.environ.get("THESEUS_IMAGE_INFERENCE_PROFILE", "opencode-go")
# Debug tracing is opt-in (THESEUS_IMAGE_DEBUG=1); default off so the runtime
# does not write /tmp/soil-image-requests.log on every request.
DEBUG_TRACE = os.environ.get("THESEUS_IMAGE_DEBUG", "") not in ("", "0", "false")

# Canonical load order, mirroring src/theseus-repl/theseus (the gateway task
# record calls this "prelude + bindings + 32 harness sources + cli.soil").
# directors_inspect evaluates dm/view-current-at and ds/get-at, which live in
# director_manage.soil / director_sprint.soil; director_sprint loads
# director_comm.soil via a cwd-relative (load ...), so the interpreter must run
# with cwd=THESEUS_ROOT.
BINDINGS = [
    str(SOIL_ROOT / "crates/soil-lang/stdlib/cli.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/soil-records.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/soil-time.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/soil-vfs.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/soil-vfs-mut.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/soil-inference.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/soil-unibus.soil"),
    str(SOIL_ROOT / "crates/soil-lang/bindings/wasi-cli.soil"),
]
HARNESS = [
    "capabilities", "tools", "mcp_server", "memory", "profile", "settings",
    "inference", "threads", "events", "hooks", "prompt", "skills",
    "lib/records", "lib/text", "lib/walk", "language_gate",
    "skills/gates", "skills/hackathon", "skills/soil-repl",
    "agent", "codemode", "channels", "bus", "control",
    "director", "director_sprint", "director_manage", "inference_control",
    "director_policy", "directors", "theseus", "title",
]
HARNESS_FILES = [str(THESEUS_ROOT / "harness/src" / (name + ".soil")) for name in HARNESS]


class Runtime:
    def __init__(self, workspace, records, book, name):
        self.workspace = workspace or ""
        self.records = records or ""
        self.book = book or "soil"
        self.name = name or "image"
        self.proc = None
        self.loaded = {}
        self.err_lines = []
        self.err_lock = threading.Lock()
        self._start()

    def _start(self):
        if not self.workspace or not self.records:
            raise RuntimeError("external image attach requires workspace and records roots")
        missing = [p for p in BINDINGS + HARNESS_FILES if not pathlib.Path(p).exists()]
        if missing:
            raise RuntimeError("missing load sources: %s" % ", ".join(missing[:5]))
        cmd = [SOIL_LANG, "--prelude", str(SOIL_ROOT / "crates/soil-lang/stdlib/prelude.soil"),
               "--repl", "--allow-exec", "--allow-process",
               "--workspace-root", self.workspace, "--records-root", self.records,
               "--book", self.book, "--inference-config", INFERENCE_CONFIG,
               "--inference-profile", INFERENCE_PROFILE]
        cmd.extend(BINDINGS + HARNESS_FILES)
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, text=True, bufsize=1,
                                     cwd=str(THESEUS_ROOT))
        threading.Thread(target=self._drain_err, daemon=True).start()
        # The interpreter prints its first prompt; drain it.
        time.sleep(0.05)
        self._load_wit_adapter()

    def _load_wit_adapter(self):
        path = os.environ.get(
            "LOAM_IMAGE_WIT_SOIL",
            str(pathlib.Path(__file__).with_name("wit-projection.soil")),
        )
        if not os.path.exists(path):
            raise RuntimeError("missing WIT projection adapter %s" % path)
        result, err = self._command('(load "%s")' % path, 30.0)
        if err:
            raise RuntimeError("load WIT projection adapter %s: %s" % (path, err))
        self.loaded[path] = pathlib.Path(path).read_text()

    def _dbg(self, msg):
        if not DEBUG_TRACE:
            return
        try:
            with open("/tmp/soil-image-requests.log", "a") as fh:
                fh.write("%.3f %s\n" % (time.time(), msg))
        except OSError:
            pass

    def _drain_err(self):
        for line in self.proc.stderr:
            with self.err_lock:
                self.err_lines.append(line.rstrip("\n"))
                if len(self.err_lines) > 200:
                    self.err_lines = self.err_lines[-200:]

    def _err_tail(self):
        with self.err_lock:
            tail = list(self.err_lines)
        return "\n".join(tail[-8:])

    def _read_until(self, marker, timeout=30.0):
        lines = []
        deadline = time.time() + timeout
        while True:
            left = deadline - time.time()
            if left <= 0:
                self._dbg("_read_until TIMEOUT marker=%s lines=%r" % (marker, lines[-5:]))
                return None, lines
            ready, _, _ = select.select([self.proc.stdout], [], [], left)
            if not ready:
                self._dbg("_read_until select-idle marker=%s" % marker)
                return None, lines
            line = self.proc.stdout.readline()
            self._dbg("_read_until LINE %r" % line[:200])
            if line == "":
                return None, lines
            if marker in line:
                return lines, lines
            text = line.rstrip("\n")
            if text.startswith("... "):
                text = text[4:]
            elif text.startswith("> "):
                text = text[2:]
            if text:
                lines.append(text)

    def _command(self, source, timeout=30.0, quiet_after=0.5):
        # Protocol: write the form as ONE line, then read raw bytes from the
        # interpreter's stdout until the output goes quiet. No sentinel line:
        # the REPL emits its "> " prompt WITHOUT a trailing newline, so any
        # newline-based read (readline / marker println) can block forever on
        # a partial line (root cause of the 2026-12-17 eval hangs). The echo
        # of one form is: "> " + result + "\n" + next "> " prompt.
        try:
            self.proc.stdin.write(source.rstrip("\n") + "\n")
            self.proc.stdin.flush()
        except Exception as exc:
            return None, str(exc)
        fd = self.proc.stdout.fileno()
        chunks = []
        deadline = time.time() + timeout
        last_data = time.time()
        while True:
            now = time.time()
            left = deadline - now
            if left <= 0:
                self._dbg("_command TIMEOUT chunks=%r" % ("".join(chunks)[-200:],))
                if chunks:
                    break
                return None, self._err_tail() or "image eval timeout"
            if chunks and now - last_data >= quiet_after:
                break
            ready, _, _ = select.select([fd], [], [], min(left, 0.1))
            if not ready:
                continue
            data = os.read(fd, 65536)
            if not data:
                return None, self._err_tail() or "image exited"
            chunks.append(data.decode("utf-8", "replace"))
            last_data = time.time()
        text = "".join(chunks)
        self._dbg("_command RAW %r" % text[-300:])
        # Strip the REPL prompt artifacts: the leading "> " prompt prefix and
        # the trailing newline-less "> " prompt that follows the result.
        if text.startswith("> "):
            text = text[2:]
        text = text.rstrip("\n")
        if text.endswith("> "):
            text = text[:-2]
        text = text.rstrip("\n")
        result = text.split("\n")[-1] if text else "nil"
        if result.startswith("Error:") or result.startswith("Error "):
            return None, result
        return result, None

    def load(self, path):
        source = None
        if path.startswith("local@"):
            try:
                source = subprocess.check_output([FUNGOS_VFS, "--root", self.workspace, "get", path],
                                                 stderr=subprocess.PIPE).decode("utf-8")
            except subprocess.CalledProcessError as exc:
                return {"ok": False, "error": "vfs get failed: %s" % exc.stderr.decode("utf-8", "replace")}
        else:
            candidate = pathlib.Path(path)
            if not candidate.is_absolute():
                candidate = pathlib.Path(self.workspace) / path
            try:
                source = candidate.read_text()
            except OSError as exc:
                return {"ok": False, "error": str(exc)}
        tmp = pathlib.Path(tempfile.gettempdir()) / ("soil-image-%s-%s.soil" % (os.getpid(), uuid.uuid4().hex))
        tmp.write_text(source)
        result, err = self._command('(load "%s")' % str(tmp))
        try:
            tmp.unlink()
        except OSError:
            pass
        if err:
            return {"ok": False, "error": err}
        self.loaded[path] = source
        return {"ok": True, "result": {"session": self.name, "loaded": path, "result": "nil"}}

    def eval(self, source, timeout=30.0):
        result, err = self._command(source, timeout)
        if err:
            return {"ok": False, "error": err}
        return {"ok": True, "result": {"session": self.name, "result": result}}

    def flush(self):
        files = []
        for path, source in self.loaded.items():
            files.append({"path": path, "source": source})
        return {"ok": True, "result": {"session": self.name, "files": files, "conflicts": [], "flushed": True}}

    def close(self):
        try:
            self.proc.stdin.close()
        except Exception:
            pass
        try:
            self.proc.terminate()
        except Exception:
            pass


def main():
    runtimes = {}
    last = None  # loamd sends eval/load/flush/status/stop without an id
    req_log = pathlib.Path("/tmp/soil-image-requests.log")
    def log(msg):
        if not DEBUG_TRACE:
            return
        try:
            with req_log.open("a") as fh:
                fh.write("%.3f %s\n" % (time.time(), msg))
        except OSError:
            pass
    for line in sys.stdin:
        if not line.strip():
            continue
        log("REQ " + line.strip()[:400])
        try:
            req = json.loads(line)
        except Exception as exc:
            print(json.dumps({"ok": False, "error": "invalid request: %s" % exc}), flush=True)
            continue
        op = req.get("op")
        name = str(req.get("name") or "image")
        if op in ("attach", "start"):
            old = runtimes.pop(name, None)
            if old:
                old.close()
            # This loamd build sends {"op":"start","id":...,"plan":...} without
            # workspace/records; fall back to the supervisor environment
            # (LOAM_IMAGE_WORKSPACE / LOAM_IMAGE_RECORDS / LOAM_IMAGE_BOOK).
            workspace = req.get("workspace") or os.environ.get("LOAM_IMAGE_WORKSPACE")
            records = req.get("records") or os.environ.get("LOAM_IMAGE_RECORDS")
            book = req.get("book") or os.environ.get("LOAM_IMAGE_BOOK") or "soil"
            name = str(req.get("id") or name)
            try:
                rt = Runtime(workspace, records, book, name)
                runtimes[name] = rt
                last = name
                print(json.dumps({"ok": True, "result": {"session": name, "image": name, "existing": False}}), flush=True)
            except Exception as exc:
                print(json.dumps({"ok": False, "error": str(exc)}), flush=True)
        elif op == "load":
            rt = runtimes.get(name if name in runtimes else last)
            print(json.dumps(rt.load(req.get("path", "")) if rt else {"ok": False, "error": "not attached"}), flush=True)
        elif op == "eval":
            rt = runtimes.get(name if name in runtimes else last)
            resp = rt.eval(req.get("source", "")) if rt else {"ok": False, "error": "not attached"}
            log("RESP eval " + json.dumps(resp)[:300])
            print(json.dumps(resp), flush=True)
        elif op == "flush":
            rt = runtimes.get(name if name in runtimes else last)
            print(json.dumps(rt.flush() if rt else {"ok": False, "error": "not attached"}), flush=True)
        elif op == "status":
            rt = runtimes.get(name if name in runtimes else last)
            if not rt:
                print(json.dumps({"ok": False, "error": "not attached"}), flush=True)
            else:
                print(json.dumps({"ok": True, "result": {"session": name, "attached": True,
                                                         "loaded": list(rt.loaded.keys())}}), flush=True)
        elif op in ("detach", "stop"):
            target = name if name in runtimes else last
            rt = runtimes.pop(target, None)
            if rt:
                rt.close()
            if last == target:
                last = None
            print(json.dumps({"ok": True, "result": {"session": target, "detached": True}}), flush=True)
        else:
            print(json.dumps({"ok": False, "error": "unsupported op %s" % op}), flush=True)
    for rt in runtimes.values():
        rt.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
