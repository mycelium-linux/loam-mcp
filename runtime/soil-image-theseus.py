#!/usr/bin/env python3
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Persistent Theseus harness image runtime for loamd.

Transport only. loamd owns the image, its lifecycle, grants and deadlines. This
adapter starts the existing canonical Soil interpreter once, loads the Theseus
harness sources once, then forwards `eval` requests to that same live session.
It does not implement a second evaluator, scheduler, or records store.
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

ROOT = pathlib.Path(os.environ.get("THESEUS_ROOT", "/home/ajmwagar/src/theseus-repl"))
SOIL_ROOT = pathlib.Path(os.environ.get("THESEUS_IMAGE_SOIL_ROOT", "/home/ajmwagar/src/fungOS/soil"))
SOIL_LANG = os.environ.get(
    "THESEUS_IMAGE_SOIL_LANG",
    "/home/ajmwagar/.local/share/soil/bin/soil-lang",
)
INFERENCE_CONFIG = os.environ.get(
    "THESEUS_IMAGE_INFERENCE_CONFIG", "/home/ajmwagar/.config/theseus/inference.toml"
)
INFERENCE_PROFILE = os.environ.get("THESEUS_IMAGE_INFERENCE_PROFILE", "opencode-go")

BINDINGS = [
    "crates/soil-lang/stdlib/prelude.soil",
    "crates/soil-lang/stdlib/cli.soil",
    "crates/soil-lang/bindings/soil-records.soil",
    "crates/soil-lang/bindings/soil-time.soil",
    "crates/soil-lang/bindings/soil-vfs.soil",
    "crates/soil-lang/bindings/soil-vfs-mut.soil",
    "crates/soil-lang/bindings/soil-inference.soil",
    "crates/soil-lang/bindings/soil-unibus.soil",
    "crates/soil-lang/bindings/wasi-cli.soil",
]
HARNESS = [
    "harness/src/capabilities.soil",
    "harness/src/tools.soil",
    "harness/src/mcp_server.soil",
    "harness/src/memory.soil",
    "harness/src/profile.soil",
    "harness/src/settings.soil",
    "harness/src/inference.soil",
    "harness/src/threads.soil",
    "harness/src/events.soil",
    "harness/src/hooks.soil",
    "harness/src/prompt.soil",
    "harness/src/skills.soil",
    "harness/src/lib/records.soil",
    "harness/src/lib/text.soil",
    "harness/src/lib/walk.soil",
    "harness/src/language_gate.soil",
    "harness/src/skills/gates.soil",
    "harness/src/skills/hackathon.soil",
    "harness/src/skills/soil-repl.soil",
    "harness/src/agent.soil",
    "harness/src/codemode.soil",
    "harness/src/channels.soil",
    "harness/src/bus.soil",
    "harness/src/control.soil",
    "harness/src/director.soil",
    "harness/src/director_sprint.soil",
    "harness/src/director_manage.soil",
    "harness/src/inference_control.soil",
    "harness/src/director_policy.soil",
    "harness/src/directors.soil",
    "harness/src/theseus.soil",
    "harness/src/title.soil",
]
CLI = "harness/cli.soil"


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
            raise RuntimeError("source image requires workspace and records roots")
        cmd = [
            SOIL_LANG,
            "--repl",
            "--prelude",
            str(SOIL_ROOT / "crates/soil-lang/stdlib/prelude.soil"),
        ]
        for rel in BINDINGS[1:]:
            cmd.append(str(SOIL_ROOT / rel))
        for rel in HARNESS:
            cmd.append(str(ROOT / rel))
        cmd.append(str(ROOT / CLI))
        cmd.extend(
            [
                "--workspace-root",
                self.workspace,
                "--records-root",
                self.records,
                "--book",
                self.book,
                "--allow-exec",
                "--allow-process",
                "--inference-config",
                INFERENCE_CONFIG,
                "--inference-profile",
                INFERENCE_PROFILE,
            ]
        )
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            cwd=str(ROOT),
        )
        threading.Thread(target=self._drain_err, daemon=True).start()
        time.sleep(0.05)
        self._load_wit_adapter()

    def _load_wit_adapter(self):
        path = os.environ.get(
            "LOAM_IMAGE_WIT_SOIL",
            str(pathlib.Path(__file__).with_name("wit-projection.soil")),
        )
        if not os.path.exists(path):
            return
        result, err = self._command('(load "%s")' % path, 30.0)
        if err:
            raise RuntimeError("load WIT projection adapter %s: %s" % (path, err))
        self.loaded[path] = pathlib.Path(path).read_text()

    def _drain_err(self):
        for line in self.proc.stderr:
            with self.err_lock:
                self.err_lines.append(line.rstrip("\n"))
                if len(self.err_lines) > 400:
                    self.err_lines = self.err_lines[-400:]

    def _err_tail(self):
        with self.err_lock:
            tail = list(self.err_lines)
        return "\n".join(tail[-12:])

    def _read_until_quiet(self, timeout, quiet=0.05):
        """Read bytes until the interpreter has been quiet for `quiet` seconds.

        The canonical REPL prompts without a trailing newline, so a line-based
        reader cannot see that it is idle. Byte reads plus a quiet window give a
        real "prompt returned" signal without a fixed per-call sleep.
        """
        fd = self.proc.stdout.fileno()
        buf = b""
        deadline = time.time() + timeout
        last = time.time()
        while True:
            now = time.time()
            if now >= deadline:
                break
            wait = min(quiet, deadline - now)
            ready, _, _ = select.select([fd], [], [], wait)
            if ready:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                buf += chunk
                last = time.time()
            elif buf and time.time() - last >= quiet:
                break
        return buf.decode("utf-8", "replace")

    @staticmethod
    def _clean_lines(text):
        lines = []
        for raw in text.splitlines():
            line = raw
            if line.startswith("... "):
                line = line[4:]
            elif line.startswith("> "):
                line = line[2:]
            if line:
                lines.append(line)
        return lines

    def _command(self, source, timeout=120.0):
        # Drain the idle prompt before sending work.
        self._read_until_quiet(0.03, 0.01)
        try:
            self.proc.stdin.write(source.rstrip("\n") + "\n")
            self.proc.stdin.flush()
        except Exception as exc:
            return None, str(exc)
        text = self._read_until_quiet(timeout)
        lines = self._clean_lines(text)
        if not lines:
            return None, self._err_tail() or "image eval returned no value"
        result = lines[-1]
        if result.startswith("Error:") or result.startswith("Error "):
            return None, result
        return result, None

    def load(self, path):
        try:
            candidate = pathlib.Path(path)
            if not candidate.is_absolute():
                candidate = pathlib.Path(self.workspace) / path
            source = candidate.read_text()
        except OSError as exc:
            return {"ok": False, "error": str(exc)}
        tmp = pathlib.Path(tempfile.gettempdir()) / (
            "soil-image-%s-%s.soil" % (os.getpid(), uuid.uuid4().hex)
        )
        tmp.write_text(source)
        result, err = self._command('(load "%s")' % str(tmp))
        try:
            tmp.unlink()
        except OSError:
            pass
        if err:
            return {"ok": False, "error": err}
        self.loaded[path] = source
        return {"ok": True, "result": {"session": self.name, "loaded": path, "result": result}}

    def eval(self, source, timeout=120.0):
        result, err = self._command(source, timeout)
        if err:
            return {"ok": False, "error": err}
        return {"ok": True, "result": {"session": self.name, "result": result}}

    def flush(self):
        files = [{"path": p, "source": s} for p, s in self.loaded.items()]
        return {
            "ok": True,
            "result": {"session": self.name, "files": files, "conflicts": [], "flushed": True},
        }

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
    default_name = "image"
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            req = json.loads(line)
        except Exception as exc:
            print(json.dumps({"ok": False, "error": "invalid request: %s" % exc}), flush=True)
            continue
        op = req.get("op")
        name = str(req.get("id") or req.get("name") or default_name)
        if op in ("start", "attach"):
            default_name = name
            old = runtimes.pop(name, None)
            if old:
                old.close()
            try:
                rt = Runtime(
                    req.get("workspace") or os.environ.get("LOAM_IMAGE_WORKSPACE"),
                    req.get("records") or os.environ.get("LOAM_IMAGE_RECORDS"),
                    req.get("book") or os.environ.get("LOAM_IMAGE_BOOK"),
                    name,
                )
                runtimes[name] = rt
                print(
                    json.dumps(
                        {"ok": True, "result": {"session": name, "image": name, "existing": False}}
                    ),
                    flush=True,
                )
            except Exception as exc:
                print(json.dumps({"ok": False, "error": str(exc)}), flush=True)
        elif op == "load":
            rt = runtimes.get(name) or (runtimes[default_name] if default_name in runtimes else None)
            print(
                json.dumps(rt.load(req.get("path", "")) if rt else {"ok": False, "error": "not attached"}),
                flush=True,
            )
        elif op == "eval":
            rt = runtimes.get(name) or (runtimes[default_name] if default_name in runtimes else None)
            print(
                json.dumps(rt.eval(req.get("source", "")) if rt else {"ok": False, "error": "not attached"}),
                flush=True,
            )
        elif op == "flush":
            rt = runtimes.get(name)
            print(json.dumps(rt.flush() if rt else {"ok": False, "error": "not attached"}), flush=True)
        elif op == "status":
            rt = runtimes.get(name)
            if not rt:
                print(json.dumps({"ok": False, "error": "not attached"}), flush=True)
            else:
                print(
                    json.dumps(
                        {"ok": True, "result": {"session": name, "attached": True, "loaded": list(rt.loaded)}}
                    ),
                    flush=True,
                )
        elif op == "detach":
            rt = runtimes.pop(name, None)
            if rt:
                rt.close()
            print(json.dumps({"ok": True, "result": {"session": name, "detached": True}}), flush=True)
        else:
            print(json.dumps({"ok": False, "error": "unsupported op %s" % op}), flush=True)
    for rt in runtimes.values():
        rt.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
