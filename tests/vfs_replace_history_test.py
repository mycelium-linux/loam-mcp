#!/usr/bin/env python3
"""Behavioral tests for VFS replace/history in runtime/wit-projection.soil.

No Soil/Loam runtime, cargo, or fungos-vfs binary is available in the
sandbox, so this harness (a) parses the whole projection with a small
s-expression reader (syntax check), (b) interprets the subset of Soil the
VFS tools use, with host-call session/exec backed by a real shell, and
(c) drives w/dispatch against a fake versioned fungos-vfs implementing
put [--base CID] CAS / get / stat / history / resolve / ls / mkdir over a
JSON store. It verifies projection logic and CAS semantics, NOT the real
Soil runtime or the real store CLI; those still need a fleet/bob check.
"""
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
SOIL = ROOT / "runtime" / "wit-projection.soil"
WIT = ROOT / "wit" / "mcp-tools" / "families.wit"

# --------------------------------------------------------------------------
# s-expression reader


class Sym(str):
    pass


class Kw(str):
    pass


def tokenize(text):
    i, n, line = 0, len(text), 1
    while i < n:
        ch = text[i]
        if ch == "\n":
            line += 1
            i += 1
        elif ch in " \t\r":
            i += 1
        elif ch == ";":
            while i < n and text[i] != "\n":
                i += 1
        elif ch in "()":
            yield ch, line
            i += 1
        elif ch == "'":
            yield "'", line
            i += 1
        elif ch == '"':
            j = i + 1
            out = []
            while j < n and text[j] != '"':
                if text[j] == "\\" and j + 1 < n:
                    nxt = text[j + 1]
                    out.append({"n": "\n", "t": "\t", "r": "\r"}.get(nxt, nxt))
                    j += 2
                else:
                    if text[j] == "\n":
                        line += 1
                    out.append(text[j])
                    j += 1
            yield ("STR", "".join(out)), line
            i = j + 1
        else:
            j = i
            while j < n and text[j] not in " \t\r\n();\"":
                j += 1
            yield text[i:j], line
            i = j


def parse(text):
    toks = list(tokenize(text))
    pos = 0

    def read():
        nonlocal pos
        tok, line = toks[pos]
        pos += 1
        if tok == "(":
            items = []
            while True:
                if pos >= len(toks):
                    raise SyntaxError(f"unclosed ( from line {line}")
                if toks[pos][0] == ")":
                    pos += 1
                    return items
                items.append(read())
        if tok == ")":
            raise SyntaxError(f"stray ) at line {line}")
        if tok == "'":
            return [Sym("quote"), read()]
        if isinstance(tok, tuple):
            return tok[1]
        if tok == "nil":
            return None
        if tok == "#t":
            return True
        if tok == "#f":
            return False
        if tok.startswith(":"):
            return Kw(tok[1:])
        if re.fullmatch(r"-?\d+", tok):
            return int(tok)
        return Sym(tok)

    forms = []
    while pos < len(toks):
        forms.append(read())
    return forms


# --------------------------------------------------------------------------
# Soil subset interpreter. Values: None=nil, True/False, int, str, Kw,
# Sym (quoted), list; alists are lists of [Kw, value] pairs.

FUNCS = {}
HOME = None


def truthy(v):
    return v is not None and v is not False


def field(obj, key):
    if isinstance(obj, list):
        for pair in obj:
            if isinstance(pair, list) and len(pair) == 2 and isinstance(pair[0], Kw) \
                    and pair[0] == key:
                return pair[1]
    return None


def to_jsonable(v):
    if isinstance(v, list):
        if v and all(isinstance(p, list) and len(p) == 2 and isinstance(p[0], Kw)
                     for p in v):
            return {str(p[0]): to_jsonable(p[1]) for p in v}
        return [to_jsonable(x) for x in v]
    if isinstance(v, (Kw, Sym)):
        return str(v)
    return v


def from_jsonable(v):
    if isinstance(v, dict):
        return [[Kw(k), from_jsonable(x)] for k, x in v.items()]
    if isinstance(v, list):
        return [from_jsonable(x) for x in v]
    return v


def soil_str(v):
    if v is None:
        return "nil"
    if v is True:
        return "#t"
    if v is False:
        return "#f"
    if isinstance(v, Kw):
        return ":" + str(v)
    return str(v)


def host_exec(command):
    env = dict(os.environ, HOME=str(HOME))
    r = subprocess.run(["bash", "-c", command], capture_output=True,
                       text=True, env=env, timeout=60)
    return [[Kw("ok"), True],
            [Kw("value"), [[Kw("status"), r.returncode],
                           [Kw("stdout"), r.stdout],
                           [Kw("stderr"), r.stderr]]]]


BUILTINS = {}


def builtin(name):
    def deco(fn):
        BUILTINS[name] = fn
        return fn
    return deco


@builtin("str")
def _str(args):
    return "".join(soil_str(a) for a in args)


@builtin("field")
def _field(args):
    return field(args[0], str(args[1]))


@builtin("list")
def _list(args):
    return list(args)


@builtin("cons")
def _cons(args):
    return [args[0]] + list(args[1] or [])


@builtin("first")
def _first(args):
    return args[0][0] if args[0] else None


@builtin("rest")
def _rest(args):
    return list(args[0][1:]) if args[0] else None


@builtin("nth")
def _nth(args):
    xs = args[1] or []
    return xs[args[0]] if args[0] < len(xs) else None


@builtin("length")
def _length(args):
    return len(args[0]) if args[0] is not None else 0


@builtin("take")
def _take(args):
    return list((args[1] or [])[:args[0]])


@builtin("drop")
def _drop(args):
    return list((args[1] or [])[args[0]:])


@builtin("append")
def _append(args):
    out = []
    for a in args:
        out += list(a or [])
    return out


@builtin("last-of")
def _last(args):
    return args[0][-1] if args[0] else None


@builtin("nil?")
def _nil(args):
    return args[0] is None or args[0] == []


@builtin("not")
def _not(args):
    return not truthy(args[0])


@builtin("=")
def _eq(args):
    return all(a == args[0] and type(a) is type(args[0]) or
               (isinstance(a, (int, float)) and isinstance(args[0], (int, float))
                and a == args[0])
               for a in args[1:])


for _name, _op in [("<", lambda a, b: a < b), (">", lambda a, b: a > b),
                   ("<=", lambda a, b: a <= b), (">=", lambda a, b: a >= b)]:
    BUILTINS[_name] = (lambda op: lambda args: op(args[0], args[1]))(_op)
BUILTINS["+"] = lambda args: sum(args)
BUILTINS["-"] = lambda args: args[0] - sum(args[1:]) if len(args) > 1 else -args[0]
BUILTINS["*"] = lambda args: __import__("functools").reduce(lambda a, b: a * b, args, 1)


@builtin("map")
def _map(args):
    return [call(str(args[0]), [x]) for x in (args[1] or [])]


@builtin("map-with")
def _map_with(args):
    return [call(str(args[0]), [x, args[1]]) for x in (args[2] or [])]


@builtin("filter")
def _filter(args):
    return [x for x in (args[1] or []) if truthy(call(str(args[0]), [x]))]


@builtin("filter-with")
def _filter_with(args):
    return [x for x in (args[2] or []) if truthy(call(str(args[0]), [x, args[1]]))]


@builtin("string-chars")
def _chars(args):
    return list(str(args[0]))


@builtin("string-join")
def _join(args):
    return str(args[1]).join(soil_str(x) for x in (args[0] or []))


@builtin("string-split")
def _split(args):
    return str(args[0]).split(str(args[1]))


@builtin("string-replace")
def _replace(args):
    return str(args[0]).replace(str(args[1]), str(args[2]))


@builtin("string-trim")
def _trim(args):
    return str(args[0]).strip()


@builtin("string-contains?")
def _contains(args):
    return str(args[1]) in str(args[0])


@builtin("json-encode")
def _jenc(args):
    return json.dumps(to_jsonable(args[0]), separators=(",", ":"))


@builtin("json-decode")
def _jdec(args):
    return from_jsonable(json.loads(args[0]))


@builtin("ok?")
def _ok(args):
    return field(args[0], "ok") is True


@builtin("value")
def _value(args):
    return field(args[0], "value")


@builtin("host-call")
def _host(args):
    assert args[0] == "session" and args[1] == "exec", args[:2]
    return host_exec(args[2][0])


@builtin("println")
def _println(args):
    print(soil_str(args[0]))
    return None


def ev(form, env):
    if isinstance(form, Sym):
        if form in env:
            return env[form]
        raise NameError(f"unbound symbol {form}")
    if not isinstance(form, list):
        return form
    if not form:
        return []
    head = form[0]
    if isinstance(head, Sym):
        name = str(head)
        if name == "quote":
            return form[1]
        if name == "if":
            if truthy(ev(form[1], env)):
                return ev(form[2], env)
            return ev(form[3], env) if len(form) > 3 else None
        if name == "cond":
            for clause in form[1:]:
                test = clause[0]
                if (isinstance(test, Sym) and str(test) == "else") or \
                        truthy(ev(test, env)):
                    result = None
                    for body in clause[1:]:
                        result = ev(body, env)
                    return result
            return None
        if name == "let":
            new = dict(env)
            for binding in form[1]:  # Soil let is sequential (let*)
                new[str(binding[0])] = ev(binding[1], new)
            result = None
            for body in form[2:]:
                result = ev(body, new)
            return result
        if name == "and":
            result = True
            for sub in form[1:]:
                result = ev(sub, env)
                if not truthy(result):
                    return result
            return result
        if name == "or":
            for sub in form[1:]:
                result = ev(sub, env)
                if truthy(result):
                    return result
            return None
        if name == "try-eval":
            quoted = ev(form[1], env)
            try:
                return [[Kw("ok"), True], [Kw("value"), ev(quoted, env)]]
            except Exception:
                return [[Kw("ok"), False], [Kw("value"), None]]
        args = [ev(a, env) for a in form[1:]]
        return call(name, args)
    raise TypeError(f"bad form {form!r}")


def call(name, args):
    if name in FUNCS:
        params, body = FUNCS[name]
        env = {str(p): a for p, a in zip(params, args)}
        result = None
        for form in body:
            result = ev(form, env)
        return result
    if name in BUILTINS:
        return BUILTINS[name](args)
    raise NameError(f"unknown function {name}")


def load_soil():
    forms = parse(SOIL.read_text())
    for form in forms:
        if isinstance(form, list) and form and isinstance(form[0], Sym) \
                and str(form[0]) == "defun":
            FUNCS[str(form[1])] = (form[2], form[3:])
    return forms


# --------------------------------------------------------------------------
# fake versioned fungos-vfs

FAKE_VFS = r'''#!/usr/bin/env python3
import hashlib, json, os, pathlib, sys, time
args = sys.argv[1:]
root = None
if args[:1] == ["--root"]:
    root = pathlib.Path(args[1]); args = args[2:]
store_path = root / ".fake-vfs.json"
store = json.loads(store_path.read_text()) if store_path.exists() else {"paths": {}, "blobs": {}}
def save():
    root.mkdir(parents=True, exist_ok=True)
    store_path.write_text(json.dumps(store))
def cid(data):
    return "blake3:" + hashlib.sha256(data).hexdigest()
def opt(name, default=None):
    return args[args.index(name) + 1] if name in args else default
cmd = args[0] if args else ""
if cmd == "put":
    src, path = args[1], args[2]
    data = pathlib.Path(src).read_bytes()
    base = opt("--base")
    hist = store["paths"].get(path, [])
    head = hist[-1] if hist else None
    if base is not None and (head is None or head["content_id"] != base):
        print(f"base mismatch: head is {head['content_id'] if head else 'absent'}", file=sys.stderr); sys.exit(3)
    c = cid(data)
    store["blobs"][c] = data.hex()
    row = {"version": (head["version"] + 1 if head else 1), "content_id": c,
           "size": len(data), "created_at_ms": int(time.time() * 1000),
           "actor": opt("--actor", "unknown"), "origin": "fake",
           "media_type": opt("--media-type", "application/octet-stream")}
    hist.append(row); store["paths"][path] = hist; save()
    print(json.dumps({"content_id": c, "version": row["version"], "size": len(data), "path": path}))
elif cmd == "stat":
    hist = store["paths"].get(args[1])
    if not hist:
        print("not found", file=sys.stderr); sys.exit(1)
    head = dict(hist[-1]); head["path"] = args[1]
    print(json.dumps(head))
elif cmd == "history":
    hist = store["paths"].get(args[1])
    if not hist:
        print("not found", file=sys.stderr); sys.exit(1)
    print(json.dumps(hist))  # oldest-first; projection must sort
elif cmd == "get":
    target, out = args[1], opt("--output")
    if target.startswith("blake3:"):
        if target not in store["blobs"]:
            print("not found", file=sys.stderr); sys.exit(1)
        data = bytes.fromhex(store["blobs"][target])
    else:
        hist = store["paths"].get(target)
        if not hist:
            print("not found", file=sys.stderr); sys.exit(1)
        data = bytes.fromhex(store["blobs"][hist[-1]["content_id"]])
    pathlib.Path(out).write_bytes(data)
elif cmd == "resolve":
    for path, hist in store["paths"].items():
        for row in hist:
            if row["content_id"] == args[1]:
                print(json.dumps({"path": path, "content_id": args[1]})); sys.exit(0)
    print("not found", file=sys.stderr); sys.exit(1)
elif cmd == "ls":
    print(json.dumps([{"path": p, "content_id": h[-1]["content_id"]} for p, h in store["paths"].items()]))
elif cmd == "mkdir":
    print(json.dumps({"path": args[1]}))
elif cmd == "find":
    print(json.dumps([]))
else:
    print(f"unknown command {cmd}", file=sys.stderr); sys.exit(2)
'''


def main():
    global HOME
    forms = load_soil()
    print(f"parsed {len(forms)} top-level forms, {len(FUNCS)} defuns")

    tmp = pathlib.Path(tempfile.mkdtemp(prefix="vfs-replace-test-"))
    HOME = tmp / "home"
    HOME.mkdir(parents=True)
    fake = tmp / "fungos-vfs"
    fake.write_text(FAKE_VFS)
    fake.chmod(0o755)
    desktops = tmp / "desktops"
    desktops.mkdir()
    for name in ("alpha", "beta"):
        root = tmp / f"root-{name}"
        root.mkdir()
        (desktops / f"{name}.toml").write_text(
            f'id = "{name}"\nname = "{name}"\nroot = "{root}"\n')
    state = tmp / "state"
    state.mkdir()
    ctx = from_jsonable({
        "principal": "alice",
        "headers": {},
        "env": {
            "home": str(HOME),
            "desktops_dir": str(desktops),
            "state_dir": str(state),
            "vfs_bin": str(fake),
            "principals": json.dumps(
                {"alice": {"desktops": ["alpha"], "default_desktop": "alpha"}}),
        },
    })

    def tool(name, args):
        result = call("w/dispatch", [name, from_jsonable(args), ctx])
        return to_jsonable(result)

    def err_code(result):
        return result.get("__mcp_error", {}).get("code")

    checks = []

    def check(label, cond, detail=""):
        checks.append((label, bool(cond), detail))
        print(("PASS " if cond else "FAIL ") + label +
              ("" if cond else f"  {detail}"))

    # create (default mode, back-compat)
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/a.md",
                           "text": "one\n"})
    check("create v1", r.get("status") == "created" and r.get("version") == 1, r)
    cid1 = r["content_id"]
    check("create receipt fields",
          r.get("mode") == "create" and r.get("previous_content_id") is None
          and r.get("message_persisted") is False, r)

    # create on existing: unchanged refusal
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/a.md",
                           "text": "two\n"})
    check("create-existing refused -32009", err_code(r) == -32009, r)
    check("create-existing carries head",
          r["__mcp_error"]["data"]["current_content_id"] == cid1, r)

    # replace without expected -> conflict with head
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/a.md",
                           "text": "two\n", "mode": "replace"})
    check("replace missing expected -32009", err_code(r) == -32009
          and r["__mcp_error"]["data"]["current_content_id"] == cid1, r)

    # replace with wrong expected -> conflict
    wrong = "blake3:" + "0" * 64
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/a.md",
                           "text": "two\n", "mode": "replace",
                           "expected_content_id": wrong})
    check("replace wrong expected -32009", err_code(r) == -32009
          and r["__mcp_error"]["data"]["expected_content_id"] == wrong, r)

    # replace with correct expected
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/a.md",
                           "text": "two\n", "mode": "replace",
                           "expected_content_id": cid1, "message": "second"})
    check("replace v2", r.get("status") == "replaced" and r.get("version") == 2
          and r.get("previous_content_id") == cid1
          and r.get("message") == "second"
          and r.get("message_persisted") is False, r)
    cid2 = r["content_id"]

    # replace on absent = create v1; replace absent with expected = conflict
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/b.md",
                           "text": "bee\n", "mode": "replace"})
    check("replace absent creates v1",
          r.get("status") == "created" and r.get("version") == 1, r)
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/c.md",
                           "text": "see\n", "mode": "replace",
                           "expected_content_id": cid1})
    check("replace absent with expected -32009", err_code(r) == -32009, r)

    # bad mode / bad expected
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/d.md",
                           "text": "x", "mode": "upsert"})
    check("bad mode invalid", err_code(r) == -32602, r)
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/d.md",
                           "text": "x", "mode": "replace",
                           "expected_content_id": "sha256:" + "a" * 64})
    check("non-blake3 expected invalid", err_code(r) == -32602, r)

    # cross-desktop denied (alice only has alpha)
    r = tool("vfs_write", {"desktop": "beta", "path": "notes/a.md",
                           "text": "x\n", "mode": "replace",
                           "expected_content_id": cid2})
    check("cross-desktop write denied", err_code(r) == -32003, r)
    r = tool("vfs_history", {"desktop": "beta", "path": "notes/a.md"})
    check("cross-desktop history denied", err_code(r) == -32003, r)

    # history newest-first with fields
    r = tool("vfs_history", {"desktop": "alpha", "path": "notes/a.md"})
    versions = r.get("versions", [])
    check("history newest-first", [v["version"] for v in versions] == [2, 1], r)
    check("history fields", versions[0]["content_id"] == cid2
          and versions[0]["author"] == "mcp:alice"
          and versions[0]["message"] is None
          and versions[0]["size"] == 4 and "origin" in versions[0]
          and "created_at_ms" in versions[0], r)
    r = tool("vfs_history", {"desktop": "alpha", "path": "notes/a.md",
                             "limit": 1})
    check("history limit/truncated",
          len(r["versions"]) == 1 and r["total"] == 2 and r["truncated"], r)
    r = tool("vfs_history", {"desktop": "alpha", "path": "notes/nope.md"})
    check("history absent not-found", err_code(r) == -32005, r)

    # read specific version + head
    r = tool("vfs_read", {"desktop": "alpha", "path": "notes/a.md",
                          "version": 1})
    check("read version 1", r.get("text") == "one\n"
          and r.get("content_id") == cid1 and r.get("head_version") == 2, r)
    r = tool("vfs_read", {"desktop": "alpha", "path": "notes/a.md"})
    check("read head unchanged", r.get("text") == "two\n", r)
    r = tool("vfs_read", {"desktop": "alpha", "path": "notes/a.md",
                          "version": 99})
    check("read missing version not-found", err_code(r) == -32005, r)

    # diff v1 -> head, and identical
    r = tool("vfs_diff", {"desktop": "alpha", "path": "notes/a.md",
                          "from_version": 1})
    check("diff v1->head", "-one" in r.get("diff", "")
          and "+two" in r.get("diff", "") and not r["identical"]
          and r["to"]["version"] == 2, r)
    r = tool("vfs_diff", {"desktop": "alpha", "path": "notes/a.md",
                          "from_version": 2, "to_version": 2})
    check("diff identical", r.get("identical") is True and r["diff"] == "", r)
    r = tool("vfs_diff", {"desktop": "alpha", "path": "notes/a.md",
                          "from_version": 99})
    check("diff missing version not-found", err_code(r) == -32005, r)

    # restore guards
    r = tool("vfs_restore", {"desktop": "alpha", "path": "notes/a.md",
                             "version": 1})
    check("restore missing expected -32009", err_code(r) == -32009, r)
    r = tool("vfs_restore", {"desktop": "alpha", "path": "notes/a.md",
                             "version": 1, "expected_content_id": wrong})
    check("restore wrong expected -32009", err_code(r) == -32009, r)
    r = tool("vfs_restore", {"desktop": "alpha", "path": "notes/b.md",
                             "content_id": cid1,
                             "expected_content_id":
                                 tool("vfs_stat", {"desktop": "alpha",
                                                   "path": "notes/b.md"})["content_id"]})
    check("restore cid of another path refused", err_code(r) == -32005, r)

    # restore v1 as new v3
    r = tool("vfs_restore", {"desktop": "alpha", "path": "notes/a.md",
                             "version": 1, "expected_content_id": cid2,
                             "message": "back to one"})
    check("restore creates v3 with v1 content",
          r.get("status") == "restored" and r.get("version") == 3
          and r.get("content_id") == cid1
          and r.get("previous_content_id") == cid2
          and r["restored_from"]["version"] == 1, r)
    r = tool("vfs_read", {"desktop": "alpha", "path": "notes/a.md"})
    check("head is restored content", r.get("text") == "one\n", r)
    r = tool("vfs_history", {"desktop": "alpha", "path": "notes/a.md"})
    check("history append-only after restore",
          [v["version"] for v in r["versions"]] == [3, 2, 1], r)
    head_cid = cid1

    # inline upload replace
    import base64
    r = tool("vfs_upload", {"desktop": "alpha", "path": "notes/a.md",
                            "content_base64": base64.b64encode(b"three\n").decode(),
                            "mode": "replace",
                            "expected_content_id": head_cid})
    check("upload replace v4", r.get("status") == "replaced"
          and r.get("version") == 4
          and r.get("previous_content_id") == head_cid, r)
    head_cid = r["content_id"]

    # staged upload replace: begin carries opts, finalize re-checks CAS
    payload = b"staged-bytes"
    r = tool("vfs_upload_begin", {"desktop": "alpha", "path": "notes/a.md",
                                  "size": len(payload), "mode": "replace",
                                  "expected_content_id": head_cid,
                                  "message": "staged"})
    check("staged begin replace", r.get("status") == "staging"
          and r.get("mode") == "replace"
          and r.get("expected_content_id") == head_cid, r)
    uid = r["upload_id"]
    r = tool("vfs_upload_chunk", {"desktop": "alpha", "upload_id": uid,
                                  "offset": 0,
                                  "content_base64":
                                      base64.b64encode(payload).decode()})
    check("staged chunk", r.get("complete") is True, r)
    # head moves under the staged upload -> finalize must conflict
    r = tool("vfs_write", {"desktop": "alpha", "path": "notes/a.md",
                           "text": "moved\n", "mode": "replace",
                           "expected_content_id": head_cid})
    check("head moves v5", r.get("version") == 5, r)
    moved_cid = r["content_id"]
    r = tool("vfs_upload_finalize", {"desktop": "alpha", "upload_id": uid})
    check("staged finalize stale CAS -32009", err_code(r) == -32009
          and r["__mcp_error"]["data"]["current_content_id"] == moved_cid, r)

    # staged replace happy path
    r = tool("vfs_upload_begin", {"desktop": "alpha", "path": "notes/a.md",
                                  "size": len(payload), "mode": "replace",
                                  "expected_content_id": moved_cid})
    uid = r["upload_id"]
    tool("vfs_upload_chunk", {"desktop": "alpha", "upload_id": uid,
                              "offset": 0,
                              "content_base64":
                                  base64.b64encode(payload).decode()})
    r = tool("vfs_upload_finalize", {"desktop": "alpha", "upload_id": uid,
                                     "mode": "create"})
    check("finalize opts mismatch refused", err_code(r) == -32009, r)
    r = tool("vfs_upload_finalize", {"desktop": "alpha", "upload_id": uid})
    check("staged finalize replace v6", r.get("status") == "replaced"
          and r.get("version") == 6
          and r.get("previous_content_id") == moved_cid, r)
    r = tool("vfs_upload_finalize", {"desktop": "alpha", "upload_id": uid})
    check("staged finalize idempotent replay",
          r.get("idempotent_replay") is True and r.get("version") == 6, r)

    # staged create on existing still refused at begin
    r = tool("vfs_upload_begin", {"desktop": "alpha", "path": "notes/a.md",
                                  "size": 1})
    check("staged create-existing refused", err_code(r) == -32009, r)

    # binary diff refused
    r = tool("vfs_upload", {"desktop": "alpha", "path": "bin.dat",
                            "content_base64":
                                base64.b64encode(b"\x00\x01\x02").decode()})
    bin_cid = r["content_id"]
    r = tool("vfs_upload", {"desktop": "alpha", "path": "bin.dat",
                            "content_base64":
                                base64.b64encode(b"\x00\x03").decode(),
                            "mode": "replace",
                            "expected_content_id": bin_cid})
    check("binary replace", r.get("status") == "replaced", r)
    r = tool("vfs_diff", {"desktop": "alpha", "path": "bin.dat",
                          "from_version": 1})
    check("binary diff refused", err_code(r) == -32602, r)

    # NOTE: upload_required (>8MiB inline) is not exercised: the existing
    # approx-size shell command embeds the whole base64 payload and hits
    # ARG_MAX in this harness (pre-existing projection behavior).

    # contract consistency: WIT + Rust maps + dispatch name the new tools
    wit = WIT.read_text()
    main_rs = (ROOT / "src" / "main.rs").read_text()
    wit_rs = (ROOT / "src" / "wit.rs").read_text()
    soil = SOIL.read_text()
    for name in ("vfs_history", "vfs_restore", "vfs_diff"):
        check(f"contract {name}",
              f"@mcp.tool {name}" in wit and f'"{name}"' in main_rs
              and f'"{name}"' in wit_rs
              and f'(= tool "{name}")' in soil)
    for field_name in ("mode", "expected_content_id", "message"):
        check(f"wit schema field {field_name}",
              wit.count(f'"{field_name}"') >= 4, wit.count(field_name))

    failed = [c for c in checks if not c[1]]
    print(f"\n{len(checks) - len(failed)}/{len(checks)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
