#!/usr/bin/env python3
"""Synthetic dispatch-write E2E proof over the persistent Loam image.

Writes a uniquely keyed record from the live Soil session, reads it back, and
reports both receipts. It touches only `loam:gateway:synthetic`, never Director
or task state.
"""
import json
import os
import socket
import sys
import time

SOCKET = os.environ.get(
    "LOAM_GATEWAY_SOCKET", "/home/ajmwagar/.local/share/loam/loamd.sock"
)
IMAGE = os.environ.get("LOAM_GATEWAY_IMAGE", "theseus")


def request(op, **fields):
    payload = {"op": op, **fields}
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.connect(SOCKET)
        stream.sendall((json.dumps(payload) + "\n").encode())
        data = b""
        while not data.endswith(b"\n"):
            chunk = stream.recv(65536)
            if not chunk:
                break
            data += chunk
    return json.loads(data)


def main():
    proof_id = f"dispatch-write-proof-{int(time.time() * 1000)}"
    source = (
        f'(let ((id "{proof_id}")) '
        '(let ((w (upsert-record "loam:gateway:synthetic" id '
        '"loam.gateway.dispatch-write.v1" '
        '(list (list :ok #t) (list :at (now-ms)) (list :actor "loam-mcp-gateway")) (now-ms)))) '
        '(let ((r (soil:records/get (record-key "loam:gateway:synthetic" id)))) '
        '(println (json-encode (list (list :id id) (list :write_ok (ok? w)) '
        '(list :read_ok (ok? r)) '
        '(list :body (if (ok? r) (entry-body (value r)) nil))))))))'
    )
    started = time.perf_counter()
    response = request("image-eval", id=IMAGE, source=source)
    elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
    if not response.get("ok"):
        print(json.dumps({"ok": False, "error": response, "elapsed_ms": elapsed_ms}))
        return 1
    data = response["data"]
    if not data.get("ok"):
        print(json.dumps({"ok": False, "error": data, "elapsed_ms": elapsed_ms}))
        return 1
    result = json.loads(data["result"]["result"])
    ok = bool(result.get("write_ok") and result.get("read_ok"))
    print(json.dumps({"ok": ok, "result": result, "elapsed_ms": elapsed_ms}))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
