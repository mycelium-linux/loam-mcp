#!/usr/bin/env python3
"""Same-call p50/p95 benchmark for migrated WIT family tools vs MJS."""
import json
import os
import pathlib
import statistics
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tests"))
import parity

UPSTREAM = os.environ.get("MCP_UPSTREAM", "http://127.0.0.1:18798/mcp")
GATEWAY = os.environ.get("MCP_GATEWAY", "http://127.0.0.1:18796/mcp")
SAMPLE = int(os.environ.get("BENCH_SAMPLE", "7"))

CASES = [
    ("desktops_list", {}),
    ("vfs_list", {"desktop": "personal", "limit": 10}),
    ("vfs_stat", {"desktop": "personal", "path": "journals/personal-private-journal-1209.ipynb"}),
    ("vfs_read", {"desktop": "personal", "path": "journals/personal-private-journal-1209.ipynb", "limit": 200}),
    ("tasks_list", {"desktop": "fpl", "limit": 10}),
    ("tasks_get", {"desktop": "fpl", "task_id": "transmog-4vkr"}),
    ("tasks_manifest", {"desktop": "fpl"}),
]


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, round((pct / 100.0) * (len(ordered) - 1))))
    return round(ordered[idx], 3)


def measure(url, name, args):
    # One unmeasured call establishes the authorization cache and cold path.
    started = time.perf_counter()
    cold_status, cold_body = parity.tool(url, name, args)
    cold_ms = round((time.perf_counter() - started) * 1000.0, 3)
    times = []
    errors = 0
    if cold_status != 200 or (isinstance(cold_body, dict) and "error" in cold_body):
        errors += 1
    for _ in range(SAMPLE):
        started = time.perf_counter()
        status, body = parity.tool(url, name, args)
        elapsed = (time.perf_counter() - started) * 1000.0
        if status != 200 or (isinstance(body, dict) and "error" in body):
            errors += 1
        times.append(elapsed)
    return {
        "cold_ms": cold_ms,
        "p50_ms": percentile(times, 50),
        "p95_ms": percentile(times, 95),
        "min_ms": round(min(times), 3),
        "max_ms": round(max(times), 3),
        "samples": len(times),
        "errors": errors,
    }


def main():
    results = {"upstream": UPSTREAM, "gateway": GATEWAY, "sample": SAMPLE, "tools": {}}
    for name, args in CASES:
        key = f"{name}:{','.join(f'{k}={v}' for k, v in sorted(args.items()))}"
        before = measure(UPSTREAM, name, args)
        after = measure(GATEWAY, name, args)
        results["tools"][key] = {"mjs": before, "gateway": after}
        print(f"{name:18} mjs cold {before['cold_ms']:7.1f} p50 {before['p50_ms']:8.2f} / p95 {before['p95_ms']:8.2f}  ->  gateway cold {after['cold_ms']:7.1f} p50 {after['p50_ms']:8.2f} / p95 {after['p95_ms']:8.2f}")
    out = os.environ.get("BENCH_OUT")
    if out:
        path = pathlib.Path(out)
        path.write_text(json.dumps(results, indent=2) + "\n")
        print(f"saved {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
