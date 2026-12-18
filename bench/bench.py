#!/usr/bin/env python3
"""Same-call before/after benchmark: deployed MJS connector vs Loam gateway."""
import argparse
import json
import os
import pathlib
import statistics
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed


def load_env():
    path = pathlib.Path.home() / ".config/mycelium/mcp-backend.env"
    values = {}
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key] = value.strip("'\"")
    return values


ENV = load_env()
TOKEN = os.environ.get("MYCELIUM_MCP_TOKEN") or ENV.get("MYCELIUM_MCP_TOKEN", "")


def headers():
    return {
        "content-type": "application/json",
        "authorization": f"Bearer {TOKEN}",
        "x-mycelium-principal": "avery@fpl.dev",
        "x-mycelium-issuer": "https://sso.fpl.dev",
        "x-mycelium-subject": "a086eb62f416d17fc6bdb1e80354b113362f5bfad03185ae9e5992bcca770b7d",
        "x-mycelium-client": "bench",
        "x-mycelium-audience": "https://mcp.fpl.dev/mcp",
        "x-mycelium-tenant": "fpl",
        "x-mycelium-scopes": "mcp:read mcp:tasks:write mcp:dispatch",
    }


def rpc(base, method, params):
    payload = json.dumps({"jsonrpc": "2.0", "id": "bench", "method": method, "params": params}).encode()
    request = urllib.request.Request(base, data=payload, headers=headers(), method="POST")
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=180) as response:
            body = response.read()
            status = response.status
    except urllib.error.HTTPError as error:
        body = error.read()
        status = error.code
    elapsed = (time.perf_counter() - started) * 1000.0
    value = json.loads(body)
    return status, elapsed, value


def tool(base, name, arguments):
    return rpc(base, "tools/call", {"name": name, "arguments": arguments})


def percentile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    index = min(len(values) - 1, int(round((len(values) - 1) * fraction)))
    return values[index]


def summarize(label, samples, errors):
    values = [sample for sample in samples if sample is not None]
    return {
        "label": label,
        "n": len(values),
        "errors": errors,
        "p50_ms": round(statistics.median(values), 1) if values else None,
        "p95_ms": round(percentile(values, 0.95), 1) if values else None,
        "max_ms": round(max(values), 1) if values else None,
        "mean_ms": round(statistics.mean(values), 1) if values else None,
    }


def run_sequential(base, name, arguments, count):
    samples, errors = [], 0
    for _ in range(count):
        status, elapsed, value = tool(base, name, arguments)
        if status != 200 or value.get("error"):
            errors += 1
            samples.append(None)
        else:
            samples.append(elapsed)
    return samples, errors


def run_concurrent(base, name, arguments, workers, rounds):
    samples, errors = [], 0

    def one():
        status, elapsed, value = tool(base, name, arguments)
        if status != 200 or value.get("error"):
            return None
        return elapsed

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for _ in range(rounds):
            futures = [pool.submit(one) for _ in range(workers)]
            for future in as_completed(futures):
                value = future.result()
                if value is None:
                    errors += 1
                    samples.append(None)
                else:
                    samples.append(value)
    return samples, errors


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--upstream", default="http://127.0.0.1:18796/mcp")
    parser.add_argument("--gateway", default="http://127.0.0.1:18797/mcp")
    parser.add_argument("--list-calls", type=int, default=12)
    parser.add_argument("--get-calls", type=int, default=6)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--out", default="")
    args = parser.parse_args()

    results = []
    for label, base in (("mjs", args.upstream), ("gateway", args.gateway)):
        print(f"== {label} {base}")
        samples, errors = run_sequential(base, "directors_list", {"limit": 50}, args.list_calls)
        entry = summarize("directors_list", samples, errors)
        entry["endpoint"] = label
        results.append(entry)
        print(entry)

        samples, errors = run_sequential(
            base, "directors_get", {"director_id": "director:mycelium-program"}, args.get_calls
        )
        entry = summarize("directors_get", samples, errors)
        entry["endpoint"] = label
        results.append(entry)
        print(entry)

        samples, errors = run_sequential(base, "directors_inspect", {"director_id": "director:umie"}, 3)
        entry = summarize("directors_inspect", samples, errors)
        entry["endpoint"] = label
        results.append(entry)
        print(entry)

        samples, errors = run_concurrent(
            base, "directors_list", {"limit": 50}, args.concurrency, args.rounds
        )
        entry = summarize(f"directors_list x{args.concurrency} concurrent", samples, errors)
        entry["endpoint"] = label
        results.append(entry)
        print(entry)

    print("\n| endpoint | call | n | errors | p50 ms | p95 ms | max ms |")
    print("|---|---|---:|---:|---:|---:|---:|")
    for entry in results:
        print(
            f"| {entry['endpoint']} | {entry['label']} | {entry['n']} | {entry['errors']} | "
            f"{entry['p50_ms']} | {entry['p95_ms']} | {entry['max_ms']} |"
        )
    if args.out:
        pathlib.Path(args.out).write_text(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
