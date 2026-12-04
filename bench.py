"""Benchmark: ``conn`` (switch-on-connection) vs ``req`` (per-request lookup).

Each *logical write* is one operation. It is retried (same identity) only when
the client-visible outcome means "did not take effect, retry":

* a stale pinned connection closed by the proxy (conn strategy), or
* a fence refusal the proxy could not resolve transparently.

Per strategy / seal mode:

  ops                 logical operations completed
  first_try_ok_pct    operations served 2xx on the first attempt
  retry_overhead_pct  (attempts - ops) / attempts -- client-visible retry load
  switch_refusals     stale-pinned-connection refusals (conn cost, hard)
  fence_refusals      fence refusals surfaced to the client
  reconnects          client connections re-established
  torn_down_conns     client connections the proxy closed
  ledger_lookups      per-request ledger fetches (mapping cost)
  upstream_dials / upstream_reuse  origin socket cost
  p50/p99_ms          latency per logical op
  double_applies      must be 0
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
import uuid

from ksproxy.harness import World


async def run_once(strategy: str, mode: str, hold: float,
                   pace: float = 0.02, max_attempts: int = 6) -> dict:
    world = World(base=9600)
    await world.start(apply_delay=0.02, reply_delay=0.05, seal_mode=mode,
                      drain_deadline=1.0)
    try:
        await world.set_strategy(strategy)
        conn = await world.connect("A", client_id="bench")
        key = "k-common"
        stop = asyncio.Event()
        s = {"ops": 0, "attempts": 0, "first_try_ok": 0, "reconnects": 0,
             "op_latencies": [], "failed_ops": 0, "switch_refusals": 0,
             "fence_refusals": 0, "late": 0, "served_A": 0, "served_B": 0,
             "served_?": 0}

        async def one_op(i: int):
            nonlocal conn
            ident = f"bench-{uuid.uuid4().hex[:10]}"
            t0 = time.monotonic()
            attempts = 0
            while attempts < max_attempts:
                attempts += 1
                s["attempts"] += 1
                if conn.closed:
                    conn = await world.connect("A", client_id="bench")
                    s["reconnects"] += 1
                try:
                    resp, _ = await world.write(conn, key, str(i), identity=ident,
                                                client_id="bench", timeout=8.0)
                except Exception:
                    s["reconnects"] += 1
                    conn = await world.connect("A", client_id="bench")
                    continue
                if resp.status < 300:
                    s["ops"] += 1
                    latency = time.monotonic() - t0
                    s["op_latencies"].append(latency)
                    if attempts == 1:
                        s["first_try_ok"] += 1
                    region = resp.headers.get("x-ks-served-by") or "?"
                    s["served_" + region] = s.get("served_" + region, 0) + 1
                    if resp.headers.get("x-ks-late") == "1":
                        s["late"] += 1
                    return
                if resp.status == 409 and resp.headers.get("connection") == "close":
                    s["switch_refusals"] += 1
                    s["reconnects"] += 1
                    conn = await world.connect("A", client_id="bench")
                    continue
                if resp.status == 409:
                    s["fence_refusals"] += 1
                    if resp.headers.get("x-ks-retry-safe") == "0":
                        break
                    await asyncio.sleep(0.01)
                    continue
                break
            s["failed_ops"] += 1
            s["op_latencies"].append(time.monotonic() - t0)

        async def driver():
            i = 0
            while not stop.is_set():
                await asyncio.sleep(pace)
                await one_op(i)
                i += 1

        task = asyncio.create_task(driver())
        await asyncio.sleep(hold)
        await world.migrate("B", mode=mode)
        await asyncio.sleep(hold)
        await world.rollback()
        await asyncio.sleep(hold)
        stop.set()
        await task
        await asyncio.sleep(0.3)

        pa = await world.proxy_state("A")
        ls = await world.ledger_state()
        dbl = world.double_applies()
        s.update({
            "strategy": strategy, "mode": mode,
            "proxyA": pa, "ledger": ls, "double_applies": dbl,
            "p50_ms": round(statistics.median(s["op_latencies"]) * 1000, 1)
            if s["op_latencies"] else 0,
            "p99_ms": round(sorted(s["op_latencies"])[
                int(len(s["op_latencies"]) * 0.99)] * 1000, 1) if s["op_latencies"] else 0,
            "mean_ms": round(statistics.mean(s["op_latencies"]) * 1000, 1)
            if s["op_latencies"] else 0,
            "torn_down": pa.get("closed_conns", 0),
            "ledger_lookups": pa.get("map_fetches", 0),
            "upstream_dials": sum(p["opened"] for p in pa.get("pools", {}).values()),
            "upstream_reuse": sum(p["reused"] for p in pa.get("pools", {}).values()),
        })
        return s
    finally:
        await world.stop()


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hold", type=float, default=1.0)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--pace", type=float, default=0.02)
    args = ap.parse_args()
    rows = []
    for strategy in ("req", "conn"):
        for mode in ("fence", "drain"):
            for rep in range(args.repeat):
                r = await run_once(strategy, mode, args.hold, args.pace)
                rows.append(r)
                print(f"{strategy:4s} {mode:5s} rep{rep} ops={r['ops']:3d} "
                      f"first={r['first_try_ok']:3d} attempts={r['attempts']:3d} "
                      f"switch={r['switch_refusals']:2d} fence={r['fence_refusals']:2d} "
                      f"fail={r['failed_ops']:2d} recon={r['reconnects']:3d} "
                      f"A/B={r['served_A']}/{r['served_B']} "
                      f"dbl={len(r['double_applies'])} "
                      f"p50={r['p50_ms']:6.1f} p99={r['p99_ms']:7.1f} "
                      f"lookups={r['ledger_lookups']:3d} torn={r['torn_down']:3d} "
                      f"dials={r['upstream_dials']} reuse={r['upstream_reuse']}",
                      flush=True)
    summary = summarize(rows)
    print(json.dumps(summary, indent=2))
    with open("run/bench-raw.json", "w") as fh:
        json.dump(rows, fh, indent=2, default=str)
    with open("run/bench-summary.json", "w") as fh:
        json.dump(summary, fh, indent=2)
    return summary


def summarize(rows: list[dict]) -> dict:
    out: dict = {}
    for strategy in ("req", "conn"):
        for mode in ("fence", "drain"):
            group = [r for r in rows if r["strategy"] == strategy and r["mode"] == mode]
            if not group:
                continue

            def avg(fn):
                return round(statistics.mean(fn(r) for r in group), 3)

            attempts = sum(r["attempts"] for r in group)
            ops = sum(r["ops"] for r in group)
            out[f"{strategy}/{mode}"] = {
                "ops": avg(lambda r: r["ops"]),
                "attempts": avg(lambda r: r["attempts"]),
                "first_try_ok_pct": round(100 * sum(r["first_try_ok"] for r in group)
                                         / max(1, ops), 2),
                "retry_overhead_pct": round(100 * (attempts - ops) / max(1, attempts), 2),
                "failed_ops_pct": round(100 * sum(r["failed_ops"] for r in group)
                                        / max(1, ops + sum(r["failed_ops"] for r in group)), 2),
                "switch_refusals": avg(lambda r: r["switch_refusals"]),
                "fence_refusals": avg(lambda r: r["fence_refusals"]),
                "reconnects": avg(lambda r: r["reconnects"]),
                "torn_down_conns": avg(lambda r: r["torn_down"]),
                "ledger_lookups": avg(lambda r: r["ledger_lookups"]),
                "upstream_dials": avg(lambda r: r["upstream_dials"]),
                "upstream_reuse": avg(lambda r: r["upstream_reuse"]),
                "p50_ms": avg(lambda r: r["p50_ms"]),
                "p99_ms": avg(lambda r: r["p99_ms"]),
                "served_A": avg(lambda r: r["served_A"]),
                "served_B": avg(lambda r: r["served_B"]),
                "double_applies": avg(lambda r: len(r["double_applies"])),
                "late_settles": avg(lambda r: r["ledger"].get("late_settles", 0)),
                "mirrored": avg(lambda r: r["ledger"].get("mirrored", 0)),
                "epoch_conflicts": avg(lambda r: r["ledger"].get("epoch_conflicts", 0)),
                "double_settles": avg(lambda r: r["ledger"].get("double_settles", 0)),
            }
    return out


if __name__ == "__main__":
    asyncio.run(main())
