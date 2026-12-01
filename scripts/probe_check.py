"""Live end-to-end check of the SSE proxy-buffering probe.

Runs against a real gateway (``python -m app.server``) and a real local proxy
(``python -m app.proxy``), both started separately, e.g. via docker compose.

Usage:
    python3 scripts/probe_check.py [gateway_url] [proxy_url]
Defaults: http://127.0.0.1:8080  http://127.0.0.1:8081

Checks:
  1. stream mode -> both paths spread, verdict "no buffering"
  2. buffer mode -> direct spread / proxy burst, verdict "buffering suspected"
  3. a reader that abandons the proxy stream mid-round -> cannot decide
  4. probe rounds keep flowing while the single reply worker is busy
"""

import asyncio
import json
import sys
import time

import aiohttp

GATEWAY = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
PROXY = sys.argv[2] if len(sys.argv) > 2 else "http://127.0.0.1:8081"

GAP_MS = 100


async def create_round(session: aiohttp.ClientSession, base: str) -> dict:
    async with session.post(f"{base}/api/probe/rounds") as resp:
        assert resp.status == 201, await resp.text()
        return await resp.json()


async def read_probe_stream(url: str, *, stop_after=None):
    """Return (arrivals, ended, aborted).  arrivals = [{seq, t_ms}]."""
    arrivals = []
    ended = False
    aborted = False
    start = time.monotonic()
    timeout = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url) as resp:
            assert resp.status == 200, f"{url} -> {resp.status}"
            buffer = b""
            async for raw in resp.content:
                buffer += raw
                while b"\n\n" in buffer:
                    frame, buffer = buffer.split(b"\n\n", 1)
                    event_type = "message"
                    data = None
                    for line in frame.split(b"\n"):
                        if line.startswith(b"event: "):
                            event_type = line[7:].decode()
                        elif line.startswith(b"data: "):
                            data = json.loads(line[6:])
                    if data is None:
                        continue
                    if event_type == "probe":
                        arrivals.append(
                            {"seq": data["seq"], "t_ms": int((time.monotonic() - start) * 1000)}
                        )
                        if stop_after is not None and len(arrivals) >= stop_after:
                            return arrivals, ended, aborted
                    elif event_type == "round_end":
                        ended = True
                        return arrivals, ended, aborted
                    elif event_type == "round_abort":
                        aborted = True
                        return arrivals, ended, aborted
    return arrivals, ended, aborted


def judge(arrivals, expected):
    if len(arrivals) != expected:
        return "incomplete"
    if [item["seq"] for item in arrivals] != list(range(expected)):
        return "unordered"
    gaps = [b["t_ms"] - a["t_ms"] for a, b in zip(arrivals, arrivals[1:])]
    if gaps and all(gap < GAP_MS for gap in gaps):
        return "burst"
    if all(gap >= GAP_MS for gap in gaps):
        return "spread"
    return "mixed"


async def run_round(session, mode, *, stop_after=None, base_gateway=GATEWAY, base_proxy=PROXY):
    round_info = await create_round(session, base_gateway)
    round_id = round_info["round_id"]
    expected = round_info["probe_count"]
    direct_url = (
        f"{base_gateway}/api/probe/rounds/{round_id}/events?role=direct"
    )
    proxy_url = (
        f"{base_proxy}/api/probe/rounds/{round_id}/events"
        f"?role=proxy&mode={mode}"
    )
    direct_task = asyncio.create_task(read_probe_stream(direct_url))
    proxy_task = asyncio.create_task(
        read_probe_stream(proxy_url, stop_after=stop_after)
    )
    direct, proxy = await asyncio.gather(direct_task, proxy_task)
    return {
        "round_id": round_id,
        "expected": expected,
        "direct": direct[0],
        "direct_ended": direct[1],
        "proxy": proxy[0],
        "proxy_ended": proxy[1],
    }


async def main() -> int:
    checks = []

    async with aiohttp.ClientSession() as session:
        # 0. config + proxy self-description
        async with session.get(f"{GATEWAY}/api/probe/config") as resp:
            config = await resp.json()
        checks.append(("网关探针配置 5 个 / 200ms",
                       config["probe_count"] == 5 and config["interval_ms"] == 200, config))
        async with session.get(f"{PROXY}/_proxy/info") as resp:
            info = await resp.json()
        checks.append(("代理在线且支持两种模式", info["modes"] == ["stream", "buffer"], info))

        # 1. stream mode: both paths spread -> no buffering
        r = await run_round(session, "stream")
        d_pattern = judge(r["direct"], r["expected"])
        p_pattern = judge(r["proxy"], r["expected"])
        checks.append((
            "逐条转发：两路均逐条到达（未见缓冲）",
            d_pattern == "spread" and p_pattern == "spread" and r["direct_ended"] and r["proxy_ended"],
            f"direct={d_pattern}, proxy={p_pattern}",
        ))

        # 2. buffer mode: direct spread, proxy burst -> buffering suspected
        r = await run_round(session, "buffer")
        d_pattern = judge(r["direct"], r["expected"])
        p_pattern = judge(r["proxy"], r["expected"])
        proxy_gaps = [b["t_ms"] - a["t_ms"] for a, b in zip(r["proxy"], r["proxy"][1:])]
        checks.append((
            "整轮缓冲：直连逐条、代理集中（提示缓冲）",
            d_pattern == "spread" and p_pattern == "burst" and r["direct_ended"],
            f"direct={d_pattern}, proxy={p_pattern}, proxy_gaps={proxy_gaps}",
        ))

        # 3. missing probes: the proxy reader leaves after 2 of 5 -> cannot decide
        r = await run_round(session, "stream", stop_after=2)
        d_pattern = judge(r["direct"], r["expected"])
        p_pattern = judge(r["proxy"], r["expected"])
        checks.append((
            "少收探针：直连收齐但代理只收 2 个 -> 无法判定",
            d_pattern == "spread" and p_pattern == "incomplete"
            and len(r["proxy"]) == 2 and r["direct_ended"],
            f"direct={d_pattern}({len(r['direct'])}/{r['expected']}), "
            f"proxy={p_pattern}({len(r['proxy'])}/{r['expected']})",
        ))

        # 4. the probe round is independent of the reply queue: occupy the
        #    single worker with a slow reply, then run a full round anyway.
        async with session.post(
            f"{GATEWAY}/api/jobs",
            json={"prompt": "物流", "stop_words": []},
        ) as resp:
            job = await resp.json()
        job_events = asyncio.create_task(
            read_probe_stream(f"{GATEWAY}/api/jobs/{job['job_id']}/events")
        )
        await asyncio.sleep(0.3)  # let the worker pick the job up
        started = time.monotonic()
        r = await run_round(session, "stream")
        elapsed = time.monotonic() - started
        ok = (
            judge(r["direct"], r["expected"]) == "spread"
            and judge(r["proxy"], r["expected"]) == "spread"
            and elapsed < 8.0
        )
        checks.append((
            "回复 worker 忙时探针照常完成（绕开模型队列）",
            ok,
            f"elapsed={elapsed:.2f}s",
        ))
        await job_events  # let the job finish so the worker drains

    ok = True
    for name, passed, detail in checks:
        ok = ok and passed
        print(f"{'PASS' if passed else 'FAIL'}  {name}  {detail}")
    print("ALL PASS" if ok else "FAILURES")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
