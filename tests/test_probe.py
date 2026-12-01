import asyncio
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.probe import ProbeConfig  # noqa: E402
from app.server import create_app  # noqa: E402


class ProbeReader:
    """Minimal SSE parser for probe frames (frames carry no id line)."""

    def __init__(self, response):
        self.response = response
        self.content = response.content
        self._buffer = b""

    def close(self):
        self.response.close()

    async def next_event(self, timeout=5.0):
        async def _read():
            while True:
                separator = self._buffer.find(b"\n\n")
                if separator != -1:
                    raw = self._buffer[:separator]
                    self._buffer = self._buffer[separator + 2:]
                    return raw
                chunk = await self.content.readany()
                if not chunk:
                    return None
                self._buffer += chunk

        raw = await asyncio.wait_for(_read(), timeout=timeout)
        if raw is None:
            return None
        event = {"event": "message", "data": ""}
        for line in raw.split(b"\n"):
            if line.startswith(b"event: "):
                event["event"] = line[7:].decode()
            elif line.startswith(b"data: "):
                event["data"] += line[6:].decode()
        if event["data"]:
            event["parsed"] = json.loads(event["data"])
            return event
        return await self.next_event(timeout=timeout)

    async def collect_terminal(self, timeout=10.0):
        events = []
        while True:
            event = await self.next_event(timeout=timeout)
            if event is None:
                break
            events.append(event)
            if event["event"] in ("round_end", "round_abort"):
                break
        return events


@pytest.fixture
def client(aiohttp_client):
    async def _make(**config_overrides):
        config = ProbeConfig(
            probe_count=config_overrides.get("probe_count", 5),
            interval_ms=config_overrides.get("interval_ms", 200),
            wait_timeout_s=config_overrides.get("wait_timeout_s", 30.0),
        )
        app = create_app(probe_config=config)
        return await aiohttp_client(app)

    return _make


async def _new_round(client):
    resp = await client.post("/api/probe/rounds")
    assert resp.status == 201, await resp.text()
    return await resp.json()


async def _open(client, round_id, role, **kwargs):
    return ProbeReader(
        await client.get(f"/api/probe/rounds/{round_id}/events?role={role}", **kwargs)
    )


def _probes(events):
    return [event["parsed"] for event in events if event["event"] == "probe"]


async def test_round_emits_same_numbered_probes_on_both_roles(client):
    c = await client()
    round_info = await _new_round(c)
    round_id = round_info["round_id"]

    direct = await _open(c, round_id, "direct")
    # No probes may go out before both roles are connected.
    with pytest.raises(asyncio.TimeoutError):
        await direct.next_event(timeout=0.4)

    proxy = await _open(c, round_id, "proxy")
    direct_events = await direct.collect_terminal()
    proxy_events = await proxy.collect_terminal()

    for events in (direct_events, proxy_events):
        assert events[0]["event"] == "ready"
        assert events[-1]["event"] == "round_end"
        probes = _probes(events)
        assert [probe["seq"] for probe in probes] == [0, 1, 2, 3, 4]
        assert all(probe["round_id"] == round_id for probe in probes)

    # The two subscribers receive the same group: identical seq + send stamps.
    assert _probes(direct_events) == _probes(proxy_events)


async def test_probes_leave_200ms_apart(client):
    c = await client(interval_ms=200)
    round_id = (await _new_round(c))["round_id"]
    direct = await _open(c, round_id, "direct")
    proxy = await _open(c, round_id, "proxy")

    events = await direct.collect_terminal()
    await proxy.collect_terminal()
    stamps = [probe["sent_at_ms"] for probe in _probes(events)]
    gaps = [b - a for a, b in zip(stamps, stamps[1:])]
    assert all(180 <= gap <= 260 for gap in gaps), gaps


async def test_round_aborts_when_both_roles_never_connect(client):
    c = await client(wait_timeout_s=1.0)
    round_id = (await _new_round(c))["round_id"]
    direct = await _open(c, round_id, "direct")

    event = await direct.next_event(timeout=3.0)
    assert event["event"] == "round_abort"
    assert event["parsed"]["reason"] == "wait_timeout"
    status = await c.get(f"/api/probe/rounds/{round_id}")
    body = await status.json()
    assert body["state"] == "aborted"


async def test_duplicate_role_conflicts_and_unknown_role_rejected(client):
    c = await client()
    round_id = (await _new_round(c))["round_id"]
    first = await c.get(f"/api/probe/rounds/{round_id}/events?role=direct")
    assert first.status == 200

    dup = await c.get(f"/api/probe/rounds/{round_id}/events?role=direct")
    assert dup.status == 409
    bad_role = await c.get(f"/api/probe/rounds/{round_id}/events?role=sideways")
    assert bad_role.status == 400
    unknown = await c.get("/api/probe/rounds/nope/events?role=direct")
    assert unknown.status == 404
    first.close()


async def test_two_rounds_run_concurrently_without_cross_talk(client):
    c = await client()
    r1 = (await _new_round(c))["round_id"]
    r2 = (await _new_round(c))["round_id"]

    d1 = await _open(c, r1, "direct")
    d2 = await _open(c, r2, "direct")
    p1 = await _open(c, r1, "proxy")
    p2 = await _open(c, r2, "proxy")

    for reader, round_id in ((d1, r1), (p1, r1), (d2, r2), (p2, r2)):
        events = await reader.collect_terminal()
        assert events[0]["parsed"]["round_id"] == round_id
        assert all(
            event["parsed"].get("round_id") == round_id
            for event in events
            if event["event"] != "round_end" or True
        )
        assert _probes(events)[0]["seq"] == 0


async def test_slow_subscriber_does_not_delay_the_other_role(client):
    # interval small so the whole round is short; the proxy reader stops
    # draining its socket mid-round while the direct path must still finish.
    c = await client(probe_count=5, interval_ms=50)
    round_id = (await _new_round(c))["round_id"]

    direct = await _open(c, round_id, "direct")
    proxy_resp = await c.get(
        f"/api/probe/rounds/{round_id}/events?role=proxy"
    )
    assert proxy_resp.status == 200

    events = await direct.collect_terminal(timeout=8.0)
    assert len(_probes(events)) == 5
    assert events[-1]["event"] == "round_end"
    proxy_resp.close()


async def test_probe_round_runs_while_reply_worker_is_busy(aiohttp_client):
    """Probing bypasses the model queue: a blocked reply job must not stall
    the probe round."""

    class BlockingGenerator:
        def __init__(self):
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        def reply_for(self, prompt):
            return "blocked"

        async def stream(self, prompt):
            self.entered.set()
            await self.release.wait()
            yield "late"

    generator = BlockingGenerator()
    config = ProbeConfig(probe_count=3, interval_ms=50, wait_timeout_s=5.0)
    app = create_app(generator=generator, probe_config=config)
    c = await aiohttp_client(app)

    job_resp = await c.post("/api/jobs", json={"prompt": "x", "stop_words": []})
    assert job_resp.status == 201
    await asyncio.wait_for(generator.entered.wait(), timeout=3)

    round_id = (await _new_round(c))["round_id"]
    direct = await _open(c, round_id, "direct")
    proxy = await _open(c, round_id, "proxy")
    events = await direct.collect_terminal(timeout=8.0)
    await proxy.collect_terminal(timeout=8.0)
    assert len(_probes(events)) == 3
    assert events[-1]["event"] == "round_end"

    generator.release.set()


async def test_config_endpoint_reports_round_parameters(client):
    c = await client(probe_count=5, interval_ms=200)
    resp = await c.get("/api/probe/config")
    assert resp.status == 200
    body = await resp.json()
    assert body["probe_count"] == 5
    assert body["interval_ms"] == 200


async def test_dropping_one_subscriber_lets_the_other_finish(client):
    """If a client disconnects mid-round the gateway must keep serving the
    other role and still close the round normally (the page then sees the
    missing side as an incomplete, undecidable path)."""
    c = await client(probe_count=5, interval_ms=50)
    round_id = (await _new_round(c))["round_id"]

    direct = await _open(c, round_id, "direct")
    proxy_resp = await c.get(
        f"/api/probe/rounds/{round_id}/events?role=proxy"
    )
    assert proxy_resp.status == 200
    # The proxy-side client gives up after the first probe, i.e. it collects
    # fewer than the full group.
    partial = await proxy_resp.content.readany()
    assert b"event: ready" in partial or b"event: probe" in partial
    proxy_resp.close()

    events = await direct.collect_terminal(timeout=8.0)
    assert len(_probes(events)) == 5
    assert events[-1]["event"] == "round_end"

    status = await c.get(f"/api/probe/rounds/{round_id}")
    body = await status.json()
    assert body["state"] == "done"
    # The dropped role is unregistered; the surviving role was not torn down.
    assert "proxy" not in body["roles_connected"]
