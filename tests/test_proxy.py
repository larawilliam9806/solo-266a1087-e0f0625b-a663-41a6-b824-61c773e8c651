import asyncio
import json
import os
import sys

import pytest
from aiohttp import web

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.probe import sse_frame  # noqa: E402
from app.proxy import build_upstream_url, create_app  # noqa: E402


@pytest.fixture
def upstream_records():
    return {"requests": []}


@pytest.fixture
async def upstream_server(aiohttp_server, upstream_records):
    async def echo(request: web.Request) -> web.Response:
        body = await request.read()
        upstream_records["requests"].append(
            {
                "method": request.method,
                "path": request.path,
                "query": request.query_string,
                "headers": dict(request.headers),
                "body": body.decode(),
            }
        )
        return web.json_response({"ok": True, "path": request.path})

    async def sse(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse(
            headers={
                "Content-Type": "text/event-stream; charset=utf-8",
                "X-Accel-Buffering": "no",
            }
        )
        await response.prepare(request)
        for seq in range(5):
            await response.write(
                sse_frame("probe", {"round_id": "r1", "seq": seq})
            )
            await asyncio.sleep(0.15)
        await response.write(sse_frame("round_end", {"round_id": "r1"}))
        await response.write_eof()
        return response

    async def slow_sse(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse(
            headers={"Content-Type": "text/event-stream; charset=utf-8"}
        )
        await response.prepare(request)
        await asyncio.sleep(2.0)
        await response.write(sse_frame("probe", {"round_id": "r2", "seq": 0}))
        await response.write_eof()
        return response

    app = web.Application()
    app.router.add_get("/echo", echo)
    app.router.add_post("/echo", echo)
    app.router.add_get("/api/probe/rounds/r1/events", sse)
    app.router.add_get("/api/probe/rounds/r2/events", slow_sse)
    return await aiohttp_server(app)


@pytest.fixture
async def proxy_client(aiohttp_client, upstream_server):
    proxy = create_app(upstream=f"http://127.0.0.1:{upstream_server.port}")
    return await aiohttp_client(proxy)


def test_build_upstream_url_drops_mode_only():
    url = build_upstream_url(
        "http://gateway:8080/",
        "/api/probe/rounds/abc/events",
        "role=proxy&mode=buffer&x=1",
    )
    assert url == "http://gateway:8080/api/probe/rounds/abc/events?role=proxy&x=1"
    assert build_upstream_url("http://g:1", "/healthz", "mode=stream") == "http://g:1/healthz"


async def test_plain_json_request_is_forwarded(proxy_client, upstream_records):
    resp = await proxy_client.post("/echo", json={"hello": "world"})
    assert resp.status == 200
    body = await resp.json()
    assert body == {"ok": True, "path": "/echo"}

    record = upstream_records["requests"][-1]
    assert record["path"] == "/echo"
    assert record["body"] == json.dumps({"hello": "world"})
    assert record["headers"]["X-Probe-Role"] == "proxy"
    # hop-by-hop headers must not be forwarded verbatim; aiohttp regenerates
    # Host/Content-Length itself, so check the ones it would pass through.
    forwarded = {key.lower() for key in record["headers"]}
    assert "connection" not in forwarded
    assert "transfer-encoding" not in forwarded
    assert "keep-alive" not in forwarded


async def test_invalid_mode_is_rejected(proxy_client):
    resp = await proxy_client.get("/echo?mode=nonsense")
    assert resp.status == 400


async def test_stream_mode_delivers_frames_one_by_one(proxy_client):
    resp = await proxy_client.get(
        "/api/probe/rounds/r1/events?role=proxy&mode=stream"
    )
    assert resp.status == 200
    assert "text/event-stream" in resp.headers["Content-Type"]

    arrival_times = []
    buffer = b""
    while True:
        chunk = await asyncio.wait_for(resp.content.readany(), timeout=5)
        if not chunk:
            break
        buffer += chunk
        while b"\n\n" in buffer:
            frame, buffer = buffer.split(b"\n\n", 1)
            if b"event: probe" in frame:
                arrival_times.append(asyncio.get_event_loop().time())

    assert len(arrival_times) == 5
    gaps = [b - a for a, b in zip(arrival_times, arrival_times[1:])]
    # Upstream waited 150 ms between frames; stream mode preserves the spacing.
    assert all(gap >= 0.1 for gap in gaps), gaps


async def test_buffer_mode_releases_everything_at_the_end(proxy_client):
    resp = await proxy_client.get(
        "/api/probe/rounds/r1/events?role=proxy&mode=buffer"
    )
    assert resp.status == 200

    # Nothing should be readable while the round is still running (750 ms).
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(resp.content.readany(), timeout=0.4)

    raw = await asyncio.wait_for(resp.content.read(), timeout=5)
    frames = [frame for frame in raw.split(b"\n\n") if frame.strip()]
    probe_frames = [frame for frame in frames if b"event: probe" in frame]
    assert len(probe_frames) == 5
    assert any(b"round_end" in frame for frame in frames)


async def test_buffer_mode_defaults_to_streaming_for_non_sse(proxy_client):
    resp = await proxy_client.get("/echo?mode=buffer")
    assert resp.status == 200
    body = await resp.json()
    assert body["ok"] is True


async def test_proxy_health_and_info(proxy_client):
    health = await proxy_client.get("/healthz")
    assert health.status == 200
    info = await proxy_client.get("/_proxy/info")
    assert info.status == 200
    body = await info.json()
    assert body["modes"] == ["stream", "buffer"]
    assert body["upstream"].startswith("http://127.0.0.1:")


async def test_mode_param_is_stripped_before_forwarding(proxy_client, upstream_records):
    await proxy_client.get("/echo?mode=stream&role=direct")
    record = upstream_records["requests"][-1]
    assert "mode" not in record["query"]
    assert "role=direct" in record["query"]
