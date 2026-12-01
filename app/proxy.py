"""Local HTTP proxy used to reproduce (or avoid) SSE buffering.

The proxy forwards every request to the gateway unchanged except for the
``mode`` query parameter, which selects the forwarding behaviour:

* ``mode=stream`` (default): every byte read from the upstream is written
  downstream immediately, one ``readany()`` chunk at a time.
* ``mode=buffer``: an SSE (``text/event-stream``) response is held back until
  the upstream finishes, then flushed all at once — a concentrated arrival on
  the page that models a buffering proxy.  Non-SSE responses are forwarded
  normally.

The mode is per request so two pages can test different modes concurrently,
and no proxy-side state leaks between rounds.
"""

from __future__ import annotations

import os
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from aiohttp import ClientSession, web

HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "content-encoding",
    "host",
}

STREAM_MODE = "stream"
BUFFER_MODE = "buffer"
MODES = (STREAM_MODE, BUFFER_MODE)


def build_upstream_url(upstream_base: str, path: str, query: str) -> str:
    """Join the gateway base with the incoming path, dropping ``mode``."""
    base = urlsplit(upstream_base.rstrip("/"))
    pairs = [
        (key, value)
        for key, value in parse_qsl(query, keep_blank_values=True)
        if key != "mode"
    ]
    return urlunsplit((base.scheme, base.netloc, path, urlencode(pairs), ""))


def _proxy_headers(request: web.Request) -> dict:
    headers = {
        key: value
        for key, value in request.headers.items()
        if key.lower() not in HOP_BY_HOP
    }
    # The proxied subscription must identify itself as the proxy role.
    headers["X-Probe-Role"] = "proxy"
    return headers


def _response_headers(upstream: web.Response) -> dict:
    return {
        key: value
        for key, value in upstream.headers.items()
        if key.lower() not in HOP_BY_HOP
    }


def _cors_headers() -> dict:
    return {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        "Access-Control-Allow-Headers": "*",
    }


async def _options(_request: web.Request) -> web.Response:
    return web.Response(status=204, headers=_cors_headers())


async def _healthz(_request: web.Request) -> web.Response:
    return web.json_response({"status": "ok", "service": "local-proxy"})


async def _proxy_info(request: web.Request) -> web.Response:
    return web.json_response(
        {
            "service": "local-proxy",
            "modes": list(MODES),
            "upstream": request.app[UPSTREAM_KEY],
        }
    )


async def _proxy(request: web.Request) -> web.StreamResponse:
    session: ClientSession = request.app[SESSION_KEY]
    upstream_base: str = request.app[UPSTREAM_KEY]
    mode = request.query.get("mode", STREAM_MODE)
    if mode not in MODES:
        raise web.HTTPBadRequest(text=f"mode 只能是 {STREAM_MODE} 或 {BUFFER_MODE}")

    url = build_upstream_url(upstream_base, request.path, request.query_string)
    body = await request.read()
    upstream_headers = _proxy_headers(request)

    async with session.request(
        request.method,
        url,
        params=None,
        headers=upstream_headers,
        data=body if body else None,
        allow_redirects=False,
    ) as upstream:
        content_type = upstream.headers.get("Content-Type", "")
        is_sse = "text/event-stream" in content_type.lower()
        buffer_mode = mode == BUFFER_MODE and is_sse

        response = web.StreamResponse(
            status=upstream.status,
            headers={**_response_headers(upstream), **_cors_headers()},
        )
        await response.prepare(request)

        if buffer_mode:
            # Hold the whole SSE body until the gateway closes the stream
            # (round_end is the last frame), then release it in one write.
            buffered = b""
            async for chunk in upstream.content.iter_any():
                buffered += chunk
            if buffered:
                await response.write(buffered)
        else:
            async for chunk in upstream.content.iter_any():
                await response.write(chunk)

        await response.write_eof()
        return response


UPSTREAM_KEY = web.AppKey("upstream", str)
SESSION_KEY = web.AppKey("session", ClientSession)


async def _session_ctx(app: web.Application):
    app[SESSION_KEY] = ClientSession()
    try:
        yield
    finally:
        await app[SESSION_KEY].close()


def create_app(upstream: str | None = None) -> web.Application:
    app = web.Application(client_max_size=64 * 1024)
    app[UPSTREAM_KEY] = upstream or os.environ.get(
        "UPSTREAM_URL", "http://gateway:8080"
    )
    app.cleanup_ctx.append(_session_ctx)
    app.router.add_options("/{tail:.*}", _options)
    app.router.add_get("/healthz", _healthz)
    app.router.add_get("/_proxy/info", _proxy_info)
    app.router.add_route("*", "/{tail:.*}", _proxy)
    return app


def main() -> None:
    import logging

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    port = int(os.environ.get("PROXY_PORT", "8081"))
    web.run_app(create_app(), host="0.0.0.0", port=port, print=None)


if __name__ == "__main__":
    main()
