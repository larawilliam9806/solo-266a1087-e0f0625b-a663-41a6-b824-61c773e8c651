"""SSE probe rounds for detecting proxy buffering.

A probe round is completely independent of the reply worker / model queue:
the :class:`ProbeManager` runs its own asyncio tasks, so a round proceeds on
schedule even while the single reply worker is busy generating a reply.

Lifecycle
---------
1. The page creates a round (``POST /api/probe/rounds``) and opens two SSE
   subscriptions, one with ``role=direct`` against the gateway and one with
   ``role=proxy`` through the local HTTP proxy.
2. When both roles are connected the manager starts the round immediately and
   emits ``ready`` on both streams, then the same group of numbered probes
   (default 5, 200 ms apart) on both streams, followed by ``round_end``.
3. If both roles do not connect within the wait timeout the round is aborted
   and every connected subscriber receives ``round_abort``.

Isolation between the two paths
-------------------------------
Every subscriber owns an *unbounded* queue drained by its own writer task, and
the sender never awaits a slow subscriber (``put_nowait``).  A proxy that
buffers or stalls therefore cannot delay, coalesce or lose the direct path's
probes.  Each round carries its own ``round_id``; the page only pairs events
bearing the round id it created, so several pages can test at the same time.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from dataclasses import dataclass, field

from aiohttp import web

ROLE_DIRECT = "direct"
ROLE_PROXY = "proxy"
ROLES = (ROLE_DIRECT, ROLE_PROXY)

STATE_WAITING = "waiting"
STATE_RUNNING = "running"
STATE_DONE = "done"
STATE_ABORTED = "aborted"

# A subscriber whose transport stays back-pressured longer than this is
# treated as a dead/stuck client and dropped, so one stalled connection can
# neither block the other role nor grow the queue without bound.
WRITE_TIMEOUT_S = 15.0

MAX_RETAINED_ROUNDS = 50


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


@dataclass
class ProbeConfig:
    probe_count: int = 5
    interval_ms: int = 200
    wait_timeout_s: float = 30.0
    proxy_public_url: str = "http://localhost:8081"

    @classmethod
    def from_env(cls) -> "ProbeConfig":
        return cls(
            probe_count=max(1, _env_int("PROBE_COUNT", 5)),
            interval_ms=max(10, _env_int("PROBE_INTERVAL_MS", 200)),
            wait_timeout_s=max(1.0, float(_env_int("PROBE_WAIT_TIMEOUT_S", 30))),
            proxy_public_url=os.environ.get("PROXY_PUBLIC_URL", "http://localhost:8081"),
        )

    def snapshot(self) -> dict:
        return {
            "probe_count": self.probe_count,
            "interval_ms": self.interval_ms,
            "wait_timeout_s": self.wait_timeout_s,
            "proxy_public_url": self.proxy_public_url,
        }


@dataclass
class ProbeRound:
    id: str
    config: ProbeConfig
    created_at: float
    state: str = STATE_WAITING
    abort_reason: str | None = None
    subscribers: dict[str, asyncio.Queue] = field(default_factory=dict)
    both_connected: asyncio.Event = field(default_factory=asyncio.Event)
    sender_task: asyncio.Task | None = None
    watcher_task: asyncio.Task | None = None

    def snapshot(self) -> dict:
        return {
            "round_id": self.id,
            "state": self.state,
            "abort_reason": self.abort_reason,
            "roles_connected": sorted(self.subscribers),
            "probe_count": self.config.probe_count,
            "interval_ms": self.config.interval_ms,
        }


class ProbeManager:
    """Owns probe rounds and their sender / timeout tasks."""

    def __init__(self, config: ProbeConfig | None = None):
        self.config = config or ProbeConfig.from_env()
        self.rounds: dict[str, ProbeRound] = {}

    def create_round(self) -> ProbeRound:
        round_obj = ProbeRound(
            id=uuid.uuid4().hex[:12],
            config=self.config,
            created_at=time.monotonic(),
        )
        self.rounds[round_obj.id] = round_obj
        round_obj.watcher_task = asyncio.create_task(
            self._watch_wait(round_obj), name=f"probe-wait-{round_obj.id}"
        )
        self._prune()
        return round_obj

    async def subscribe(self, round_id: str, role: str) -> tuple[ProbeRound, asyncio.Queue]:
        """Register a subscriber and return its dedicated event queue.

        Raises ``HTTPNotFound`` for an unknown round, ``HTTPGone`` for a round
        that already finished / aborted and ``HTTPConflict`` if the role is
        taken.
        """
        round_obj = self.rounds.get(round_id)
        if round_obj is None:
            raise web.HTTPNotFound(text="探测轮次不存在")
        if role not in ROLES:
            raise web.HTTPBadRequest(text="role 只能是 direct 或 proxy")
        if round_obj.state in (STATE_DONE, STATE_ABORTED):
            raise web.HTTPGone(text="探测轮次已结束")
        if role in round_obj.subscribers:
            raise web.HTTPConflict(text="该角色本轮已接入")

        queue: asyncio.Queue = asyncio.Queue()
        round_obj.subscribers[role] = queue

        if len(round_obj.subscribers) == len(ROLES) and round_obj.sender_task is None:
            round_obj.both_connected.set()
            round_obj.sender_task = asyncio.create_task(
                self._send_round(round_obj), name=f"probe-send-{round_obj.id}"
            )
        return round_obj, queue

    def unsubscribe(self, round_id: str, role: str) -> None:
        """A disconnected subscriber drops out; the other role keeps running."""
        round_obj = self.rounds.get(round_id)
        if round_obj is not None:
            round_obj.subscribers.pop(role, None)

    async def _watch_wait(self, round_obj: ProbeRound) -> None:
        try:
            await asyncio.wait_for(
                round_obj.both_connected.wait(), timeout=round_obj.config.wait_timeout_s
            )
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            if round_obj.state != STATE_WAITING:
                return
            round_obj.state = STATE_ABORTED
            round_obj.abort_reason = "wait_timeout"
            payload = {
                "round_id": round_obj.id,
                "reason": "wait_timeout",
                "message": "等待两路接入超时，本轮探测作废",
            }
            for queue in list(round_obj.subscribers.values()):
                queue.put_nowait(("round_abort", payload))

    async def _send_round(self, round_obj: ProbeRound) -> None:
        config = round_obj.config
        round_obj.state = STATE_RUNNING
        loop = asyncio.get_running_loop()
        start = loop.time()

        ready_payload = {
            "round_id": round_obj.id,
            "probe_count": config.probe_count,
            "interval_ms": config.interval_ms,
        }
        self._broadcast(round_obj, "ready", ready_payload)

        interval = config.interval_ms / 1000.0
        for seq in range(config.probe_count):
            if seq:
                await asyncio.sleep(interval)
            payload = {
                "round_id": round_obj.id,
                "seq": seq,
                "sent_at_ms": int((loop.time() - start) * 1000),
            }
            # Unbounded per-subscriber queues: a stalled proxy never blocks
            # publication to the direct subscriber.
            self._broadcast(round_obj, "probe", payload)

        end_payload = {
            "round_id": round_obj.id,
            "probe_count": config.probe_count,
        }
        self._broadcast(round_obj, "round_end", end_payload)
        round_obj.state = STATE_DONE

    @staticmethod
    def _broadcast(round_obj: ProbeRound, event_type: str, payload: dict) -> None:
        for queue in round_obj.subscribers.values():
            queue.put_nowait((event_type, payload))

    def _prune(self) -> None:
        excess = len(self.rounds) - MAX_RETAINED_ROUNDS
        if excess <= 0:
            return
        terminal = [
            round_id
            for round_id, round_obj in self.rounds.items()
            if round_obj.state in (STATE_DONE, STATE_ABORTED)
        ]
        for round_id in terminal[:excess]:
            self.rounds.pop(round_id, None)

    async def stop(self) -> None:
        tasks = [
            task
            for round_obj in self.rounds.values()
            for task in (round_obj.sender_task, round_obj.watcher_task)
            if task is not None
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


def sse_frame(event_type: str, data: dict) -> bytes:
    payload = json.dumps(data, ensure_ascii=False)
    return f"event: {event_type}\ndata: {payload}\n\n".encode("utf-8")


class WriteTimeout(Exception):
    """Raised when an SSE write stays back-pressured for too long."""


async def drain_queue(response: web.StreamResponse, queue: asyncio.Queue) -> None:
    """Forward a subscriber's event queue to its SSE response.

    Each frame is written with a timeout so a client that stops reading
    (full TCP window) cannot hold the round hostage: the connection is
    closed instead and its queue keeps draining harmlessly on the side.
    """
    while True:
        event_type, payload = await queue.get()
        frame = sse_frame(event_type, payload)
        try:
            await asyncio.wait_for(response.write(frame), timeout=WRITE_TIMEOUT_S)
        except (
            asyncio.TimeoutError,
            ConnectionResetError,
            BrokenPipeError,
            asyncio.IncompleteReadError,
        ) as exc:
            raise WriteTimeout() if isinstance(exc, asyncio.TimeoutError) else exc
        if event_type in ("round_end", "round_abort"):
            return
