"""FlowForge Kafka scoring sidecar. PostgreSQL is the durable replay boundary."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Annotated, Literal

import psycopg
from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from detector import BASELINE, WINDOW, Sample, score_new

log = logging.getLogger("uvicorn.error")
score = Gauge("flow_anomaly_score", "Latest Isolation Forest decision, positive if unusual")
scored = Counter("flow_anomaly_scored", "Events scored after reference warm-up")
received = Counter("flow_telemetry", "Kafka event disposition", ["result"])
alerts = Counter("flow_anomaly_alerts", "Anomaly records committed")
missed = Counter("flow_anomaly_pubsub_errors", "Redis broadcasts missed after durable insert")

Identifier = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_.:-]+$")]


class Event(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    eventId: Identifier
    workflowId: Identifier
    runId: Identifier
    stepId: Identifier
    duration_ms: float = Field(ge=0, le=86_400_000, allow_inf_nan=False)
    status: Literal["success", "error"]
    retry_count: int = Field(ge=0, le=1_000_000)

    @property
    def series(self) -> str:
        return json.dumps([self.workflowId, self.stepId], separators=(",", ":"))


class Alert(BaseModel):
    type: Literal["alert"] = "alert"
    id: str
    runId: str
    stepId: str
    score: float
    detail: str


async def process_series(
    conn: psycopg.AsyncConnection, key: str, events: list[Event]
) -> tuple[int, list[float], Alert | None]:
    """Serialize arrivals by workflow/step, including across Kafka rebalances."""
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
        batch = Jsonb(
            [
                {
                    "id": e.eventId,
                    "ms": e.duration_ms,
                    "failed": e.status == "error",
                    "retry": e.retry_count,
                }
                for e in events
            ]
        )
        inserted = await conn.execute(
            """INSERT INTO telemetry_samples (event_id, step_id, duration_ms, failed, retry_count)
               SELECT item->>'id', %s, (item->>'ms')::float8, (item->>'failed')::boolean,
                      (item->>'retry')::integer
               FROM jsonb_array_elements(%s) WITH ORDINALITY AS incoming(item, ord)
               ORDER BY ord ON CONFLICT (event_id) DO NOTHING RETURNING event_id""",
            (key, batch),
        )
        fresh = {r[0] for r in await inserted.fetchall()}
        if not fresh:
            return 0, [], None
        reference = await conn.execute(
            """SELECT event_id, duration_ms, failed, retry_count FROM telemetry_samples
               WHERE step_id = %s ORDER BY seq LIMIT %s""",
            (key, BASELINE),
        )
        rows = await reference.fetchall()
        count = len(fresh.difference(row[0] for row in rows))
        if count == 0:
            return len(fresh), [], None
        baseline: tuple[Sample, ...] = tuple((r[1], r[2], r[3]) for r in rows)
        tail = await conn.execute(
            """SELECT event_id, duration_ms, failed, retry_count FROM telemetry_samples
               WHERE step_id = %s ORDER BY seq DESC LIMIT %s""",
            (key, count + WINDOW - 1),
        )
        history = (await tail.fetchall())[::-1]
        recent: tuple[Sample, ...] = tuple((r[1], r[2], r[3]) for r in history)
        results = await asyncio.to_thread(score_new, baseline, recent)
        # Emit at most one notification per minute per series, even on restart.
        i = next((n for n, value in enumerate(results) if value > 0), None)
        if i is None:
            return len(fresh), results, None
        event_id = history[WINDOW - 1 + i][0]
        event = next(e for e in events if e.eventId == event_id)
        alert = Alert(
            id=event.eventId,
            runId=event.runId,
            stepId=event.stepId,
            score=results[i],
            detail=f"Unusual {WINDOW}-event latency, error or retry window for {event.stepId}",
        )
        created = await conn.execute(
            """INSERT INTO alerts (id,run_id,step_id,score,detail)
               SELECT %s,%s,%s,%s,%s WHERE NOT EXISTS (
                 SELECT 1 FROM alerts a JOIN telemetry_samples s ON s.event_id = a.id
                 WHERE s.step_id = %s AND a.created_at > now() - interval '1 minute'
               ) ON CONFLICT (id) DO NOTHING""",
            (alert.id, alert.runId, alert.stepId, alert.score, alert.detail, key),
        )
        return len(fresh), results, alert if created.rowcount == 1 else None


async def consume(conn: psycopg.AsyncConnection, bus: Redis, stream: AIOKafkaConsumer) -> None:
    global last_poll
    await conn.execute("SELECT seq FROM telemetry_samples LIMIT 0")
    await bus.ping()
    next_check = 0.0
    while True:
        messages = await stream.getmany(timeout_ms=1000, max_records=256)
        groups: dict[str, list[Event]] = defaultdict(list)
        for records in messages.values():
            for record in records:
                try:
                    event = Event.model_validate_json(record.value)
                except (ValidationError, TypeError):
                    received.labels("invalid").inc()
                    continue
                groups[event.series].append(event)
        for key, events in groups.items():
            fresh, results, alert = await process_series(conn, key, events)
            received.labels("processed").inc(fresh)
            received.labels("duplicate").inc(len(events) - fresh)
            if results:
                scored.inc(len(results))
                score.set(results[-1])
            if alert is not None:
                alerts.inc()
                try:
                    await bus.publish("flow.events", alert.model_dump_json())
                except RedisError:
                    missed.inc()
        if messages:
            # A crash here can redeliver but never inserts an event or alert twice.
            await stream.commit(
                {tp: batch[-1].offset + 1 for tp, batch in messages.items() if batch}
            )
        if time.monotonic() >= next_check:
            await conn.execute("SELECT 1")
            next_check = time.monotonic() + 10
        last_poll = time.monotonic()


last_poll = 0.0


async def supervise() -> None:
    global last_poll
    while True:
        stream = AIOKafkaConsumer(
            "flow.telemetry",
            bootstrap_servers=os.environ["KAFKA_BROKERS"].split(","),
            group_id="flow-anomaly-v1",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        try:
            await stream.start()
            async with (
                await psycopg.AsyncConnection.connect(
                    os.environ["DATABASE_URL"],
                    connect_timeout=5,
                    autocommit=True,
                    options="-c statement_timeout=10000",
                ) as conn,
                Redis.from_url(
                    os.environ["REDIS_URL"], socket_timeout=2, socket_connect_timeout=2
                ) as bus,
            ):
                await consume(conn, bus, stream)
        except Exception as exc:
            # Do not include connection strings or event bodies in logs.
            log.warning("telemetry retry, exception=%s", type(exc).__name__)
        finally:
            last_poll = 0.0
            await stream.stop()
        await asyncio.sleep(2)


@asynccontextmanager
async def lifecycle(_: FastAPI) -> AsyncIterator[None]:
    global task
    task = asyncio.create_task(supervise())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(lifespan=lifecycle, docs_url=None, redoc_url=None, openapi_url=None)
task: asyncio.Task[None] | None = None


@app.get("/livez")
async def live() -> dict[str, bool]:
    if task is None or task.done():
        raise HTTPException(503, "consumer stopped")
    return {"ok": True}


@app.get("/healthz")
async def ready() -> dict[str, bool]:
    if not last_poll or time.monotonic() - last_poll > 45:
        raise HTTPException(503, "waiting for successful poll")
    return await live()


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})
