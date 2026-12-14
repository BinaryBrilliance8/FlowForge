"""Destructive-fixture boundary: send only generated data to the isolated proof stack."""

from __future__ import annotations

import asyncio
import json
import os
from uuid import uuid4

import psycopg
from aiokafka import AIOKafkaProducer
from redis.asyncio import Redis

from benchmark import corpus
from detector import BASELINE, WINDOW
from service import Alert, Event


async def verify() -> None:
    brokers = os.environ["KAFKA_BROKERS"].split(",")
    if os.getenv("FLOW_SMOKE") != "1" or not all(b.startswith("kafka:") for b in brokers):
        raise RuntimeError("Use the isolated Compose proof profile only")
    baseline, _, _ = corpus()
    run_id = f"smoke-{uuid4()}"
    series = baseline + ((1200.0, False, 0),) * (WINDOW * 2)
    events = [
        Event(
            eventId=str(uuid4()),
            runId=run_id,
            workflowId=run_id,
            stepId="drift",
            duration_ms=ms,
            status="success",
            retry_count=0,
        )
        for ms, _, _ in series
    ]
    async with (
        Redis.from_url(os.environ["REDIS_URL"]) as bus,
        bus.pubsub() as channel,
        await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as conn,
        AIOKafkaProducer(bootstrap_servers=brokers, acks="all") as producer,
    ):
        await channel.subscribe("flow.events")
        await channel.get_message(timeout=5.0)
        # Keep the replay in one partition so its final sentinel proves the replay drained.
        for event in events + events + [events[-1].model_copy(update={"eventId": str(uuid4())})]:
            await producer.send_and_wait(
                "flow.telemetry", key=run_id.encode(), value=event.model_dump_json().encode()
            )
        notice: Alert | None = None
        while True:
            if notice is None:
                item = await channel.get_message(ignore_subscribe_messages=True, timeout=0.25)
                if (
                    item
                    and (obj := json.loads(item["data"])).get("type") == "alert"
                    and obj.get("runId") == run_id
                ):
                    notice = Alert.model_validate(obj)
            rows = await conn.execute(
                "SELECT count(*) FROM telemetry_samples WHERE step_id=%s", (events[0].series,)
            )
            count = (await rows.fetchall())[0][0]
            if count == len(events) + 1 and notice is not None:
                break
            await asyncio.sleep(0.1)
        persisted = await conn.execute("SELECT id FROM alerts WHERE run_id=%s", (run_id,))
        assert await persisted.fetchall() == [(notice.id,)]
        assert notice.score > 0
        assert notice.id in {e.eventId for e in events[BASELINE:]}
        print(
            json.dumps(
                {
                    "kafka_records": len(events) * 2 + 1,
                    "samples": count,
                    "duplicates_skipped": len(events),
                    "persisted_alerts": 1,
                    "redis_delivered": True,
                    "hard_errors": 0,
                },
                sort_keys=True,
            )
        )


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(verify(), timeout=90))
