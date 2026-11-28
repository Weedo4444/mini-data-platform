"""kafka_probe.py – Kafka + Connect side of `make status` (ADR 0006 section 3, spec D2.2/D2.3).

Runs INSIDE a one-off container of the consumer image (confluent-kafka is installed there), fed on stdin, so the
image stays unchanged:
    docker compose run --rm --no-deps -T --entrypoint python consumer - < infra/status/kafka_probe.py

Prints ONE JSON object:
    {"topics": {"<topic>": <high watermark of partition 0> | null},
     "heartbeat": {"ts_ms": <record timestamp> | null, "ts_type": "CreateTime" | ...},
     "connect": {"http": <code>, "connector": "<state>", "tasks": ["<state>", ...]}}

Read-only: `assign()` only (never `subscribe`), no commit, so no consumer group is created. librdkafka insists on a
`group.id` even for assign-only consumers; without a join or a commit the broker never records it (checked with
`make groups`). Only the TIMESTAMP of the last heartbeat record is read, its value is never decoded. Of the Connect status
only the `state` fields are kept (`trace` can contain values and is dropped).
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

from confluent_kafka import Consumer, TopicPartition

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
CONNECT_URL = os.environ.get("STATUS_CONNECT_URL", "http://connect:8083")
CONNECTOR = os.environ.get("STATUS_CONNECTOR_NAME", "shop-postgres-cdc")
TOPICS = ("shop.public.customers", "shop.public.products", "shop.public.orders")
HEARTBEAT = "__debezium-heartbeat.shop"
TIMEOUT = 5.0
TS_TYPES = {0: "NotAvailable", 1: "CreateTime", 2: "LogAppendTime"}


def kafka_part() -> tuple[dict, dict]:
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "mdp-status-probe-assign-only",
        "enable.auto.commit": False,
        "enable.partition.eof": False,
        "socket.timeout.ms": int(TIMEOUT * 1000),
        "client.id": "status-probe",
    })
    topics: dict[str, int | None] = {}
    heartbeat: dict[str, object] = {"ts_ms": None, "ts_type": None}
    try:
        for topic in TOPICS + (HEARTBEAT,):
            try:
                _low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=TIMEOUT)
                topics[topic] = high
            except Exception:  # unknown topic or broker timeout: no number, status decides
                topics[topic] = None
        high = topics.get(HEARTBEAT)
        if high:
            consumer.assign([TopicPartition(HEARTBEAT, 0, high - 1)])
            msg = consumer.poll(TIMEOUT)
            if msg is not None and msg.error() is None:
                ts_type, ts = msg.timestamp()
                heartbeat = {"ts_ms": ts, "ts_type": TS_TYPES.get(ts_type, str(ts_type))}
            consumer.unassign()
    finally:
        consumer.close()
    return topics, heartbeat


def connect_part() -> dict:
    url = f"{CONNECT_URL}/connectors/{CONNECTOR}/status"
    try:
        with urllib.request.urlopen(url, timeout=TIMEOUT) as resp:
            body = json.load(resp)
            code = resp.status
    except urllib.error.HTTPError as exc:
        return {"http": exc.code, "connector": None, "tasks": []}
    except Exception:
        return {"http": 0, "connector": None, "tasks": []}
    return {
        "http": code,
        "connector": (body.get("connector") or {}).get("state"),
        "tasks": [t.get("state") for t in sorted(body.get("tasks") or [], key=lambda t: t.get("id", 0))],
    }


def main() -> int:
    out: dict[str, object] = {}
    if os.environ.get("STATUS_SKIP_KAFKA") != "1":
        topics, heartbeat = kafka_part()
        out["topics"] = topics
        out["heartbeat"] = heartbeat
    out["connect"] = connect_part()
    print(json.dumps(out, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
