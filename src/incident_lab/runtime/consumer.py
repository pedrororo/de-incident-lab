"""Consume ``job-postings-raw`` -> SQLite serving table (+ bronze JSONL on the S3 lake, + DLQ).

Delivery semantics: manual commit *after* the sink write = at-least-once.  Correctness
comes from the idempotent sink (dedup by posting id, newest ``seq`` wins).

Break switches: 01 append-only sink, 02 slow processing + tight max.poll.interval.ms,
03 no DLQ (crash on bad message), 04 strict v1 contract (crash on drift).
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaException, Producer

from .. import flags
from ..dedup import create_table, write_events
from ..events import DLQ_TOPIC, TOPIC, decode
from ..partitioner import ordering_violations
from ..schema import classify_drift, is_breaking, upcast


def sink_path(idempotent: bool) -> str:
    """Separate files so the broken (append) and fixed (upsert) sinks never mix."""
    default = "/lab/lab_state/serving.db" if idempotent else "/lab/lab_state/serving_append.db"
    return os.environ.get("SINK_DB", default)


def handle(raw: bytes | None) -> dict:
    event = decode(raw)  # raises PoisonPill
    if flags.is_broken("04"):
        drift = classify_drift(event["payload"])
        if is_breaking(drift):
            raise TypeError(f"contract v1 violated: {drift}")
        return event
    return upcast(event)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default="jobs-serving-sink")
    ap.add_argument("--crash-after", type=int, default=None,
                    help="hard-exit after N messages written but NOT committed")
    ap.add_argument("--idle-seconds", type=float, default=10)
    ap.add_argument("--bronze", action="store_true", help="also land raw JSONL to the S3 lake")
    a = ap.parse_args()

    slow = flags.is_broken("02")
    conf = {
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "group.id": a.group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 6000 if slow else 45000,
        "max.poll.interval.ms": 7000 if slow else 300000,
    }
    consumer = Consumer(conf)
    assigned = []

    def on_assign(c, ps):
        assigned.append(time.time())
        print("assigned", [p.partition for p in ps])

    consumer.subscribe([TOPIC], on_assign=on_assign,
                       on_revoke=lambda c, ps: print("REVOKED", [p.partition for p in ps]))
    dlq = Producer({"bootstrap.servers": conf["bootstrap.servers"]})
    idempotent = not flags.is_broken("01")
    conn = sqlite3.connect(sink_path(idempotent))
    create_table(conn, idempotent)

    written, last_msg, consumed, started = 0, time.time(), [], time.time()
    bronze: dict[str, list[str]] = defaultdict(list)
    # stop after idle_seconds without messages - but only once we own partitions (after a crash
    # the old member holds them until session.timeout.ms expires: up to 45 s with defaults)
    while time.time() - started < 180:
        msgs = consumer.consume(num_messages=500, timeout=1.0)
        if not msgs:
            if assigned and time.time() - max(last_msg, assigned[-1]) > a.idle_seconds:
                break
            continue
        last_msg = time.time()
        batch = []
        for m in msgs:
            if m.error():  # e.g. _MAX_POLL_EXCEEDED: we were kicked out of the group
                print("consumer error:", m.error())
                continue
            if slow:
                time.sleep(0.05)  # "enrichment call" per record
            if flags.is_broken("03"):
                event = handle(m.value())  # crash-loop on poison pill
            else:
                try:
                    event = handle(m.value())
                except Exception as exc:  # noqa: BLE001
                    dlq.produce(DLQ_TOPIC, key=m.key(), value=m.value() or b"",
                                headers={"error": str(exc)[:500], "src_partition": str(m.partition()),
                                         "src_offset": str(m.offset())})
                    print(f"DLQ p{m.partition()}@{m.offset()}: {exc}")
                    continue
            batch.append(event)
            consumed.append({"job_id": event["payload"]["job_id"], "seq": event["seq"]})
            if a.bronze:
                bronze[event["emitted_at"][:10]].append(m.value().decode())
        write_events(conn, batch, idempotent)
        written += len(batch)
        if a.crash_after is not None and written >= a.crash_after:
            print(f"simulated crash after writing {written} rows WITHOUT committing")
            os._exit(1)
        try:
            consumer.commit(asynchronous=False)
        except KafkaException as exc:  # commit after being kicked out of the group
            print("commit failed (rebalance in progress?):", exc)
    dlq.flush(10)
    if a.bronze:
        from .lake_s3 import put_text

        stamp = int(time.time())
        for dt, lines in bronze.items():
            put_text(f"bronze/job_postings/dt={dt}/consumer-{stamp}.jsonl", "\n".join(lines))
    rows, distinct = conn.execute("SELECT COUNT(*), COUNT(DISTINCT job_id) FROM job_postings").fetchone()
    print(json.dumps({"written_this_run": written, "rows": rows, "distinct_job_ids": distinct,
                      "ordering_violations": len(ordering_violations(consumed))}))
    consumer.close()


if __name__ == "__main__":
    main()
