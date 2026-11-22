"""Produce job-posting events to ``job-postings-raw`` (keyed by source).

Break switches: 03 injects poison pills, 04 ships schema v2, 05 drops the key
("to spread the hot partition") and skews volume towards linkedin.
"""

from __future__ import annotations

import argparse
import os
import random

from confluent_kafka import Producer

from .. import flags
from ..events import TOPIC, encode, events_for_jobs
from ..generator import generate_jobs
from ..schema import to_v2_salary


def build_events(n: int, seed: int) -> list[tuple[bytes | None, bytes | None]]:
    """(key, value) pairs in emission order."""
    skew = flags.is_broken("05") or flags.is_broken("12")
    jobs = generate_jobs(n, seed, hot_source="linkedin" if skew else None,
                         hot_share=0.6 if skew else 0.0)
    rng = random.Random(seed)
    out: list[tuple[bytes | None, bytes | None]] = []
    for ev in events_for_jobs(jobs):
        if flags.is_broken("04") and rng.random() < 0.3:
            ev["schema_version"] = 2
            ev["payload"]["salary"] = to_v2_salary(ev["payload"]["salary"]) or {
                "min": 0, "max": 0, "currency": "BRL", "period": "month"}
            ev["payload"]["seniority"] = rng.choice(["junior", "pleno", "senior"])
        out.append((ev["key"].encode(), encode(ev)))
    if flags.is_broken("03"):
        for pos, bad in ((len(out) // 3, b"\xff\xfe not json"),
                         (len(out) // 2, b'{"event_id": "trunc'), (2 * len(out) // 3, None)):
            out.insert(pos, (b"gupy", bad))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=500, help="postings (2 events each)")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    p = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"),
        "enable.idempotence": True,  # no broker-side dupes on producer retry
        "acks": "all",
        "linger.ms": 20,
        "partitioner": "murmur2_random",  # same partition as Java clients for the same key
    })
    events = build_events(a.n, a.seed)
    rng = random.Random(a.seed)
    for key, value in events:
        if flags.is_broken("05"):
            # the "fix" for the hot linkedin partition: spray records over all partitions
            p.produce(TOPIC, value=value, partition=rng.randrange(6))
        else:
            p.produce(TOPIC, key=key, value=value)
        p.poll(0)
    p.flush(30)
    print(f"produced {len(events)} messages to {TOPIC} (broken: {sorted(flags.load())})")


if __name__ == "__main__":
    main()
