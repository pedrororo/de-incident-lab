"""Event envelope for the ``job-postings-raw`` topic.

Envelope: event_id (unique per emission), event_type, schema_version, emitted_at,
key (= source, the partition key), seq (per-job version counter) and payload (the posting).
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta

TOPIC = "job-postings-raw"
DLQ_TOPIC = "job-postings-raw.dlq"
EVENT_TYPES = ("job_created", "job_updated", "job_closed")


class PoisonPill(ValueError):
    """Raised when bytes on the topic cannot be decoded into an envelope."""


def make_event(job: dict, event_type: str, seq: int, emitted_at: str, version: int = 1) -> dict:
    event_id = hashlib.sha1(f"{job['job_id']}|{event_type}|{seq}".encode()).hexdigest()[:20]
    return {
        "event_id": event_id,
        "event_type": event_type,
        "schema_version": version,
        "emitted_at": emitted_at,
        "key": job["source"],
        "seq": seq,
        "payload": job,
    }


def events_for_jobs(jobs: list[dict]) -> list[dict]:
    """Per job: created (seq 1), a quick recruiter edit 2 min later for 1/3 of jobs (seq 2),
    and a last-seen update (seq 3).  Globally ordered by emitted_at."""
    events = []
    for job in jobs:
        events.append(make_event(job, "job_created", 1, job["first_seen_at"]))
        if int(job["job_id"], 16) % 3 == 0:
            edited = dict(job, title=job["title"] + " (Remote OK)")
            events.append(make_event(edited, "job_updated", 2, shift_iso(job["first_seen_at"], minutes=2)))
        events.append(make_event(dict(job), "job_updated", 3, job["last_seen_at"]))
    events.sort(key=lambda e: (e["emitted_at"], e["event_id"]))
    return events


def encode(event: dict) -> bytes:
    return json.dumps(event, ensure_ascii=False, sort_keys=True).encode("utf-8")


def decode(raw: bytes | None) -> dict:
    """Strict decode: anything that is not a JSON envelope is a poison pill."""
    if raw is None:
        raise PoisonPill("tombstone / null value")
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PoisonPill(f"undecodable message: {exc}") from exc
    if not isinstance(obj, dict) or not {"event_id", "payload"} <= obj.keys():
        raise PoisonPill("not an event envelope")
    return obj


def shift_iso(ts: str, **delta: float) -> str:
    return (datetime.fromisoformat(ts) + timedelta(**delta)).isoformat()
