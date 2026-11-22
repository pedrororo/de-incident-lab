"""Guardrails for the Kafka incidents (01-05).  Pure Python, no broker needed."""

import sqlite3

import pytest

from incident_lab import dedup, lag, partitioner, poison, schema
from incident_lab.events import PoisonPill, decode, encode
from incident_lab.generator import generate_jobs


# --- 01 duplicate delivery ------------------------------------------------------------
def test_01_crash_before_commit_redelivers(events):
    delivered = dedup.simulate_at_least_once(events, commit_every=100, crash_after=250)
    assert len(delivered) == len(events) + 50  # offsets 200-249 were redelivered


def test_01_append_sink_duplicates_idempotent_sink_does_not(events):
    delivered = dedup.simulate_at_least_once(events, commit_every=100, crash_after=250)
    naive, safe = dedup.AppendSink(), dedup.IdempotentSink()
    for e in delivered:
        naive.write(e)
        safe.write(e)
    assert dedup.duplicate_keys(naive.rows)  # the incident
    assert len(safe.rows) == len({e["payload"]["job_id"] for e in events})  # the fix


def test_01_sqlite_upsert_is_replay_safe(events):
    conn = sqlite3.connect(":memory:")
    dedup.create_table(conn, idempotent=True)
    dedup.write_events(conn, events[:400], idempotent=True)
    dedup.write_events(conn, events[300:], idempotent=True)  # replayed overlap
    dedup.write_events(conn, events[:10], idempotent=True)  # stale old versions
    rows, distinct = conn.execute("SELECT COUNT(*), COUNT(DISTINCT job_id) FROM job_postings").fetchone()
    assert rows == distinct
    assert conn.execute("SELECT MIN(seq) FROM job_postings").fetchone()[0] == 3  # newest wins


# --- 02 lag / rebalance storm ---------------------------------------------------------
def test_02_slow_batch_exceeds_poll_interval():
    budget = lag.poll_budget(per_record_ms=50, max_poll_records=500, max_poll_interval_ms=7000)
    assert budget.batch_ms == 25000 and not budget.safe


def test_02_recommended_batch_fits_with_headroom():
    n = lag.recommend_max_poll_records(per_record_ms=50, max_poll_interval_ms=300000)
    assert lag.poll_budget(50, n, 300000).safe


def test_02_lag_and_drain():
    assert lag.partition_lag({0: 100, 1: 50}, {0: 40, 1: None}) == {0: 60, 1: 50}
    assert lag.time_to_drain(1000, consume_rate=10, produce_rate=12) is None
    assert lag.time_to_drain(1000, consume_rate=20, produce_rate=10) == 100


# --- 03 poison pill -------------------------------------------------------------------
def test_03_naive_consumer_crash_loops(events):
    msgs = [encode(e) for e in events[:20]]
    msgs.insert(10, b"\xff not json")
    restarts, committed = poison.naive_consume(msgs, max_restarts=5)
    assert restarts > 5 and committed == 10  # stuck forever on offset 10


def test_03_dlq_consumer_moves_on(events):
    msgs = [encode(e) for e in events[:100]]
    msgs[10], msgs[50] = b"\xff not json", None
    res = poison.consume_with_dlq(msgs)
    assert len(res.processed) == 98 and [d["offset"] for d in res.dlq] == [10, 50]
    assert res.committed_offset == 100


def test_03_circuit_breaker_on_systemic_failure():
    with pytest.raises(RuntimeError, match="systemic"):
        poison.consume_with_dlq([b"garbage"] * 10)


def test_03_decode_rejects_non_envelope():
    with pytest.raises(PoisonPill):
        decode(b'{"hello": 1}')


# --- 04 schema drift ------------------------------------------------------------------
def _v2(event):
    p = dict(event["payload"], salary={"min": 8000, "max": 12000, "currency": "BRL",
                                       "period": "month"}, seniority="senior")
    return {**event, "schema_version": 2, "payload": p}


def test_04_contract_detects_type_change_and_new_field(events):
    drift = schema.classify_drift(_v2(events[0])["payload"])
    assert drift["type_changes"] == ["salary:dict"] and drift["new_fields"] == ["seniority"]
    assert schema.is_breaking(drift)


def test_04_adding_optional_field_is_not_breaking(events):
    payload = dict(events[0]["payload"], seniority="pleno")
    assert not schema.is_breaking(schema.classify_drift(payload))


def test_04_upcaster_reads_both_versions(events):
    v1 = schema.upcast(dict(events[0], payload=dict(events[0]["payload"],
                                                    salary="R$ 8.000 - R$ 12.000 / mês")))
    v2 = schema.upcast(_v2(events[0]))
    assert v1["payload"]["salary"] == v2["payload"]["salary"]
    assert set(v1["payload"]) == set(v2["payload"])


def test_04_unknown_version_rejected(events):
    with pytest.raises(ValueError):
        schema.upcast({**events[0], "schema_version": 3})


# --- 05 partition skew / ordering -----------------------------------------------------
def test_05_murmur2_matches_kafka_java_client():
    # vectors from Kafka's UtilsTest
    assert partitioner.murmur2(b"21") == -973932308
    assert partitioner.murmur2(b"foobar") == -790332482
    assert partitioner.murmur2(b"a-little-bit-long-string") == -985981536
    assert partitioner.murmur2(b"abc") == 479470107


def test_05_hot_source_key_skews_partitions():
    jobs = generate_jobs(2000, seed=1, hot_source="linkedin", hot_share=0.6)
    load = partitioner.partition_load([j["source"] for j in jobs], 6)
    assert partitioner.skew_ratio(load) > 2.5
    assert partitioner.hot_keys([j["source"] for j in jobs]) == ["linkedin"]
    # keying by posting id spreads load and still keeps per-posting ordering
    by_job = partitioner.partition_load([j["job_id"] for j in jobs], 6)
    assert partitioner.skew_ratio(by_job) < 1.2


def test_05_ordering_violation_detected():
    consumed = [{"job_id": "a", "seq": 2}, {"job_id": "a", "seq": 1}, {"job_id": "b", "seq": 1}]
    assert partitioner.ordering_violations(consumed) == ["a"]
