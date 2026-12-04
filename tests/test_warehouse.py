"""Guardrails for the Snowflake-style warehouse incidents (20-24).  sqlite3 + stdlib, no account."""

import sqlite3
from datetime import datetime, timedelta

import pytest

from incident_lab.snowflake import credits, incremental, merge, timetravel, variant


# --- 20 MERGE from a stream with several versions per key -----------------------------
@pytest.fixture
def stream_conn():
    conn = merge.connect()
    merge.load_stream(conn, merge.stream_batch())
    return conn


def test_20_merge_straight_from_stream_inserts_every_version(stream_conn):
    merge.merge_naive(stream_conn)
    assert merge.duplicate_keys(stream_conn) == ["gupy:101", "workday:55"]
    assert stream_conn.execute("SELECT COUNT(*) FROM dim_posting").fetchone()[0] == 6


def test_20_second_batch_on_existing_keys_is_nondeterministic(stream_conn):
    merge.merge_dedup(stream_conn)
    merge.load_stream(stream_conn, merge.stream_batch())
    with pytest.raises(merge.NondeterministicMerge):
        merge.merge_naive(stream_conn, strict=True)  # ERROR_ON_NONDETERMINISTIC_MERGE = TRUE


def test_20_qualify_dedup_keeps_latest_version_per_key(stream_conn):
    merge.merge_dedup(stream_conn)
    assert merge.duplicate_keys(stream_conn) == []
    rows = dict(stream_conn.execute("SELECT job_key, title FROM dim_posting").fetchall())
    assert rows == {"gupy:101": "Senior Data Engineer", "lever:7": "Analytics Engineer",
                    "workday:55": "Data Platform Engineer"}
    # tie on updated_at broken by seq: the later stream row (with salary) wins
    assert stream_conn.execute("SELECT salary FROM dim_posting WHERE job_key = 'workday:55'"
                               ).fetchone()[0] == 15000.0


def test_20_dedup_merge_is_idempotent_and_ignores_older_versions(stream_conn):
    merge.merge_dedup(stream_conn)
    before = stream_conn.execute("SELECT * FROM dim_posting ORDER BY job_key").fetchall()
    merge.load_stream(stream_conn, merge.stream_batch())  # replayed batch
    merge.merge_dedup(stream_conn)
    merge.load_stream(stream_conn, [dict(merge.stream_batch()[0])])  # a stale version arrives late
    merge.merge_dedup(stream_conn)
    assert stream_conn.execute("SELECT * FROM dim_posting ORDER BY job_key").fetchall() == before


# --- 21 VARIANT schema drift ----------------------------------------------------------
def test_21_strict_view_fails_whole_query_on_drift():
    with pytest.raises(variant.CastError, match="to FIXED"):
        variant.build_view(variant.sample_payloads(), strict=True)


def test_21_tolerant_view_absorbs_known_drift():
    rows = {r["job_id"]: r for r in variant.build_view(variant.sample_payloads(), strict=False)}
    assert len(rows) == 11
    assert rows["100"]["salary_max"] == 12000.0 and rows["100"]["currency"] == "BRL"
    assert rows["100"]["location"] == "Belo Horizonte"  # location_name alias
    assert rows["1"]["salary_min"] == rows["1"]["salary_max"] == 12001.0


def test_21_bad_rows_are_quarantined_not_dropped():
    payloads = variant.sample_payloads()
    good, bad = variant.split_quarantine(payloads)
    assert len(good) + len(bad) == len(payloads)
    assert len(bad) == 1 and set(bad[0]["reasons"]) == {"missing title", "salary not numeric: 'a combinar'"}


def test_21_alert_on_quarantine_share_and_unknown_keys():
    payloads = variant.sample_payloads() + [{"job_id": 9, "source": "gupy", "title": "DE", "remote_ok": True}]
    good, bad = variant.split_quarantine(payloads)
    new_keys = {k for r in good for k in r["unknown_keys"]}
    alerts = variant.drift_alert(len(payloads), len(bad), new_keys)
    assert any("quarantine" in a for a in alerts) and any("remote_ok" in a for a in alerts)
    assert variant.drift_alert(1000, 0, set()) == []


# --- 22 warehouse cost spike ----------------------------------------------------------
DAY_END = datetime(2026, 11, 25)


@pytest.fixture(scope="module")
def history():
    return credits.read_query_history()


def test_22_no_auto_suspend_bills_idle_hours(history):
    rep = credits.estimate(history, credits.BROKEN, DAY_END)["ADHOC_WH"]
    assert rep["billed_h"] == pytest.approx(12.5)  # first query 11:30 -> midnight
    assert rep["credits"] == pytest.approx(100.0) and rep["idle_share"] > 0.5


def test_22_fixed_config_cuts_credits_and_stays_under_quota(history):
    broken = sum(r["credits"] for r in credits.estimate(history, credits.BROKEN, DAY_END).values())
    fixed = sum(r["credits"] for r in credits.estimate(history, credits.FIXED, DAY_END).values())
    assert broken > 60 and "SUSPEND" in credits.resource_monitor_actions(broken, quota=60)
    assert fixed < 30 and credits.resource_monitor_actions(fixed, quota=60) == []


def test_22_billing_rules_minimum_and_session_split():
    t = datetime(2026, 11, 24, 10)

    def q(start_min, secs):
        s = t + timedelta(minutes=start_min)
        return credits.Query("q", "WH", "u", s, s + timedelta(seconds=secs), "SUCCESS", 1, 1, "")

    assert credits.billed_seconds(credits.sessions([q(0, 5)], 60, DAY_END)) == 65  # 5 s + 60 s idle
    assert credits.billed_seconds(credits.sessions([q(0, 1)], 0, DAY_END)) == 60  # 60 s minimum
    assert len(credits.sessions([q(0, 10), q(30, 10)], 60, DAY_END)) == 2  # suspended in between
    assert len(credits.sessions([q(0, 10), q(30, 10)], None, DAY_END)) == 1


def test_22_detects_runaway_query_and_full_scans(history):
    assert [q.user for q in credits.runaway_queries(history)] == ["ANALYST_ANA"]
    assert len(credits.full_scans(history)) == 2  # clustering / query-rewrite candidates


def test_22_config_lint_blocks_never_suspending_warehouse():
    assert "ADHOC_WH: AUTO_SUSPEND disabled" in credits.config_problems(credits.BROKEN)
    assert credits.config_problems(credits.FIXED) == []


# --- 23 late-arriving data + watermark ------------------------------------------------
def _run(fn, **kw):
    conn = incremental.connect()
    incremental.land(conn, incremental.sample_events())
    for run_at in incremental.hourly_runs():
        fn(conn, run_at, **kw)
    return conn


def test_23_watermark_silently_misses_late_rows():
    conn = _run(incremental.run_watermark)
    assert incremental.reconcile(conn) == {"2026-11-24": 33}
    assert incremental.duplicates(conn) == 0  # nothing fails: the model is just incomplete


def test_23_lookback_without_merge_duplicates_the_overlap():
    conn = _run(incremental.run_lookback_append, lookback_min=180)
    assert incremental.reconcile(conn) == {} and incremental.duplicates(conn) > 0


def test_23_lookback_plus_merge_is_complete_and_rerunnable():
    conn = _run(incremental.run_lookback_merge, lookback_min=180)
    assert incremental.reconcile(conn) == {} and incremental.duplicates(conn) == 0
    snapshot = conn.execute("SELECT * FROM fct_events ORDER BY event_id").fetchall()
    incremental.run_lookback_merge(conn, incremental.hourly_runs()[-1])  # rerun last run
    assert conn.execute("SELECT * FROM fct_events ORDER BY event_id").fetchall() == snapshot


def test_23_window_shorter_than_lateness_is_caught_by_reconciliation():
    conn = _run(incremental.run_lookback_merge, lookback_min=30)
    assert incremental.reconcile(conn)  # the DQ check fires; size lookback from observed lateness
    assert incremental.max_lateness_minutes(conn) == pytest.approx(360)


# --- 24 Time Travel + governance ------------------------------------------------------
T0 = datetime(2026, 11, 20, 9)


def _table(retention_days):
    t = timetravel.VersionedTable(sqlite3.connect(":memory:"), "fct_job_snapshot", timetravel.COLUMNS,
                                  retention_days=retention_days)
    t.insert_rows(timetravel.sample_rows(), at=T0, statement_id="q-load")
    t.dml("DELETE FROM fct_job_snapshot WHERE workplace = 'remote'", at=T0 + timedelta(hours=9),
          statement_id="q-oops")
    return t


def test_24_before_statement_restores_exactly_the_deleted_rows():
    t = _table(retention_days=7)
    assert t.count() == 33
    src = t.before("q-oops", now=T0 + timedelta(days=3))
    assert t.restore_missing(src, at=T0 + timedelta(days=3), statement_id="q-restore") == 17
    assert t.restore_missing(src, at=T0 + timedelta(days=3), statement_id="q-restore2") == 0  # idempotent
    assert t.count() == t.count(t.at(T0 + timedelta(hours=1), now=T0 + timedelta(days=3))) == 50


def test_24_retention_window_expired_means_no_time_travel():
    with pytest.raises(timetravel.TimeTravelUnavailable):
        _table(retention_days=1).before("q-oops", now=T0 + timedelta(days=3))  # Friday -> Monday
    with pytest.raises(timetravel.TimeTravelUnavailable):
        _table(retention_days=0).before("q-oops", now=T0 + timedelta(hours=10))


def test_24_retention_lint():
    assert timetravel.retention_problems({"fct_job_snapshot": 0, "dim_company": 7}) == [
        "fct_job_snapshot: DATA_RETENTION_TIME_IN_DAYS = 0 < 1"]


def test_24_grant_all_lets_a_read_only_role_delete():
    assert timetravel.can("ANALYST", "DELETE", timetravel.TABLE, timetravel.GRANTS_BROKEN)
    assert timetravel.least_privilege_violations(timetravel.GRANTS_BROKEN)
    assert timetravel.least_privilege_violations(timetravel.GRANTS_FIXED) == []


def test_24_role_hierarchy_inherits_privileges():
    g = timetravel.GRANTS_FIXED
    assert timetravel.can("SYSADMIN", "DELETE", timetravel.TABLE, g)  # via TRANSFORMER
    assert timetravel.can("HR_ANALYST", "SELECT", timetravel.TABLE, g)  # via ANALYST
    assert not timetravel.can("ANALYST", "DELETE", timetravel.TABLE, g)


def test_24_masking_policy_hides_salary_from_non_hr_roles():
    assert timetravel.mask_salary(18000.0, {"HR_ANALYST"}) == 18000.0
    assert timetravel.mask_salary(18000.0, {"ANALYST"}) is None
    assert timetravel.mask_salary(18000.0, {"SYSADMIN"}) is None  # masking applies to admins too
