"""Data-modeling guardrails (15-19): grain, uniqueness, referential integrity, SCD2."""

import sqlite3

import pytest

from incident_lab.modeling import grain, keys, normalize, scd2, star


@pytest.fixture
def model(jobs):
    return star.load(star.connect(), jobs)


# --- ER model integrity ---------------------------------------------------------------
def test_er_model_has_no_fk_violations(model):
    assert star.fk_violations(model) == []


@pytest.mark.parametrize("table,grain_cols", [
    ("dim_source", "source_sk"), ("dim_company", "company_sk"), ("job_posting", "job_sk"),
    ("job_posting", "source_sk, job_id"), ("job_snapshot", "job_sk, valid_from"),
    ("dim_skill", "skill_name"), ("job_skill", "job_sk, skill_sk"),
])
def test_er_model_grain_is_unique(model, table, grain_cols):
    dup = model.execute(f"SELECT {grain_cols}, COUNT(*) c FROM {table} GROUP BY {grain_cols} "
                        "HAVING c > 1").fetchall()
    assert dup == []


def test_er_model_rejects_orphan_bridge_row(model):
    with pytest.raises(sqlite3.IntegrityError):
        model.execute("INSERT INTO job_skill VALUES ('nope', 'nope')")


def test_er_model_one_current_snapshot_per_posting(model):
    bad = model.execute("SELECT job_sk FROM job_snapshot GROUP BY job_sk "
                        "HAVING SUM(is_current) != 1").fetchall()
    assert bad == []


# --- 15 fan-out join ------------------------------------------------------------------
def test_15_fanout_join_double_counts(jobs):
    postings = [{"job_sk": j["job_id"], "company": j["company"]} for j in jobs]
    bridge = [{"job_sk": j["job_id"], "skill": s} for j in jobs for s in j["skills"]]
    joined = grain.join(postings, bridge, "job_sk")
    assert grain.fanout_factor(postings, bridge, "job_sk") > 2
    wrong = grain.count_by(joined, "company")
    right = grain.count_by(joined, "company", distinct="job_sk")
    assert wrong != right and right == grain.count_by(postings, "company")
    with pytest.raises(AssertionError):
        grain.assert_grain(joined, ("job_sk",))


# --- 16 surrogate keys ----------------------------------------------------------------
def test_16_numeric_ids_collide_across_sources():
    rows = [{"job_id": "48213", "source": "gupy"}, {"job_id": "48213", "source": "workday"},
            {"job_id": "777", "source": "gupy"}]
    assert keys.natural_key_collisions(rows) == {"48213": {"gupy", "workday"}}
    sks = {keys.surrogate_key(r["source"], r["job_id"]) for r in rows}
    assert len(sks) == 3


def test_16_surrogate_key_is_deterministic_and_null_safe():
    assert keys.surrogate_key("gupy", "1") == keys.surrogate_key("gupy", "1")
    assert keys.surrogate_key(None, "1") != keys.surrogate_key("", "1")


def test_16_model_enforces_source_scoped_uniqueness(model):
    row = model.execute("SELECT job_id, source_sk, company_sk FROM job_posting LIMIT 1").fetchone()
    with pytest.raises(sqlite3.IntegrityError):
        model.execute("INSERT INTO job_posting VALUES ('other-sk', ?, ?, ?, 'x', 'x')", row)


# --- 17 SCD2 --------------------------------------------------------------------------
OBS = [
    {"job_sk": "j1", "observed_at": "2026-11-01T09:00:00", "title": "Data Engineer",
     "location": "SP", "workplace": "hybrid", "salary": None},
    {"job_sk": "j1", "observed_at": "2026-11-02T09:00:00", "title": "Data Engineer",
     "location": "SP", "workplace": "hybrid", "salary": None},  # no change -> no version
    {"job_sk": "j1", "observed_at": "2026-11-05T15:30:00", "title": "Senior Data Engineer",
     "location": "SP", "workplace": "remote", "salary": "R$ 15.000"},
]


def test_17_correct_scd2_has_no_gaps_or_overlaps():
    rows = scd2.build_scd2(OBS)
    assert len(rows) == 2
    assert scd2.check_scd2(rows) == {"overlaps": [], "gaps": [], "multiple_current": [],
                                     "bad_interval": []}
    assert len(scd2.as_of(rows, "j1", "2026-11-05T15:30:00")) == 1


def test_17_minus_one_day_creates_gaps():
    rows = scd2.build_scd2_buggy(OBS)
    assert scd2.check_scd2(rows)["gaps"] == ["j1"]
    assert scd2.as_of(rows, "j1", "2026-11-05T10:00:00") == []  # posting "disappears"


def test_17_rerun_without_closing_creates_two_current_rows():
    rows = scd2.build_scd2(OBS)
    rows.append({**rows[-1], "valid_from": "2026-11-06T00:00:00"})  # blind append on rerun
    issues = scd2.check_scd2(rows)
    assert issues["multiple_current"] == ["j1"] and issues["overlaps"] == ["j1"]


# --- 18 OBT mixing grains -------------------------------------------------------------
def test_18_obt_counts_snapshots_not_jobs(jobs):
    obt = [{"job_sk": j["job_id"], "company": j["company"], "seen_date": f"2026-11-0{d}"}
           for j in jobs[:50] for d in range(1, 4)]  # one row per job per day seen
    assert sum(grain.count_by(obt, "company").values()) == 150  # what the dashboard showed
    assert sum(grain.count_by(obt, "company", distinct="job_sk").values()) == 50  # truth
    grain.assert_grain(obt, ("job_sk", "seen_date"))  # the declared OBT grain holds


# --- 19 normalization -----------------------------------------------------------------
def test_19_delimited_skills_violate_1nf_and_fragment():
    raw = ["Python, SQL; spark", "PySpark/sql", "python"]
    assert normalize.violates_1nf(raw)
    assert normalize.split_skills(raw[0]) == ["python", "spark", "sql"]
    assert normalize.split_skills(raw[1]) == ["spark", "sql"]


def test_19_bridge_rows_are_canonical(model):
    names = {r[0] for r in model.execute("SELECT skill_name FROM dim_skill")}
    assert names == {n.lower() for n in names}
    assert not normalize.violates_1nf(list(names))
