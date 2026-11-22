"""Guardrails for the Glue / EMR (Spark) incidents (10-14)."""

from collections import Counter

from incident_lab import bookmarks, compaction, cost, partitioning, skew
from incident_lab.generator import generate_jobs

MB = 1024 * 1024
CTX = "bronze_job_postings"


def _obj(key, ts, size=1000):
    return {"key": key, "last_modified": ts, "size": size}


# --- 10 job bookmarks -----------------------------------------------------------------
def test_10_without_commit_every_run_reprocesses():
    objs = [_obj("bronze/a.json", "2026-11-01T10:00:00"), _obj("bronze/b.json", "2026-11-01T11:00:00")]
    state: dict = {}
    run1 = bookmarks.select_new(objs, state, CTX)
    run2 = bookmarks.select_new(objs, state, CTX)  # job.commit() never called
    assert len(run1) == len(run2) == 2


def test_10_missing_transformation_ctx_disables_bookmark():
    objs = [_obj("bronze/a.json", "2026-11-01T10:00:00")]
    state = bookmarks.commit({}, None, objs)
    assert bookmarks.select_new(objs, state, None) == objs


def test_10_commit_prevents_reprocessing():
    objs = [_obj("bronze/a.json", "2026-11-01T10:00:00")]
    state = bookmarks.commit({}, CTX, bookmarks.select_new(objs, {}, CTX))
    assert bookmarks.select_new(objs, state, CTX) == []


def test_10_strict_gt_misses_same_second_file_correct_does_not():
    first = [_obj("bronze/a.json", "2026-11-01T10:00:00")]
    state = bookmarks.commit({}, CTX, first)
    late = first + [_obj("bronze/late.json", "2026-11-01T10:00:00")]  # same second, listed later
    assert bookmarks.select_new(late, state, CTX, strategy="strict_gt") == []  # silent loss
    assert [o["key"] for o in bookmarks.select_new(late, state, CTX)] == ["bronze/late.json"]


def test_10_every_file_processed_exactly_once_over_many_runs():
    arrivals = [[_obj(f"bronze/{r}-{i}.json", f"2026-11-01T10:0{r}:00") for i in range(3)] for r in range(5)]
    listing, state, processed = [], {}, []
    for batch in arrivals:
        listing += batch
        new = bookmarks.select_new(listing, state, CTX)
        processed += [o["key"] for o in new]
        state = bookmarks.commit(state, CTX, new)
    assert sorted(processed) == sorted(o["key"] for o in listing)


# --- 11 small files -------------------------------------------------------------------
def _tiny_files(parts=3, per_part=400):
    return [{"key": f"silver/job_postings/dt=2026-11-0{p}/part-{i:05}.parquet", "size": 8 * 1024}
            for p in range(1, parts + 1) for i in range(per_part)]


def test_11_report_flags_small_files():
    rep = compaction.small_file_report(_tiny_files())
    assert rep["small_pct"] == 1.0 and rep["files_per_partition"] == 400


def test_11_compaction_plan_stays_within_partition_and_target():
    files = _tiny_files()
    plan = compaction.plan_compaction(files, target_bytes=1 * MB)
    sizes = {f["key"]: f["size"] for f in files}
    for part, bins in plan.items():
        for b in bins:
            assert all(k.startswith(part) for k in b)
            assert sum(sizes[k] for k in b) <= 1 * MB
    assert sum(len(b) for bins in plan.values() for b in bins) == len(files)


def test_11_output_file_count():
    assert compaction.output_files_for(3 * 1024 * MB) == 24
    assert compaction.output_files_for(10 * MB) == 1


# --- 12 skew + OOM --------------------------------------------------------------------
def test_12_hot_source_is_detected_as_skew():
    jobs = generate_jobs(3000, seed=3, hot_source="linkedin", hot_share=0.6)
    counts = Counter(j["source"] for j in jobs)
    assert skew.is_skewed(counts, factor=3.0) and skew.skew_report(counts)["top_key"] == "linkedin"


def test_12_salting_bounds_bucket_size():
    counts = Counter({"linkedin": 6_000_000, "gupy": 400_000})
    plan = skew.salt_plan(counts, target_rows=500_000)
    assert plan == {"linkedin": 12, "gupy": 1}
    assert skew.salted_key("linkedin", 13, plan["linkedin"]) == "linkedin#1"


def test_12_oom_risk_and_shuffle_partitions():
    assert skew.oom_risk(3 * 1024 * MB, executor_memory_bytes=8 * 1024 * MB, cores=4)
    assert not skew.oom_risk(100 * MB, executor_memory_bytes=8 * 1024 * MB, cores=4)
    assert skew.shuffle_partitions(50 * 1024 * MB) == 400


# --- 13 wrong partitioning ------------------------------------------------------------
def test_13_partition_by_timestamp_rejected_by_date_accepted():
    jobs = generate_jobs(2000, seed=5)
    assert partitioning.check_scheme(jobs, ["posted_at"])  # problems found
    for j in jobs:
        j["posted_date"] = j["posted_at"][:10]
    assert partitioning.check_scheme(jobs, ["posted_date"], min_rows_per_partition=20) == []


def test_13_unshuffled_write_multiplies_files():
    jobs = [dict(j, posted_date=j["posted_at"][:10]) for j in generate_jobs(2000, seed=5)]
    assert partitioning.estimated_files(jobs, ["posted_date"], writer_tasks=200) == 30 * 200


# --- 14 Glue vs EMR cost --------------------------------------------------------------
def test_14_heavy_long_job_belongs_on_emr():
    heavy = cost.JobProfile("gold_skills_nlp", runtime_hours=3, workers=20)
    assert cost.recommend_engine(heavy, needs_custom_libs=True) == "emr"
    assert cost.over_budget(cost.glue_monthly(heavy), budget=500)


def test_14_small_catalog_job_belongs_on_glue():
    small = cost.JobProfile("bronze_to_silver", runtime_hours=0.1, workers=2)
    assert cost.recommend_engine(small, needs_catalog_bookmarks=True) == "glue"
    assert cost.glue_monthly(small) < 5
