"""Repo-level guardrails: CLI/flags, lake listing, every incident is complete, code compiles."""

import os
import py_compile
import time
from pathlib import Path

import pytest

from incident_lab import bookmarks, cli, flags, lakefs
from incident_lab.generator import generate_jobs

ROOT = Path(__file__).resolve().parents[1]


def test_generator_is_deterministic_and_shaped_like_jobs_index():
    a, b = generate_jobs(50, seed=1), generate_jobs(50, seed=1)
    assert a == b
    assert {"job_id", "company", "title", "location", "workplace", "posted_at", "first_seen_at",
            "last_seen_at", "source", "salary"} <= set(a[0])
    assert all(j["posted_at"] <= j["first_seen_at"] <= j["last_seen_at"] for j in a)
    assert len({j["job_id"] for j in generate_jobs(2000)}) == 2000


def test_flags_break_and_reset():
    assert not flags.is_broken("03")
    cli.main(["break", "3"])
    assert flags.is_broken("03")
    cli.main(["reset", "03"])
    assert not flags.is_broken("03")


def test_env_flag_override(monkeypatch):
    monkeypatch.setenv("LAB_BREAK_07", "1")
    assert flags.is_broken("07")


def test_lakefs_file_backend_feeds_bookmarks(tmp_path):
    d = tmp_path / "bronze" / "job_postings" / "dt=2026-11-01"
    d.mkdir(parents=True)
    (d / "part-0.txt").write_text("{}")
    (tmp_path / "bronze" / "job_postings" / "_spark_metadata").mkdir()
    (tmp_path / "bronze" / "job_postings" / "_spark_metadata" / "0.json").write_text("{}")
    root = f"file://{tmp_path}"
    objs = lakefs.list_objects(root, "bronze/job_postings/")
    assert [o["key"] for o in objs] == ["bronze/job_postings/dt=2026-11-01/part-0.txt"]
    state = bookmarks.commit({}, "ctx", bookmarks.select_new(objs, {}, "ctx"))
    lakefs.write_json(root, "_bookmarks/x.json", state)
    assert lakefs.read_json(root, "_bookmarks/x.json") == state
    time.sleep(1.1)
    (d / "part-1.txt").write_text("{}")
    os.utime(d / "part-1.txt")
    new = bookmarks.select_new(lakefs.list_objects(root, "bronze/job_postings/"), state, "ctx")
    assert [o["key"] for o in new] == ["bronze/job_postings/dt=2026-11-01/part-1.txt"]


@pytest.mark.parametrize("inc", sorted(cli.INCIDENTS))
def test_every_incident_has_readme_solution_and_structure(inc):
    slug = cli.INCIDENTS[inc][0]
    folder = ROOT / "incidents" / f"{inc}-{slug}"
    readme = (folder / "README.md").read_text()
    for section in ("## Scenario", "## Symptoms", "## Break it", "## Hints", "## Guardrail",
                    "## Interview"):
        assert section in readme, f"{folder.name} missing {section}"
    solution = (folder / "solution" / "SOLUTION.md").read_text()
    for step in ("Detect", "Diagnose", "Fix", "Validate", "Prevent", "Communicate"):
        assert step in solution, f"{folder.name} solution missing {step}"


def test_no_orphan_incident_folders():
    folders = {p.name for p in (ROOT / "incidents").iterdir() if p.is_dir()}
    assert folders == {f"{k}-{v[0]}" for k, v in cli.INCIDENTS.items()}


@pytest.mark.parametrize("path", sorted(str(p.relative_to(ROOT)) for d in ("dags", "glue_jobs", "spark_jobs")
                                        for p in (ROOT / d).glob("*.py")))
def test_container_code_compiles(path):
    py_compile.compile(str(ROOT / path), doraise=True)
