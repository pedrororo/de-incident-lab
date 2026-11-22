import pytest

from incident_lab.events import events_for_jobs
from incident_lab.generator import generate_jobs


@pytest.fixture(scope="session")
def jobs():
    return generate_jobs(300, seed=7)


@pytest.fixture(scope="session")
def events(jobs):
    return events_for_jobs(jobs)


@pytest.fixture(autouse=True)
def isolated_flags(tmp_path, monkeypatch):
    """Never let tests read or write the real lab_state/flags.json."""
    from incident_lab import flags

    monkeypatch.setattr(flags, "STATE_DIR", tmp_path)
    monkeypatch.setattr(flags, "FLAGS_FILE", tmp_path / "flags.json")
