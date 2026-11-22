"""Break switches.  ``make break-NN`` flips a flag in lab_state/flags.json; producers,
consumers, DAGs and Glue/Spark jobs read it and misbehave on purpose."""

from __future__ import annotations

import json
import os
from pathlib import Path

STATE_DIR = Path(os.environ.get("LAB_STATE_DIR", Path(__file__).resolve().parents[2] / "lab_state"))
FLAGS_FILE = STATE_DIR / "flags.json"


def load() -> dict[str, bool]:
    try:
        return json.loads(FLAGS_FILE.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save(flags: dict[str, bool]) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    FLAGS_FILE.write_text(json.dumps(flags, indent=2, sort_keys=True))


def is_broken(incident: str) -> bool:
    """``incident`` is the two-digit id, e.g. "03".  Env LAB_BREAK_03=1 also works."""
    if os.environ.get(f"LAB_BREAK_{incident}") == "1":
        return True
    return bool(load().get(incident))


def set_broken(incident: str, broken: bool) -> None:
    flags = load()
    if broken:
        flags[incident] = True
    else:
        flags.pop(incident, None)
    save(flags)
