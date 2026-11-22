"""Incident 10: Glue job bookmarks - reprocessing and missed files.

Local Glue libs do not persist bookmarks (there is no Glue service), so the lab emulates
them with the same *semantics* AWS documents for S3 sources: state is keyed by
``transformation_ctx``; a run reads objects modified after the last high-water mark and
the state only advances on ``job.commit()``.

Failure modes reproduced:
* no ``job.commit()`` (or bookmark disabled / missing transformation_ctx) -> every run
  reprocesses everything -> duplicates in silver.
* strict ``last_modified > hwm`` with second-granularity mtimes -> a file landing in the
  same second as the watermark, after the listing, is skipped forever (silent data loss).
"""

from __future__ import annotations

import json
from pathlib import Path


def select_new(objects: list[dict], state: dict, ctx: str | None,
               strategy: str = "correct") -> list[dict]:
    """Objects to process this run.  ``objects``: {"key", "last_modified", "size"}."""
    if not ctx:  # no transformation_ctx => Glue cannot bookmark this source
        return sorted(objects, key=lambda o: (o["last_modified"], o["key"]))
    st = state.get(ctx, {})
    hwm = st.get("hwm")
    seen_at_hwm = set(st.get("keys_at_hwm", []))
    out = []
    for o in objects:
        lm = o["last_modified"]
        if hwm is None or lm > hwm:
            out.append(o)
        elif strategy == "correct" and lm == hwm and o["key"] not in seen_at_hwm:
            out.append(o)
    return sorted(out, key=lambda o: (o["last_modified"], o["key"]))


def commit(state: dict, ctx: str | None, processed: list[dict]) -> dict:
    """Equivalent of ``job.commit()``: advance the bookmark for ``ctx``."""
    if not ctx or not processed:
        return state
    st = state.get(ctx, {})
    hwm = max([o["last_modified"] for o in processed] + ([st["hwm"]] if st.get("hwm") else []))
    keys = {o["key"] for o in processed if o["last_modified"] == hwm}
    if st.get("hwm") == hwm:
        keys |= set(st.get("keys_at_hwm", []))
    new = dict(state)
    new[ctx] = {"hwm": hwm, "keys_at_hwm": sorted(keys)}
    return new


def load_state(path: str | Path) -> dict:
    p = Path(path)
    return json.loads(p.read_text()) if p.exists() else {}


def save_state(path: str | Path, state: dict) -> None:
    Path(path).write_text(json.dumps(state, indent=2, sort_keys=True))
