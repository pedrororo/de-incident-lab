"""Incident 21: VARIANT / JSON schema drift breaks a flattened view.

Raw postings land as ``VARIANT`` (``COPY INTO raw_postings FROM @stage FILE_FORMAT = (TYPE = JSON)``)
and a view flattens them with hard casts::

    CREATE VIEW v_postings AS
    SELECT payload:job_id::string AS job_id, payload:salary::number AS salary, ...

One ATS starts sending ``"salary": {"min": 9000, "max": 12000, "currency": "BRL"}`` and renames
``location`` to ``location_name``.  ``::number`` on an object raises "Failed to cast variant
value {...} to FIXED": every query on the view fails, not only the drifted rows.  The missing
``location`` silently becomes NULL.

The fix: tolerant extraction (``TRY_CAST``, ``COALESCE`` over known aliases, ``IS_OBJECT`` branch
for the new shape), a contract check that routes non-conforming rows to a quarantine table with
the reason, and an alert when the quarantine share crosses a threshold.  The view never breaks,
bad rows are kept, someone is told.
"""

from __future__ import annotations

import json


class CastError(Exception):
    """Snowflake: 100071 (22000): Failed to cast variant value ... to FIXED."""


REQUIRED = ("job_id", "source", "title")
LOCATION_ALIASES = ("location", "location_name", "city")


def _strict_number(v):
    if v is None:
        return None
    if isinstance(v, bool) or not isinstance(v, (int, float, str)):
        raise CastError(f"Failed to cast variant value {json.dumps(v)} to FIXED")
    try:
        return float(v)
    except ValueError as e:
        raise CastError(f"Numeric value '{v}' is not recognized") from e


def flatten_strict(payload: dict) -> dict:
    """The bug: ``payload:salary::number`` and a fixed column name list."""
    return {"job_id": str(payload["job_id"]), "source": payload.get("source"),
            "title": payload.get("title"), "location": payload.get("location"),
            "salary": _strict_number(payload.get("salary"))}


def try_number(v):
    """``TRY_CAST(x AS NUMBER)``: NULL instead of an error."""
    try:
        return None if v is None or isinstance(v, bool) else float(v)
    except (TypeError, ValueError):
        return None


def flatten_tolerant(payload: dict) -> tuple[dict, list[str]]:
    """The fix: returns ``(row, problems)``.  Known drift is absorbed, unknown drift is reported."""
    problems = [f"missing {k}" for k in REQUIRED if payload.get(k) in (None, "")]
    sal = payload.get("salary")
    if isinstance(sal, dict):  # new shape: IFF(IS_OBJECT(payload:salary), payload:salary:max, ...)
        salary_min, salary_max = try_number(sal.get("min")), try_number(sal.get("max"))
        currency = sal.get("currency")
    else:
        salary_min = salary_max = try_number(sal)
        currency = payload.get("currency")
        if sal not in (None, "") and salary_max is None:
            problems.append(f"salary not numeric: {sal!r}")
    location = next((payload[k] for k in LOCATION_ALIASES if payload.get(k)), None)
    known = set(REQUIRED) | set(LOCATION_ALIASES) | {"salary", "currency", "workplace", "posted_at"}
    row = {"job_id": None if payload.get("job_id") is None else str(payload["job_id"]),
           "source": payload.get("source"), "title": payload.get("title"), "location": location,
           "salary_min": salary_min, "salary_max": salary_max, "currency": currency,
           "unknown_keys": sorted(set(payload) - known)}
    return row, problems


def build_view(payloads: list[dict], strict: bool) -> list[dict]:
    """``SELECT * FROM v_postings``: strict raises on the first bad row (the whole query fails)."""
    if strict:
        return [flatten_strict(p) for p in payloads]
    return [row for row, problems in map(flatten_tolerant, payloads) if not problems]


def split_quarantine(payloads: list[dict]) -> tuple[list[dict], list[dict]]:
    """Good rows to the view, the rest to ``raw_postings_quarantine`` with the raw payload + reason."""
    good, bad = [], []
    for p in payloads:
        row, problems = flatten_tolerant(p)
        if problems:
            bad.append({"payload": json.dumps(p, sort_keys=True), "reasons": problems})
        else:
            good.append(row)
    return good, bad


def drift_alert(total: int, quarantined: int, new_keys: set[str], max_share: float = 0.01) -> list[str]:
    """What the DQ task posts to the channel.  Empty list = quiet."""
    alerts = []
    if total and quarantined / total > max_share:
        alerts.append(f"quarantine {quarantined}/{total} ({quarantined / total:.1%}) > {max_share:.0%}")
    if new_keys:
        alerts.append(f"new payload keys: {', '.join(sorted(new_keys))}")
    return alerts


def sample_payloads() -> list[dict]:
    """Day 1 conforms; day 2 the 'lever' source changes salary shape and renames location."""
    old = [{"job_id": i, "source": "gupy", "title": "Data Engineer", "location": "Sao Paulo",
            "salary": 12000 + i, "workplace": "remote"} for i in range(1, 9)]
    drifted = [{"job_id": 100 + i, "source": "lever", "title": "Analytics Engineer",
                "location_name": "Belo Horizonte",
                "salary": {"min": 9000, "max": 12000 + i, "currency": "BRL"}} for i in range(3)]
    broken = [{"job_id": 200, "source": "workday", "title": "", "salary": "a combinar"}]
    return old + drifted + broken
