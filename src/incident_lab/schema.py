"""Incident 04: schema drift / schema evolution.

v1 contract: salary is a free-text string.  A producer team ships v2 where ``salary``
becomes an object {min, max, currency, period} and a new ``seniority`` field appears.
New optional fields are a *backward-compatible* change; a type change is *breaking*.
Fix pattern: a contract check in CI + an upcaster that reads both versions.
"""

from __future__ import annotations

NUMBER = (int, float)

CONTRACT_V1: dict[str, tuple[tuple[type, ...], bool]] = {
    # field: (allowed types, required)
    "job_id": ((str,), True),
    "company": ((str,), True),
    "title": ((str,), True),
    "location": ((str,), False),
    "workplace": ((str,), False),
    "posted_at": ((str,), True),
    "first_seen_at": ((str,), True),
    "last_seen_at": ((str,), True),
    "source": ((str,), True),
    "salary": ((str, type(None)), False),
    "skills": ((list,), False),
}


def classify_drift(payload: dict, contract=CONTRACT_V1) -> dict[str, list[str]]:
    drift: dict[str, list[str]] = {"missing": [], "type_changes": [], "new_fields": []}
    for name, (types, required) in contract.items():
        if name not in payload:
            if required:
                drift["missing"].append(name)
        elif not isinstance(payload[name], types):
            drift["type_changes"].append(f"{name}:{type(payload[name]).__name__}")
    drift["new_fields"] = sorted(set(payload) - set(contract))
    return drift


def is_breaking(drift: dict[str, list[str]]) -> bool:
    return bool(drift["missing"] or drift["type_changes"])


def to_v2_salary(salary: str | None) -> dict | None:
    """Parse the v1 free-text salary ("R$ 8.000 - R$ 12.000 / mês") into the v2 object."""
    if not salary:
        return None
    digits = [int(p.replace(".", "")) for p in salary.replace("R$", "").split() if
              p.replace(".", "").isdigit()]
    if not digits:
        return None
    return {"min": min(digits), "max": max(digits), "currency": "BRL", "period": "month"}


def upcast(event: dict) -> dict:
    """Normalize any supported version to the canonical (v2) shape; reject unknown ones."""
    version = event.get("schema_version", 1)
    payload = dict(event["payload"])
    if version == 1:
        payload["salary"] = to_v2_salary(payload.get("salary"))
        payload.setdefault("seniority", None)
    elif version == 2:
        sal = payload.get("salary")
        if sal is not None and not (isinstance(sal, dict) and isinstance(sal.get("min"), NUMBER)):
            raise ValueError(f"v2 salary must be an object with numeric min, got {sal!r}")
        payload.setdefault("seniority", None)
    else:
        raise ValueError(f"unsupported schema_version {version}")
    return {**event, "schema_version": 2, "payload": payload}
