# 04 - Solution: Schema drift: salary changes type, a new field appears

## 1. Detect

Consumer error rate / DLQ spike right after a producer deploy; NULL-rate check on `salary` in silver.

## 2. Diagnose

Diff a failing payload against the contract (`schema.classify_drift`); confirm `schema_version` = 2 and that the change is a type change.

## 3. Fix

Versioned envelope + an **upcaster** at the edge (`schema.py::upcast`): v1 free-text salary is
parsed into the v2 object, v2 is validated, unknown versions go to the DLQ. Silver stores the
canonical columns (`salary_min`, `salary_max`). Agree on compatibility rules with the producer team
(Schema Registry BACKWARD mode, or contract tests in their CI).

## 4. Validate

`make reset-04 && make replay && make consume` processes 100% (the idempotent sink makes the replay safe - #01 pays off); silver salary NULL-rate back to baseline.

## 5. Prevent

Contract test shared with the producer repo; compatibility check in CI; NULL-rate and type DQ checks; schema changes announced via ADR.

## 6. Communicate (postmortem summary)

Impact: 30% of postings rejected for X h; salary missing in silver. Root cause: unannounced breaking change. Fix: upcaster + versioned contract. Follow-ups: registry/compat check, producer contract test.
