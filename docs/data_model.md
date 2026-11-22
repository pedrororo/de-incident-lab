# Jobs data model (ER)

DDL: [`models/jobs_model.sql`](../models/jobs_model.sql) (SQLite dialect, loaded by
`incident_lab.modeling.star` in the tests). Incidents 15-19 break this model on purpose.

```mermaid
erDiagram
    dim_source ||--o{ job_posting : "publishes"
    dim_company ||--o{ job_posting : "hires via"
    job_posting ||--|{ job_snapshot : "versions (SCD2)"
    job_posting ||--o{ job_skill : "requires"
    dim_skill ||--o{ job_skill : "is required by"

    dim_source {
        text source_sk PK "md5(source_name)"
        text source_name UK "gupy, greenhouse, linkedin..."
    }
    dim_company {
        text company_sk PK
        text company_name UK "normalised"
    }
    job_posting {
        text job_sk PK "md5(source, job_id)"
        text job_id "ATS natural key, unique only per source"
        text source_sk FK
        text company_sk FK
        text posted_at "UTC ISO-8601"
        text first_seen_at
    }
    job_snapshot {
        text job_sk PK, FK
        text valid_from PK "half-open [valid_from, valid_to)"
        text valid_to "NULL = current"
        int is_current "exactly one per job_sk"
        text title
        text location
        text workplace
        text salary
    }
    dim_skill {
        text skill_sk PK
        text skill_name UK "canonical, lower-case"
    }
    job_skill {
        text job_sk PK, FK
        text skill_sk PK, FK
    }
```

## Grain (declare it before writing SQL)

| Table | Grain | Key | Incident that breaks it |
|---|---|---|---|
| `dim_source` | one row per source | `source_sk` | - |
| `dim_company` | one row per normalised company | `company_sk` | - |
| `job_posting` | one row per posting **per source** | `job_sk`, unique `(source_sk, job_id)` | 16 |
| `job_snapshot` | one row per posting per version | `(job_sk, valid_from)` | 17 |
| `dim_skill` | one row per canonical skill | `skill_sk`, unique `skill_name` | 19 |
| `job_skill` | one row per (posting, skill) | `(job_sk, skill_sk)` | 15 (fan-out) |
| OBT `jobs_daily_snapshot` (gold) | one row per posting per day seen | `(job_sk, seen_date)` | 18 |

## Star schema vs OBT (incident 18)

* **Star**: facts at a declared grain + conformed dimensions. Flexible, joins explicit, little
  duplication. Best as the source of truth and for ad-hoc analysis.
* **OBT**: pre-joined wide table for one use-case (a dashboard). Fast and simple for BI, but the
  grain is easy to misread and attributes are duplicated. Build it *from* the star, name it by its
  grain, and define metrics once (`COUNT(DISTINCT job_sk)`).
* **3NF/normalised**: right for the OLTP side (the ATS); over-normalising the analytical layer into
  snowflakes costs joins without adding meaning.

## Tests that guard the model (`tests/test_modeling.py`)

* no FK violations (`PRAGMA foreign_key_check`), orphan bridge rows rejected;
* uniqueness of every declared grain (parametrised);
* exactly one current snapshot per posting, no SCD2 gaps/overlaps;
* natural-key collisions across sources; 1NF on skill names.

Mapping to dbt: `unique` / `not_null` / `relationships` tests, `dbt_utils.generate_surrogate_key`,
`dbt snapshot` (check strategy) for `job_snapshot`.
