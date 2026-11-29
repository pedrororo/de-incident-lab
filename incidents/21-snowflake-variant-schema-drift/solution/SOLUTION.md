# 21 - Solution: VARIANT/JSON schema drift breaks a flattened view

## 1. Detect

The BI tool's query errors (`100071 Failed to cast variant value`), and - better - a DQ task over
`raw_postings` that alerts on new keys (`LATERAL FLATTEN`) and on the share of rows failing the contract.

## 2. Diagnose

Find the rows the cast chokes on: `SELECT payload:source, TYPEOF(payload:salary), COUNT(*) FROM
raw_postings WHERE TRY_TO_NUMBER(payload:salary::string) IS NULL AND payload:salary IS NOT NULL GROUP BY 1, 2`
-> one source, `OBJECT` instead of `INTEGER`, starting Monday. `FLATTEN` shows `location_name` is new.

## 3. Fix

- Tolerant extraction in the view: `IFF(IS_OBJECT(payload:salary), payload:salary:max::number,
  TRY_TO_NUMBER(payload:salary::string))`, `COALESCE(payload:location, payload:location_name)`.
- An explicit contract (`breaks_contract` flag): rows that fail it go to `raw_postings_quarantine`
  with the raw payload and the reason; the view serves the rest.
- An alert when quarantine share > 1% or unknown keys appear, routed to the source owner.
Trade-off: tolerant parsing keeps dashboards up but can hide drift - that is why it is paired with the
quarantine count and the alert. Full SQL: `warehouse/snowflake/21_variant_drift.sql`;
locally `snowflake/variant.py`.

## 4. Validate

`make reset-21 && make sf-report`: 11 rows served, 1 quarantined, alert raised for the quarantine share.
`make sf-duckdb` shows both salary shapes read and the bad row in the quarantine.

## 5. Prevent

`tests/test_warehouse.py::test_21_*`; contract tests per source (dbt `accepted_values`/custom tests on
the extracted columns); schema registry or JSON-schema validation at ingestion where the producer is yours.

## 6. Communicate (postmortem summary)

Impact: every dashboard on `v_postings` failed for N hours. Root cause: hard casts on a `VARIANT`
column, one source changed the salary shape. Fix: tolerant extraction + quarantine + drift alert.
Follow-ups: contract per source, owner notified of quarantined rows.
