# 05 - Solution: Partition-key skew and broken ordering

## 1. Detect

Per-partition lag/size dashboard (skew) and an ordering/version check in the sink.

## 2. Diagnose

`kafka-get-offsets.sh` per partition; compute `partition_for('linkedin', 6)`; show that null keys spread a posting's events across partitions.

## 3. Fix

Order is only needed **per posting**, so key by `job_id` (or `source:job_id`): load spreads evenly
and per-posting order is preserved. Keep the sink version-aware (`seq`) anyway. If the business truly
needs per-source order, keep the key and scale the hot consumer vertically / split the topic per source.
Set `partitioner=murmur2_random` in Python producers so they agree with Java producers. Adding
partitions to a keyed topic re-maps keys: plan it as a migration.

## 4. Validate

Re-produce with the fixed key: skew ratio ~1.0, zero ordering violations.

## 5. Prevent

Skew check on new topics (`partition_load` on a sample of keys), sink version checks, partitioner config in a shared producer library.

## 6. Communicate (postmortem summary)

Impact: stale postings shown for X h. Root cause: hot key mitigated with null key, which broke per-key ordering. Fix: key by posting id. Follow-ups: ADR on keys, partitioner standard.
