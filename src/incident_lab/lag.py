"""Incident 02: consumer lag and rebalance storms.

If one poll batch takes longer than ``max.poll.interval.ms`` the member is kicked from
the group, its partitions are reassigned (rebalance), uncommitted work is redone, and
if *every* batch is too slow the group rebalances forever while lag only grows.
"""

from __future__ import annotations

from dataclasses import dataclass


def partition_lag(end_offsets: dict[int, int], committed: dict[int, int | None]) -> dict[int, int]:
    """Lag per partition = log-end offset - committed offset (no commit => full log)."""
    return {p: end - (committed.get(p) or 0) for p, end in end_offsets.items()}


@dataclass
class PollBudget:
    batch_ms: float
    max_poll_interval_ms: int
    headroom: float

    @property
    def safe(self) -> bool:
        return self.headroom >= 2.0  # want at least 2x headroom for GC pauses / slow sinks


def poll_budget(per_record_ms: float, max_poll_records: int, max_poll_interval_ms: int) -> PollBudget:
    batch = per_record_ms * max_poll_records
    return PollBudget(batch, max_poll_interval_ms, max_poll_interval_ms / batch if batch else
                      float("inf"))


def recommend_max_poll_records(per_record_ms: float, max_poll_interval_ms: int,
                               headroom: float = 2.0) -> int:
    return max(1, int(max_poll_interval_ms / (per_record_ms * headroom)))


def time_to_drain(lag: int, consume_rate: float, produce_rate: float) -> float | None:
    """Seconds until lag reaches 0, or None if the consumer can never catch up."""
    net = consume_rate - produce_rate
    return lag / net if net > 0 else None
