"""Incident 03: poison-pill messages.

A naive consumer that raises on a bad message never commits past it, restarts, reads
the same offset again and crash-loops forever (consumer lag grows, nothing is processed).
The fix: catch per-message errors, route to a dead-letter queue with context, commit, move on.
"""

from __future__ import annotations

import base64
from collections.abc import Callable
from dataclasses import dataclass, field

from .events import PoisonPill, decode


@dataclass
class BatchResult:
    processed: list[dict] = field(default_factory=list)
    dlq: list[dict] = field(default_factory=list)
    committed_offset: int = 0


def naive_consume(messages: list[bytes | None], max_restarts: int = 5) -> tuple[int, int]:
    """Return (restarts, committed_offset) of a consumer that crashes on bad input."""
    committed = 0
    restarts = 0
    while restarts <= max_restarts:
        try:
            for offset in range(committed, len(messages)):
                decode(messages[offset])
                committed = offset + 1
            return restarts, committed
        except PoisonPill:
            restarts += 1
    return restarts, committed


def consume_with_dlq(
    messages: list[bytes | None],
    handler: Callable[[dict], None] | None = None,
    max_dlq_ratio: float = 0.05,
) -> BatchResult:
    """Decode + handle each message; failures go to the DLQ instead of killing the loop.

    ``max_dlq_ratio`` is the circuit breaker: if *most* messages fail it is not a poison
    pill but a systemic break (bad deploy, schema change) and we must stop and page.
    """
    result = BatchResult()
    for offset, raw in enumerate(messages):
        try:
            event = decode(raw)
            if handler:
                handler(event)
            result.processed.append(event)
        except Exception as exc:  # noqa: BLE001 - every failure must be captured
            result.dlq.append(
                {
                    "offset": offset,
                    "error": f"{type(exc).__name__}: {exc}",
                    "raw_b64": base64.b64encode(raw or b"").decode(),
                }
            )
        result.committed_offset = offset + 1
    if messages and len(result.dlq) / len(messages) > max_dlq_ratio:
        raise RuntimeError(
            f"DLQ ratio {len(result.dlq)}/{len(messages)} above {max_dlq_ratio:.0%}: "
            "systemic failure, stop the consumer and page"
        )
    return result
