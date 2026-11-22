"""Incident 08: sensor deadlock / pool starvation.

Sensors in ``mode="poke"`` hold a worker/pool slot for their whole wait.  If the sensors
are scheduled first and fill the pool, the upstream tasks that would *produce* what they
wait for can never get a slot: deadlock until sensor timeout (default 7 days!).
``mode="reschedule"`` (or deferrable sensors) release the slot between pokes.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class Task:
    name: str
    kind: str  # "sensor" or "producer"
    waits_for: str | None = None  # producer name a sensor waits on
    duration: int = 1  # ticks a producer needs once it has a slot


def simulate_pool(tasks: list[Task], slots: int, sensor_mode: str, max_ticks: int = 50) -> dict:
    """Tick simulation of one Airflow pool.  Returns {"done": [...], "deadlock": bool, ...}."""
    pending = list(tasks)  # queue order = scheduling order
    running: dict[str, int] = {}  # task -> remaining ticks (producers) / 0 for sensors
    done: list[str] = []
    for tick in range(max_ticks):
        # schedule into free slots in queue order
        for t in list(pending):
            if len(running) >= slots:
                break
            running[t.name] = t.duration if t.kind == "producer" else 0
            pending.remove(t)
        progressed = False
        by_name = {t.name: t for t in tasks}
        for name in list(running):
            t = by_name[name]
            if t.kind == "producer":
                running[name] -= 1
                if running[name] <= 0:
                    done.append(name)
                    del running[name]
                    progressed = True
            elif t.waits_for in done:
                done.append(name)
                del running[name]
                progressed = True
            elif sensor_mode == "reschedule":
                del running[name]  # poke failed: release slot, go back to the queue
                pending.append(t)
        if len(done) == len(tasks):
            return {"done": done, "deadlock": False, "ticks": tick + 1}
        sensors_only = running and all(by_name[n].kind == "sensor" for n in running)
        if not progressed and sensors_only and len(running) >= slots and pending:
            return {"done": done, "deadlock": True, "ticks": tick + 1, "holding": sorted(running)}
    return {"done": done, "deadlock": True, "ticks": max_ticks, "holding": sorted(running)}


def max_concurrent_sensors(slots: int, producers: int) -> int:
    """Guardrail rule of thumb: poke sensors must leave room for every producer to run."""
    return max(0, slots - producers)
