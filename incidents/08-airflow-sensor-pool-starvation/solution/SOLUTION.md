# 08 - Solution: Sensor deadlock / pool starvation

## 1. Detect

'Tasks queued for > N minutes' alert; pool occupancy dashboard; sensor running time.

## 2. Diagnose

Pools page shows only sensors holding slots; exports log 'no open slots'. Reproduce with `pools.simulate_pool`.

## 3. Fix

`mode="reschedule"` (`dags/jobs_sensor_pool.py` when the flag is off) - or deferrable sensors with a
triggerer - plus an explicit `timeout`. Better architecture: trigger the consumer DAG from the producer
via Datasets/Assets so nothing has to wait.

## 4. Validate

`make reset-08`, retrigger in the same order: exports run, sensors succeed.

## 5. Prevent

DAG lint: sensors must be reschedule/deferrable and have a timeout; separate pools for waiting vs working tasks.

## 6. Communicate (postmortem summary)

Impact: partner data late by H hours. Root cause: poke sensors held all pool slots needed by their own upstream. Fix: reschedule mode + timeouts. Follow-ups: datasets instead of sensors.
