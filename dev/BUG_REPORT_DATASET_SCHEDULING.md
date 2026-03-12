# Dataset-Triggered DAG Fires Without All Dependencies Met

**Affected versions:** Airflow 2.9.x, 2.10.x, 2.11.x  
**Component:** `airflow/datasets/manager.py`, `airflow/jobs/scheduler_job_runner.py`  
**Fix branch:** `fix_datasets_for_2.10.4`

---

## Related Issues

| # | Title | Version | Status | Relevance |
|---|-------|---------|--------|-----------|
| [#56541](https://github.com/apache/airflow/issues/56541) | DAG Run triggered ignoring one missing dataset event | 2.10.4 | Closed → #56750 | **Primary — exact symptom** |
| [#41101](https://github.com/apache/airflow/issues/41101) | DAG triggering without all Datasets being triggered | 2.9.2 | Closed (Can't Reproduce) | **Same bug, earlier version** |
| [#35870](https://github.com/apache/airflow/issues/35870) | Simultaneous tasks completion causing missing dataset triggered dag runs | 2.7.3 | Closed → #56750 | **Original race condition report** |
| [#56750](https://github.com/apache/airflow/issues/56750) | Grouped Issue: Asset Scheduling behavior changes based on DAG performance settings | 3.x | **Open** | Upstream tracking issue |
| [#54659](https://github.com/apache/airflow/issues/54659) | Asset-triggered DAGs miss events from concurrently completing dynamic mapped tasks | 3.0 | Open | Same root cause, mapped tasks |
| [#47398](https://github.com/apache/airflow/issues/47398) | Dataset events don't trigger downstream DAG | 2.10.5 | Closed → #56750 | Related — events silently dropped |
| [#53896](https://github.com/apache/airflow/issues/53896) | Conditional Dataset updates grouped instead of creating distinct DAG Runs | 2.10.5 | **Open** | Related — grouping side effect |
| [#50890](https://github.com/apache/airflow/issues/50890) | Dataset Aware scheduling ignores catchup, surprising behaviour when DAG is deactivated | 2.10.x | **Open** | Partially related |

---

## Issue Deep-Dives

### #56541 — DAG Run triggered ignoring one missing dataset event *(2.10.4)*

The primary report that triggered this investigation. The reporter ran a DAG with **16 dataset
dependencies** (AND semantics — all 16 must fire). The DAG worked correctly for several days, then
on one occasion ran with only **15 of 16 events** visible in `triggering_dataset_events`. The 16th
dataset had not fired, yet the DAG was scheduled anyway.

The reporter noted it was intermittent and not reproducible on demand. The Airflow maintainer
(`@Lee-W`) closed it pointing to #56750 without identifying the root cause. No fix was applied to
2.10.x.

This is a precise description of the stale `DatasetDagRunQueue` race: the readiness check is
presence-based (the 16th DDRQ row existed from a previous cycle), but the event query uses a
timestamp window that excluded the old event. The DAG fired; the event was missing.

---

### #41101 — DAG triggering without all Datasets being triggered *(2.9.2, AWS MWAA)*

Reported three months before #56541 and showing the same symptom at larger scale. The user operated
**over 600 dataset-triggered DAGs** on AWS MWAA, with **40–50 DAGs failing nightly** — and
critically, not always the same DAGs or datasets. This fingerprint (intermittent, different DAGs
each time, high throughput) is exactly what the stale-DDRQ timing race produces.

The issue was closed as "Can't Reproduce" after the reporter was unable to supply scheduler debug
logs (MWAA does not expose DEBUG-level logging). The maintainer asked for correlated logs, the
reporter could not provide them, and the stale bot closed it. The root cause was never identified.

This is strong corroborating evidence that the bug existed from at least **Airflow 2.9.2** and was
affecting production deployments at scale.

---

### #35870 — Simultaneous tasks completion causing missing dataset triggered dag runs *(2.7.3)*

The earliest known report of the underlying race condition. The reporter observed that when a DAG
has two tasks that both produce the same dataset outlet and both complete at approximately the same
time, one of the expected downstream DAG runs would be silently lost.

A community member (`@boushphong`) opened draft **PR #36032** proposing a fix: remove the composite
primary key from `DatasetDagRunQueue` and replace it with an auto-increment id, allowing multiple
rows per `(dataset_id, target_dag_id)` and creating one DAG run per row. The approach was
Postgres-only (it used `array_agg`) and required a schema migration. The PR was closed in January
2024, never merged.

In November 2025 `@uranusjr` closed the issue with:
> *"This is ultimately a side effect of #56750. The constraint will go away if we're to decide to
> allow repeated events to trigger more than one run."*

The maintainers acknowledged the problem but deferred it to a larger redesign. No backport was
provided for 2.x.

---

## Root Cause Analysis

### The Two Tables

The Airflow scheduler uses two tables in tandem to decide when a dataset-dependent DAG should run:

| Table | Purpose |
|-------|---------|
| `dataset_event` | One row per dataset production. Records `timestamp` of when the dataset was updated. |
| `dataset_dag_run_queue` (DDRQ) | One row per `(dataset_id, target_dag_id)` pair. Acts as a "pending signal" with a `created_at` timestamp. Composite primary key prevents duplicate rows. |

### The Scheduler Loop

Every scheduling cycle, `dags_needing_dagruns()` reads ALL DDRQ rows and evaluates whether each
consumer DAG is ready:

```
dags_needing_dagruns()
├── SELECT * FROM dataset_dag_run_queue          ← re-read every loop, no caching
├── Build statuses: { uri: True } for each DDRQ row present
├── Evaluate dataset_condition.evaluate(statuses) ← PRESENCE-BASED only
└── If ready: dataset_triggered_dag_info[dag_id] = (min_created_at, MAX_created_at)

_create_dag_runs_dataset_triggered()
├── exec_date = MAX(DDRQ.created_at)             ← used as UPPER bound for event query
├── SELECT DatasetEvent WHERE:
│     timestamp <= exec_date                     ← upper bound
│     AND timestamp > previous_run.execution_date ← lower bound
├── CREATE DagRun with execution_date = exec_date
├── dag_run.consumed_dataset_events = [events found above]
└── DELETE FROM dataset_dag_run_queue WHERE target_dag_id = dag_id  ← nuclear delete
```

The readiness check uses **presence** (does a DDRQ row exist?).  
The event collection uses **timestamps** (is the event inside the window?).  
These two are decoupled — and that gap is where the bug lives.

---

### The Race Condition

The bug requires two conditions to coincide:

1. A DDRQ entry for dataset A survives from a **previous cycle** with a stale `created_at`.
2. When new events arrive, `ON CONFLICT DO NOTHING` (Postgres) or `session.merge()` without an
   explicit `created_at` (other databases) **silently leaves the stale timestamp unchanged**.

The broken write path in `DatasetManager._queue_dagruns()`:

```python
# Postgres path — BEFORE FIX
values = [{"target_dag_id": dag.dag_id} for dag in dags_to_queue]   # no created_at
stmt = insert(DatasetDagRunQueue).values(dataset_id=dataset_id).on_conflict_do_nothing()
session.execute(stmt, values)

# Non-Postgres path — BEFORE FIX
item = DatasetDagRunQueue(target_dag_id=dag.dag_id, dataset_id=dataset_id)  # no created_at
session.merge(item)  # merge without explicit created_at does not update existing row
```

### Step-by-step Failure Timeline

Consider a consumer DAG `C` that depends on **Dataset A AND Dataset B**. `T_prev` is the
`execution_date` of the most recent completed run of `C`.

```
T_stale = T_prev − 30min

T_stale  Task fires, produces Dataset A.
         → INSERT DDRQ(A, C, created_at=T_stale)  ← row created
         → INSERT dataset_event(A, timestamp=T_stale)

         Scheduler loop: B not in DDRQ → DAG C not ready. No run created. DDRQ untouched.

T_prev   Previous run of C completed at this execution_date.
         The stale DDRQ row for A was NOT cleared (the nuclear delete only fires on a
         successful trigger, which never happened because B was missing).

T_new    Task fires AGAIN, produces Dataset A.
         ↓
         ON CONFLICT DO NOTHING → DDRQ(A, C) stays at created_at=T_stale  ← BUG
         INSERT dataset_event(A, timestamp=T_new)  ← new event written, but DDRQ not updated

T_fresh  Task fires, produces Dataset B.
         → INSERT DDRQ(B, C, created_at=T_fresh)  ← fresh row

         Scheduler loop:
           DDRQ: [(A, C, T_stale), (B, C, T_fresh)]
           statuses = {A: True, B: True}
           DatasetAll(A, B).evaluate() = True  ← DAG C is READY
           exec_date = MAX(T_stale, T_fresh) = T_fresh
           lower_bound = T_prev

           Query: dataset_event WHERE timestamp <= T_fresh
                                  AND timestamp > T_prev

           A's new event (T_new) is at T_new > T_fresh (it arrived after exec_date) → EXCLUDED
           A's old event (T_stale) is at T_stale < T_prev → EXCLUDED
           B's event (T_fresh) → INCLUDED ✓

           DagRun C created. consumed_dataset_events = [B only]  ← missing A
           DELETE all DDRQ WHERE target_dag_id = C               ← nuclear delete
```

Visualised as a sequence:

```
Timeline ────────────────────────────────────────────────────────────────────▶

T_stale          T_prev          T_new                T_fresh      Scheduler
   │                │               │                    │              │
   ├─ A fires       │               ├─ A fires again     ├─ B fires     │
   ├─ DDRQ(A,C)     │               │  ON CONFLICT       ├─ DDRQ(B,C)  │
   │  created_at    │               │  DO NOTHING        │  created_at  │
   │  = T_stale     │               │  ← STALE KEPT      │  = T_fresh   │
   │                │               │                    │              │
   │           prev run             │                    │              ├─ ready!
   │           exec_date            │                    │              │  exec_date = T_fresh
   │                │               │                    │              │
   │                │               │                    │              ├─ event window:
   │                │               │                    │              │  (T_prev, T_fresh]
   │                │               │                    │              │
   ◄───── excluded ─┤               ├──────── excluded ──►              │
     T_stale < T_prev           T_new > T_fresh                         │
                                                                        ├─ only B found
                                                                        ├─ DAG FIRES ✗
                                                                        └─ A missing!
```

**The DAG is ready** (presence check passes — both DDRQ rows exist).  
**Dataset A is missing** (timestamp check fails — both of A's events fall outside the window).  
The run fires with only B in `triggering_dataset_events`.

---

## Why It Happened Rarely

The race requires a very specific sequence that is uncommon but not impossible in a
high-throughput environment:

1. A DDRQ entry for dataset A survives across scheduler cycles (i.e., some earlier cycle wrote the
   row but the DAG was not yet ready because other datasets were missing — the nuclear delete did
   not fire).
2. Enough time passes between that stale write and the next successful trigger that
   `previous_run.execution_date` advances past the old event's timestamp.
3. All other required datasets arrive fresh in the same cycle, making the DAG appear ready.

In a system with thousands of tasks, fast retries, and a scheduler polling every few seconds, this
confluence of timing happens once or twice per day across a large enough fleet — exactly matching
the reports in #41101 (40–50 DAGs nightly out of 600+) and #56541 (once after several days of
correct operation).

---

## The Fix

Three changes were applied, in order of importance.

### Change 1 — DDRQ timestamp is always updated on conflict (`manager.py`)

**Non-Postgres path** (SQLite, MySQL): pass `created_at=timezone.utcnow()` explicitly so that
`session.merge()` carries a fresh value and overwrites the stale one.

```python
# BEFORE
item = DatasetDagRunQueue(target_dag_id=dag.dag_id, dataset_id=dataset_id)
session.merge(item)

# AFTER
item = DatasetDagRunQueue(
    target_dag_id=dag.dag_id,
    dataset_id=dataset_id,
    created_at=timezone.utcnow(),   # explicit → merge() updates the existing row
)
session.merge(item)
```

**Postgres path**: replace `ON CONFLICT DO NOTHING` with `ON CONFLICT DO UPDATE`, adding a `WHERE`
guard so that a slower transaction cannot overwrite a newer timestamp backwards.

```python
# BEFORE
values = [{"target_dag_id": dag.dag_id} for dag in dags_to_queue]
stmt = insert(DatasetDagRunQueue).values(dataset_id=dataset_id).on_conflict_do_nothing()
session.execute(stmt, values)

# AFTER
values = [{"target_dag_id": dag.dag_id, "created_at": timezone.utcnow()} for dag in dags_to_queue]
stmt = insert(DatasetDagRunQueue).values(dataset_id=dataset_id)
stmt = stmt.on_conflict_do_update(
    index_elements=["dataset_id", "target_dag_id"],
    set_={"created_at": stmt.excluded.created_at},
    where=(DatasetDagRunQueue.created_at < stmt.excluded.created_at),  # only advance forward
)
session.execute(stmt, values)
```

**Effect:** Every new dataset event now bumps the DDRQ `created_at` to the current time. The
scheduler's `exec_date = MAX(created_at)` will always be ≥ the freshest event timestamp, so the
event window `(previous_run.execution_date, exec_date]` is wide enough to capture it.

### Change 2 — Scoped DELETE instead of nuclear DELETE (`scheduler_job_runner.py`)

The original DELETE wiped all DDRQ rows for the DAG after a run was created:

```python
# BEFORE — nuclear: deletes every DDRQ row, including ones that arrived after exec_date
session.execute(
    delete(DatasetDagRunQueue).where(DatasetDagRunQueue.target_dag_id == dag_run.dag_id)
)
```

If a new dataset event arrived *during* the scheduler's processing window (after `exec_date` was
computed but before the transaction committed), its DDRQ row would be deleted. That event would
never trigger a future run — it was permanently lost.

```python
# AFTER — scoped: only deletes rows that were actually used for this run
session.execute(
    delete(DatasetDagRunQueue).where(
        DatasetDagRunQueue.target_dag_id == dag.dag_id,
        DatasetDagRunQueue.created_at <= exec_date,     # preserve anything newer
    )
)
```

Any DDRQ row with `created_at > exec_date` survives to trigger the next scheduling cycle.

### Change 3 — Guard against phantom DAG runs (`scheduler_job_runner.py`)

If the event query returns zero rows (due to a residual timing race or any other reason), the
original code would still create a DAG run — with an empty `consumed_dataset_events` list and no
meaningful work to do. The fix wraps `create_dagrun()` in a guard:

```python
# BEFORE — always creates a run, even with no events
dag_run = dag.create_dagrun(...)
dag_run.consumed_dataset_events.extend(dataset_events)

# AFTER — only creates a run if there are events to consume
if dataset_events:
    dag_run = dag.create_dagrun(...)
    dag_run.consumed_dataset_events.extend(dataset_events)
# The scoped DELETE always runs regardless, to clean up the used DDRQ rows
```

---

## Corrected Flow

With all three fixes applied:

```
T_stale          T_prev          T_new                T_fresh      Scheduler
   │                │               │                    │              │
   ├─ A fires       │               ├─ A fires again     ├─ B fires     │
   ├─ DDRQ(A,C)     │               │  ON CONFLICT       ├─ DDRQ(B,C)  │
   │  created_at    │               │  DO UPDATE         │  created_at  │
   │  = T_stale     │               │  created_at=T_new  │  = T_fresh   │
   │                │               │  ← UPDATED ✓       │              │
   │           prev run             │                    │              │
   │           exec_date            │                    │              ├─ ready!
   │                                │                    │              │  exec_date
   │                                │                    │              │  = MAX(T_new, T_fresh)
   │                                │                    │              │  = T_new (or T_fresh)
   │                                │                    │              │
   │                                │                    │              ├─ event window:
   │                                │                    │              │  (T_prev, T_new]
   │                                │                    │              │
   │                                ├─── included ───────►              │
   │                                     T_new ≤ T_new                  │
   │                                                     ├── included ──►
   │                                                         T_fresh ≤ T_new
   │                                                                    │
   │                                                                    ├─ both found
   │                                                                    ├─ DAG FIRES ✓
   │                                                                    └─ A and B present
```

---

## Files Changed

| File | Change |
|------|--------|
| `airflow/datasets/manager.py` | `ON CONFLICT DO NOTHING` → `ON CONFLICT DO UPDATE` with forward-only `WHERE` guard (Postgres); explicit `created_at=utcnow()` on merge (others) |
| `airflow/jobs/scheduler_job_runner.py` | `if dataset_events:` guard before `create_dagrun`; scoped `DELETE WHERE created_at <= exec_date` |
| `tests/datasets/test_manager.py` | Added `test_slow_path_queue_dagruns_updates_timestamp`, `test_postgres_queue_dagruns_updates_timestamp`, `test_postgres_queue_dagruns_where_guard_prevents_backwards_drift` |
| `reproduce_bug_56541.py` | End-to-end reproduction and validation script covering all three changes |

No schema migrations required. The fix is a targeted behavioral change to two existing methods.
