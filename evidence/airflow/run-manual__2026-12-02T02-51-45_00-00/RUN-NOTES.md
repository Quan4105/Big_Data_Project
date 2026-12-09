# daily_batch owner run `manual__2026-12-02T02:51:45+00:00` (P11-T2, D-36)

Started by the owner (`tasks.py airflow-up`, `airflow-run`), recorded afterwards from the Airflow metadata with
`python scripts/airflow_demo.py collect --run-id manual__2026-12-02T02:51:45+00:00` (files in this folder: `timings.md`, `summary.json`, `task-logs/`).

- Result: **success**, 11 of 11 tasks green, 54 min 11 s (Airflow UI). Gold 489 s, train_als 1,629 s, quality_silver 465 s (the Silver gate re-reads the whole October Silver).
- Run ids made by the DAG: Gold `20261202T025145Z`, ALS `20261202T025146Z`; Silver was reused (run `20261130T070645Z`, gate PASS re-checked); Bronze skipped
  (`2019-Oct.csv: already landed (42,448,764 rows) - skipped (--skip-if-loaded)`).
- Published only into keyspace `ecommerce_airflow_demo` (candidates, product stats). Reviewer check after the run: `ecommerce` serving tables unchanged
  (9,838,950 / 115,879 / 32,083 / 692,480, `matches_p4_seed` true).
- Screenshots (taken by the owner): `evidence/airflow/grid_green_manual_02122026.png` (Grid view), `evidence/airflow/graph.png` (Graph view).
- Host free memory: the script guard of that run died with the trigger-output parsing bug (fixed afterwards, see the plan row); the reviewer watched by hand: minimum 1,282 MB.
  `summary.json` of this recording therefore has no memory samples (`host_free_memory_mb: null`), by design: it was collected after the fact.
- Per-task wall times above come from Airflow's `start_date` / `end_date`.
