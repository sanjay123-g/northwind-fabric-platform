# Runbook: pl_bronze_ingest

## What it does
Daily at 03:00 Pacific: Lookup sources, ForEach Bronze ingest, `nb_silver_load`, refresh SQL endpoint, `load_gold`, refresh semantic model. Loads are watermark-driven, so a rerun is safe.

## Parameters
- `env` (default `dev`) and `run_date` (default empty = today). Labels only; they do not select data.

## When a run fails
1. Open Monitor, find the run, open the activity that failed. A `fail_*` box carries step, env, run_date and run_id in its message.
2. Check the step: ingest (source config in `ctl.source_config`, landing files), silver (`slv_dq_results`, quarantine counts), gold (`ctl.run_log`, `ctl.gold_reconciliation`).
3. Fix the cause, then rerun the whole pipeline. Watermarks mean already-loaded rows are not read twice.

## Checks after a good run
- `SELECT run_id, check_name, value FROM ctl.gold_reconciliation ORDER BY run_ts DESC, check_name;`
- Silver: rows in = valid + quarantined for each source.

## Promotion to prod
Create the silver table schema in prod first (idempotent schema notebook), deploy with `nw-pipeline`, check items inside nw-prod, then run the pipeline there to load data.

## Known gaps
No mailbox on the trial, so alerts are Fail messages in Monitor. Event trigger was proven once and removed.
