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
Create the silver table schema in prod first (idempotent schema notebook), then deploy with `nw-pipeline`. Deploy only the items that changed; deploying the semantic model again returns its source to dev.

### Post-deployment checklist (decision 008)
1. **Control tables:** run `sql/06_seed_source_config.sql` in the target `wh_gold` once (source list and starting watermarks). Check `SELECT COUNT(*) FROM ctl.source_config` is 9 and `ctl.watermark` has 8 rows.
2. **Semantic model:** repoint the model to the target `wh_gold` with semantic link labs, then refresh. Check with a DAX `COUNTROWS` query.
3. **Code:** confirm no workspace or lakehouse id is written in a notebook (decision 007). Run `nb_generate_data` in the target and check the printed path starts with the target workspace id.
4. **Schedule:** open Schedule on `pl_bronze_ingest` and confirm the daily run and time.
5. **Pipeline connections:** open Edit JSON code and search for the dev workspace id `82b494dc`; re-select the warehouse and the Silver SQL endpoint in the activities that show it. Details in `docs/troubleshooting.md`.
6. **Run once by hand** and read the result inside the target workspace: `ctl.run_log`, `ctl.gold_reconciliation`, and the semantic model.

See `docs/troubleshooting.md` for the issues found and resolved during the first promotion.

## Operating notes
No mailbox on the trial, so alerts are Fail messages in Monitor. Event trigger was proven once and removed.
