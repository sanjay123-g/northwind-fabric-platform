# Project journey: steps, considerations and decisions

A start-to-finish account of how the platform was built and why each choice was made. Details and evidence are in [case-study.md](case-study.md); the formal decision records are in [../decisions/](../decisions/).

## The problem and the requirements that drove everything
Leadership got three different revenue numbers because marketing, sales and finance used separate systems. The platform had to give one governed source of truth, refresh daily, restrict data by region, be observable and recoverable, and be documented ([requirements.md](requirements.md)). Every decision below ties back to one of these.

## Phase 0 to 2: foundations
- Wrote requirements, architecture and naming conventions before building anything, so later choices had something to be checked against.
- Two workspaces (`nw-dev`, `nw-prod`), connected to Git, joined by a deployment pipeline (finished in Phase 11).
- Source systems are simulated: a Fabric notebook generates synthetic data with deliberate mess (duplicates, nulls, invalid values, late events, one schema-drifted file) so the quality work in Silver is real.
- Decision: the landing zone is simulated. With a real source, Bronze would be fed by a shortcut or a copy activity.

## Phase 3: Bronze, metadata-driven ingestion
What: one pipeline (`pl_bronze_ingest`) reads `ctl.source_config`, loops over each source and routes by `ingest_method` (CSV, flat CSV, JSON, Parquet, notebook).
- **Warehouse vs lakehouse for control tables, and one watermark store.** Control state lives in the warehouse so there is one source of truth for watermarks.
- **Copy into Bronze, not shortcuts (decision 002).** Audit columns, watermark control and idempotent reruns need Bronze to own its data; a shortcut is only a pointer.
- **Copy activity plus notebook, not Copy job or one notebook (decision 003).** Keeps the watermark in a table we can query and reset; the notebook route handles schema drift and nested arrays.
- **Routing in metadata.** Moving a source between routes is one UPDATE, not a pipeline change.
- **Unknown method fails loudly.** The Default branch is a Fail activity, so bad metadata never skips a source silently.
- **Audit columns on every table:** `_batch_id` (pipeline run id) and `_ingested_at`.
- **Sequential ForEach.** Parallel notebook runs hit trial capacity (HTTP 430).
- Problems solved: partition columns missing (enable partition discovery), flat folder failing discovery (separate route), doubled paths, notebook parameters ignored (parameter cell not tagged), Spark capacity rejection.

## Phase 4: Silver, framework and incremental load
- **Data contracts in JSON** drive validation for all nine sources, so adding a rule is configuration, not code.
- **Cast and validate in Silver; Bronze stays raw** and replayable.
- **Quarantine instead of drop**, with a reason code per row. Every load reconciles: rows in = valid + quarantined.
- **Idempotent MERGE on the primary key.** Append would duplicate on retry, overwrite breaks on partial batches, delete-then-insert is not atomic.
- **SCD type 2 for accounts**, rebuilt from retained snapshots with window functions.
- **Silver in its own lakehouse** (`lh_silver`), for a clean access and lineage boundary; Bronze is read by OneLake path.
- **Incremental load with two watermarks:** landing to Bronze (`ctl.watermark`), and Bronze to Silver (`slv_watermark` on `_ingested_at`). Watermarks advance only after success.
- **No partitioning** on a table of about 85 MB (tested: no measurable gain, 362 files instead of 1). Revisit at hundreds of GB.
- **OPTIMIZE after each load; VACUUM at the 7-day default.**
- Late-arriving events are flagged and absorbed by the full Gold reload. The one schema-drifted `web_sessions` file has no dedicated handling (known limitation).

## Phase 5: Gold star schema
- Profiled the data in SQL first, then declared each fact's grain (decision 004). Profiling corrected two assumptions: opportunities have one snapshot, and accounts have at most two versions.
- **Warehouse for Gold (decision 001):** T-SQL modelling, multi-table transactions and native row-level security.
- **SCD2 account dimension** with a 1900-01-01 first version and a 9999-12-31 open version, so a fact joins to exactly one version by date.
- **Revenue recognised by days** across the service period, because annual plans bill once but earn monthly.
- **Rerunnable load:** dimensions by MERGE (stable surrogate keys), facts reloaded in one transaction (the whole build takes 20 to 25 seconds).
- **12 reconciliation checks per run** logged to `ctl.gold_reconciliation`. All 0.00 in all five runs except -0.22 (rounding).

## Phase 6: orchestration
- Full chain in one pipeline: Bronze, Silver, SQL endpoint refresh, Gold, semantic model refresh. The endpoint refresh stops Gold from reading stale Silver.
- Parameters `env` and `run_date` for run labelling; both loads are watermark-driven.
- **One Fail activity per step.** Multiple failure lines into one activity behave as AND, so a shared alert is not possible.
- No mailbox on the trial, so the alert is the Fail message in Monitor; with a mailbox it becomes an Email or Teams activity.
- Daily schedule at 03:00 Pacific, ending 2026-12-10 (trial end).
- **Event trigger (decision 006):** OneLake FileCreated on the landing folder starts the pipeline through Activator. Proven once, then removed, because the generator writes many files.
- Evidence: full run `81db616f` succeeded, 41 activities, about 15 minutes.

## Phase 8: security
- **Row-level security** on six Gold tables via one predicate function and one policy; `fact_ad_spend` has no territory, so it is unfiltered.
- The identity that runs the Gold load must stay mapped to ALL, otherwise the full reload would delete only visible rows and duplicate the rest.
- **Column-level security and masking** are written as definitions; the restricted role has no members, so behaviour is not demonstrated.
- **OneLake security** on `lh_silver`: a role scoped to five tables, excluding quarantine. Roles are additive, so it restricts nobody until the default role is narrowed.
- Out of scope by decision: row-level security on the semantic model (Direct Lake on OneLake does not use the SQL endpoint for permission checks) and the sensitivity label (disabled by the tenant).

## Phase 9: semantic model
Direct Lake on OneLake over `wh_gold`: 11 tables, 18 relationships, `dim_date` as the date table, 12 measures, endorsed as Promoted. NRR uses a 3-month lookback because history starts in 2025-12 with a tiny base.

## Phase 11: Git and promotion
- **Git integration:** checkout a feature branch, commit from the Source control panel, open a pull request, merge to `main`. Git stores item definitions and does not run or validate code.
- **SQL database project of `wh_gold`** saved in `database_project/`.
- **Deployment pipeline `nw-pipeline`** promotes dev to prod (decision 005). It copies structure, not data.
- Lesson: the warehouse build resolves Silver tables through the lakehouse SQL endpoint, so the Silver table schemas must exist in the target first. Fixed with an idempotent schema notebook run in prod.
- Lesson: check the result inside the target workspace; a success message from a notebook is not proof of where it wrote.
- Per-stage differences (the Spark pool in `env_nw`) are expected and handled by deployment rules.

## Deliberately out of scope
Phase 10 (monitoring and cost), real-time (practised separately for exam prep), model-level row-level security, sensitivity label, applied masking, the recovery test, prod data load.

## Decision index
| # | Decision | Record |
|---|---|---|
| 001 | Warehouse for Gold, lakehouses for Bronze and Silver | decisions/001 |
| 002 | Copy into Bronze rather than shortcuts | decisions/002 |
| 003 | Pipeline Copy plus notebook, not Copy job | decisions/003 |
| 004 | Gold grain, SCD2, full reload, reconciliation | decisions/004 |
| 005 | Git for change control, deployment pipeline for promotion | decisions/005 |
| 006 | Event trigger through Activator | decisions/006 |
