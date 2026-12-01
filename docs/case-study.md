# Northwind Cloud: case study

## End-to-end walkthrough

The platform takes raw files from four simulated source systems to a governed semantic model, with orchestration, security, source control and promotion to production. Each step below has a screenshot taken from the running workspace.

### 1. The workspace
Everything lives in the `nw-dev` workspace and is synced to GitHub: environment, Bronze and Silver lakehouses, the Gold warehouse, four notebooks, the pipeline and the semantic model.

![Workspace overview](screenshots/01_workspace_overview_nw_dev.png)

### 2. Orchestration: one pipeline for everything
`pl_bronze_ingest` reads a control table, loops over each source, loads Bronze, runs the Silver notebook, refreshes the SQL endpoint, loads Gold and refreshes the semantic model. Every step has its own failure box that stops the run with a message naming the step, environment and run id.

![Pipeline canvas](screenshots/02_pipeline_canvas.png)

### 3. A full run, end to end
Run `81db616f` (2026-11-29) succeeded in about 15 minutes: 41 activity runs, no failure box fired.

![Successful pipeline run](screenshots/03_pipeline_run_succeeded.png)

### 4. Silver: data quality without dropping rows
Every load checks that rows in equal valid rows plus quarantined rows (`balanced = true`). Bad rows go to a quarantine table with a reason code instead of disappearing, for example 82,946 of 4,921,393 usage events.

![Silver load audit](screenshots/04_silver_audit_and_quarantine.png)

### 5. Gold: reconciled to Silver on every run
The Gold load writes 12 checks per run. All are 0.00 in every run except recognised revenue versus billed amount (-0.22, rounding).

![Gold reconciliation](screenshots/05_gold_reconciliation_results.png)

### 6. Security: row-level security by region
A security policy filters six Gold tables by the signed-in user's region through the `security.user_region` mapping table. The screenshot shows the policy in place: the signed-in user is mapped to ALL (unrestricted), and the four regions add up to the full 52,712 invoice lines. The filtered case is described in Phase 8 below.

![Row-level security, ALL regions](screenshots/06_rls_user_mapped_all_four_regions.png)

### 7. Semantic model: the star schema for reporting
Direct Lake on OneLake over `wh_gold`: 11 tables, 18 relationships, a date table and 12 measures.

![Semantic model, dimensions](screenshots/07a_semantic_model_dimensions.png)
![Semantic model, fact tables](screenshots/07b_semantic_model_facts.png)

### 8. Event-driven run
A OneLake FileCreated event on the landing folder started the pipeline through Activator (proven once, then removed).

![Event trigger action invoked](screenshots/08_event_trigger_action_invoked.png)

### 9. Promotion from dev to prod
The deployment pipeline `nw-pipeline` copied the items to `nw-prod`. Item definitions are promoted, not data.

![Deployment to production succeeded](screenshots/09_deploy_dev_to_prod_success.png)

### 10. Source control
Changes went through a feature branch and a pull request into `main`.

![Pull request merged](screenshots/10_git_pull_request_merged.png)

---
## Phase 3: Metadata-driven Bronze ingestion

**Dates:** 2026-11-23 to 2026-11-24

### Business problem
Northwind's data arrives from four systems (marketing, CRM, billing, product telemetry) in different formats (CSV, JSON, Parquet). Writing one pipeline per source does not scale: every new source means new pipeline code, and every format change means a redeploy. The platform needs one generic ingestion process whose behaviour is configured, not hard-coded.

### Approach
A single pipeline, `pl_bronze_ingest`, reads a control table and loops over it:

1. **Lookup (`lkp_sources`)** reads the active rows of `ctl.source_config` in the `wh_gold` warehouse.
2. **ForEach (`fe_sources`)** repeats the load once per source row, sequentially.
3. **Switch (`sw_ingest_method`)** routes each row on its `ingest_method` value: `copy_csv`, `copy_csv_flat`, `copy_json`, `copy_parquet`, or `notebook`.
4. **Default branch** is a Fail activity (`fail_unknown_method`) that stops the run and names the source if a row has an unknown method, so bad metadata is never skipped silently.
5. **Log activities** after the Switch call the stored procedure `ctl.usp_log_run`: `log_success` on the success path and `log_failure` on the failure path, so every source writes one row to `ctl.run_log` per run.

### Control tables (`ctl` schema in `wh_gold`)
- `ctl.source_config`: one row per landing folder (path, format, load type, watermark column, target table, active flag, ingest method).
- `ctl.watermark`: last loaded value per incremental source, with status and run ID (created, not yet written by the pipeline).
- `ctl.run_log`: one row per source per run (run ID, source, start and finish time, rows read and written, status, error message).

### Design decisions and why
- **One watermark store, in the warehouse.** The documented incremental-load pattern is Lookup, Copy, then a Stored Procedure activity that writes the new watermark. Splitting watermark state across a warehouse and a lakehouse table would create two sources of truth.
- **Hybrid ingestion (Copy plus Notebook).** The Copy activity's file format is chosen from a dropdown and the docs do not document it as dynamic, so one Copy cannot serve CSV, JSON and Parquet. Each format gets its own Copy route. Sources with schema drift (`web_sessions`) or nested arrays (`invoices`) go to a Spark notebook (`nb_bronze_loader`) instead.
- **Routing lives in metadata.** Moving a source between paths is one UPDATE on `ctl.source_config`, with no pipeline change.
- **Fail in Default.** An empty Default would skip an unmatched source silently, and the missing data would only surface downstream.
- **Audit columns on every Bronze table.** `_batch_id` (the pipeline run ID) and `_ingested_at` (UTC load time) on all nine tables, so any row traces to one run. The Copy routes add them through the source's Additional columns, and the notebook adds them in code.
- **Logging through a stored procedure.** One `INSERT` lives in `ctl.usp_log_run`, so a log-table change is one edit, not one per activity. Row counts stay NULL for now: they exist only in each Copy's own output, which is out of scope after the Switch.
- **Retries and timeouts per activity.** Retry on the Copy and notebook activities handles transient failures, including Spark capacity rejections; a timeout stops a hung load from holding capacity.
- **Sequential ForEach.** Running notebook iterations in parallel hit the trial capacity limit (HTTP 430, no queueing). Sequential removed the contention.

### Problems found and how they were solved
- **Partition columns missing in Bronze.** Hive-style folders (`snapshot_date=...`) keep the partition value in the folder name, not in the file. Copy ignores it by default. Fix: enable partition discovery with the root path left empty (typed root paths failed with an invalid-root-path error).
- **Flat folder failing partition discovery.** `campaigns` has no partition folders, so discovery fails. Fix: a separate `copy_csv_flat` route without discovery.
- **Doubled path on JSON and Parquet.** The Container setting is prefixed to the folder path. Fix: drop `Files/landing/` from the folder expression for those routes.
- **Notebook parameters ignored.** Base parameters only reach the cell tagged as the parameter cell. With the cell untagged, the notebook ran with its defaults and stamped `manual` as the batch ID. Fix: toggle the parameter cell.
- **Spark capacity rejection (430) on the notebook step.** An open interactive session counted against the same trial capacity. Fix: sequential loop, and stop the notebook session before pipeline runs.

### Status
- All nine Bronze tables load through the pipeline; the last full run succeeded for all nine sources with nine `Succeeded` rows in `ctl.run_log`.
- Audit columns confirmed on all nine tables. `_batch_id` shows the pipeline run ID (a GUID) on every table, including the two notebook-loaded tables, after the parameter cell was tagged and the pipeline rerun.
- Not yet built: watermark updates, Overwrite to incremental load, handling of the one `web_sessions` file with a drifted schema, and a run-level failure alert (planned for the orchestration phase).

### Skills demonstrated
Metadata-driven pipeline design, Fabric Data Factory (Lookup, ForEach, Switch, Copy, Notebook, Stored procedure, Fail, dynamic expressions, retries), Hive-style partition handling, T-SQL control tables and stored procedures in a Fabric warehouse, Spark capacity behaviour, and working from the platform docs to find limits before designing around them.

---

## Phase 4: Silver engineering framework

### What it does
Turns raw Bronze into typed, validated, deduplicated Silver tables, and keeps every rejected row in a quarantine table with a reason code. One shared helper module and one data contract per source drive all nine tables, so the same code handles every source.

### Design decisions
- **Data contracts.** `contracts/silver_contracts.json` defines, per source: columns and types, primary key, allowed values, and checks with an action (`quarantine` or `warn`). Silver reads the contract, so adding a rule is a config change, not a code change.
- **Cast and validate in Silver, not Bronze.** Bronze stays raw and replayable (mostly text from Copy). `try_cast` turns a bad value into NULL instead of failing the job, and the original row is kept as JSON in quarantine for traceability and lineage.
- **Quarantine instead of drop.** Each rejected row carries a reason code (`NULL_KEY`, `DUPLICATE`, `INVALID_VALUE`, `FK_MISSING`, `CAST_FAILED`). Duplicates keep the newest row.
- **Reconcile every load.** Rows in Bronze must equal valid rows plus quarantined rows. The result is saved per source in `slv_load_audit`.
- **Idempotent writes with Delta MERGE on the primary key.** Reruns give the same result. Append would duplicate on a retry; overwrite breaks once a batch is partial; delete-then-insert is not atomic. Log tables (`slv_load_audit`, `slv_dq_results`) append on purpose because each run is a new fact.
- **Invoice lines.** The nested `lines` array in invoices is exploded into `slv_invoice_lines` (key `invoice_id` + `line_id`), using the newest copy of each invoice and only validated invoices.
- **SCD type 2 for accounts.** `slv_account_history` keeps every version of an account with `valid_from`, `valid_to`, `is_current`. A new version starts only when tier, status or owner changes (detected with a row hash against the previous snapshot). Country and industry never changed in the data, so they are not tracked. Rebuilt in full from the retained snapshots with window functions, which is idempotent and simple at this size; a large dimension or a change-only feed would use an incremental MERGE instead.
- **Referential checks.** Orphan counts for 8 parent-child relationships are saved per run in `slv_dq_results`.
- **Maintenance.** OPTIMIZE runs on every Silver table at the end of the load. VACUUM stays at the 7-day default, per Microsoft's guidance on shorter retention affecting time travel and concurrent readers.

### Results (first full load)
- All nine sources balanced (rows in = valid + quarantined). The packaged `nb_silver_load` notebook ran end to end and its final check passed.
- Seeded dirty data caught: `usage_events` 82,946 of 4,921,393 rows quarantined (24,718 null key, 48,409 duplicates, 9,819 invalid values); `invoices` 1,109 duplicates; `subscriptions` 727 duplicates; `opportunities` 362 invalid values.
- `slv_invoice_lines`: 52,712 rows; rerunning gives the same count.
- Referential checks: 0 orphans across all 8 relationships.
- SCD2: 21,621 version rows for 20,000 accounts (20,000 current); 1,621 accounts have more than one version.
- Late-arriving events: 96,360 of 4,838,447 usage events (about 2%) arrived 1 to 5 days late.
- OPTIMIZE compacted `slv_usage_events` from 9 files to 1.
- Partition test: partitioning a copy of `slv_usage_events` by `ingest_date` produced 362 files instead of 1 and a one-day query of 0.39 s vs 0.48 s, within noise at 85 MB. Decision: leave it unpartitioned and revisit if the table grows to hundreds of GB.

### Problems found and how they were solved
- **Wrong reason code for missing keys.** A required `_id` column that was NULL was reported as `INVALID_VALUE`. Found by the local test suite; fixed so required id columns report `NULL_KEY`.
- **Misread VACUUM dry run.** Counting the rows of `VACUUM ... DRY RUN` returned 1, which looked like one file to delete. Listing the output showed it was the table's metadata folder, so there were no old data files.
- **Silver tables landing in the Bronze lakehouse.** The notebook's default lakehouse was `lh_bronze`, so Silver tables were created there. Resolved: Silver now has its own lakehouse, `lh_silver` (see below).

### Status
- Done: contracts, shared helper module, quarantine, reconciliation, idempotent MERGE for all nine sources, invoice lines, SCD2 accounts, referential checks, OPTIMIZE, partition test, packaged framework notebook.
- Open decisions (not decided yet): late-arriving data policy (flag only, reprocessing window, or cut-off) and the `web_sessions` schema-drift policy. Decided: Silver gets its own lakehouse (below). The watermark and incremental load are built (see Phase 4, incremental load).
- Pipeline orchestration done: `pl_bronze_ingest` runs `nb_silver_load` after Bronze ingestion, passing the pipeline run ID as `batch_id`.
- Not yet built: handling of the `web_sessions` schema-drift file.

### Layer separation: Silver in its own lakehouse
- **Layout:** `lh_bronze` (raw), `lh_silver` (clean), `wh_gold` (warehouse for modeled data). This follows Microsoft's medallion guidance of lakehouses for Bronze and Silver and a warehouse for Gold. A single lakehouse with schemas is also a documented option, but separate items give each layer its own boundary for access control and clear lineage.
- **Cross-lakehouse read:** a Spark notebook reads tables from its default lakehouse only. `nb_silver_load` has `lh_silver` as default and reads Bronze through its OneLake path (`abfss://<workspace id>@onelake.dfs.fabric.microsoft.com/<lakehouse id>/Tables/dbo/<table>`) via a small `bronze()` helper, rather than relying on cross-lakehouse default-lakehouse behavior.
- **Config files** (`silver_contracts.json`, `silver_helpers.py`) live in `lh_silver` Files/config, because `/lakehouse/default` points at the default lakehouse.
- **Verified:** after the move, all nine sources loaded and balanced with identical counts, and 14 `slv_*` tables exist in `lh_silver`.

## Phase 4 (continued): Incremental load

### Business problem
A full reload of every source on every run does not scale and hides failures. The platform should load only what is new, and a rerun after a failure must not duplicate or skip data.

### Design
- **Watermark 1, landing to Bronze.** `ctl.watermark` (in `wh_gold`) holds the last successfully loaded point per incremental source. The pipeline runs Lookup (read the watermark), Copy (only files newer than it), then a Stored procedure that advances the watermark. The watermark moves only after the load succeeded, so a failed run is retried from the same point.
- **Watermark 2, Bronze to Silver.** Silver reads Bronze rows with `_ingested_at` newer than the value stored in `slv_watermark` (in `lh_silver`) and writes them with Delta MERGE on the primary key. A rerun cannot duplicate rows. The first run, with no watermark, takes everything.

### Result
The second Silver run read 0 new rows for the four incremental sources (audit batch `48239fc0...`), while the full-reload sources still ran. Still to confirm: Bronze row counts after the second run.

## Phase 5: Gold star schema

### Business problem
Marketing, sales and finance each report a different revenue number. Gold gives one conformed model that all three can use, with numbers that reconcile back to Silver.

### Approach
Profiled the data in SQL first, then declared the grain of each fact (Kimball) before building. Details and the reasoning are in `decisions/004-gold-design-analysis.md`; the build scripts are `sql/02_build_gold_star_schema.sql` and `sql/03_gold_load_procedure.sql`.

| Table | Grain | Rows |
|---|---|---|
| `fact_invoice_line` | one invoice line | 52,712 |
| `fact_revenue_monthly` | invoice line by month, revenue recognised by days, void invoices excluded | 176,500 |
| `fact_usage_daily` | account by day | 1,261,912 |
| `fact_opportunity` | one opportunity (single snapshot) | 34,002 |
| `fact_ad_spend` | campaign by day | 6,754 |
| `fact_subscription` | one subscription | 13,975 |
| `dim_account` | account version (SCD type 2) | 21,621 |
| `dim_campaign` / `dim_product` / `dim_sales_rep` | campaign / plan by billing cadence / owner | 120 / 8 / 5 |
| `dim_date` | calendar day, 2025-01-01 to 2027-12-31 | 1,095 |

### Design decisions
- **SCD type 2 account dimension.** The first version is valid from 1900-01-01 and an open version to 9999-12-31, so a fact joins with `date >= valid_from AND date < valid_to` and finds exactly one version. Revenue is attributed to the tier and owner the account had at the time.
- **Recognised revenue by days.** Each non-void invoice line is spread over its service period by days into `fact_revenue_monthly`, because annual plans bill once but earn monthly.
- **Region from an owner lookup.** The four regions cannot be derived from country, so `dim_sales_rep` maps each owner to a region (synthetic mapping, flagged as such).
- **Rerunnable load.** `gold.usp_load_gold` updates dimensions with MERGE (surrogate keys stay stable) and reloads the facts in one transaction, because the whole build takes about 20 to 25 seconds. Full reload also absorbs late usage events.
- **Reconciliation on every run.** Twelve checks against Silver are written to `ctl.gold_reconciliation` with the run id.

### Results
- Run twice: every row count and every dimension key sum was identical (idempotent, stable keys).
- All expect-zero checks were 0 in both runs: row counts equal Silver, billed line amounts equal invoice totals, no fact row without an account key.
- Recognised revenue differs from billed line amount by -0.22 across 176,500 rows (rounding).

### Problems found and how they were solved
- **CREATE SCHEMA and CREATE PROCEDURE must be first in their batch.** Running them after other statements failed; run them on their own.
- **Key checksum overflow.** Fabric IDENTITY keys start near 5.99e18, so summing them as BIGINT overflowed; the check now sums as DECIMAL(38,0).
- **Assumptions corrected by profiling.** Opportunities have one snapshot, not stage history, and accounts have at most two versions, so pipeline velocity and SCD2 were designed around that.

### Orchestration
`pl_bronze_ingest` now runs Bronze ingestion, `nb_silver_load`, a Refresh SQL Endpoint activity (so Gold does not read stale Silver through the Lakehouse's SQL analytics endpoint), then `load_gold` with the pipeline run id as `run_id`. First end-to-end run of the full chain is being verified.

### Status
- Done: star schema, rerunnable load procedure, reconciliation log, Gold wired into the pipeline.
- Open: data dictionary, reporting views, confirmation of the first full pipeline run.

## Phase 8: Row-level security (Gold warehouse)

### What was built
`sql/04_row_level_security.sql`: a mapping table `security.user_region` (user to region, `ALL` = unrestricted), one inline table-valued predicate function `security.fn_region_access(account_key)` that resolves account to sales rep to region, and one security policy `security.region_policy` applying it as a filter predicate to six tables (five facts and `dim_account`).

### Proof
Invoice lines grouped by region: mapped to `ALL` returned four regions summing to 52,712 (equal to the table row count); mapped to `EMEA` returned EMEA only. Mapping restored to `ALL` afterwards (verified by the total of 34,002 opportunities).

### Limits and decisions
- `fact_ad_spend` has no account or territory, so it cannot be filtered by region.
- Filter predicates also apply to DELETE, so the identity that runs the Gold load must stay mapped to `ALL`, otherwise the full reload would only delete visible rows and duplicate the rest.
- The predicate function uses SCHEMABINDING: drop the policy, then the function, before altering the tables it reads.
- A single identity cannot demonstrate multiple users, so the test switches the mapping row for the signed-in user.
- Column-level security and dynamic data masking are documented as definitions only, for the same reason.
- No row-level security role on the semantic model (decision: out of scope). Because the model uses Direct Lake on OneLake, it does not use the SQL endpoint for permission checks, so the SQL policy does not filter model queries.
- Sensitivity labels are disabled by the organisation's tenant settings (the Fabric UI reports the setting is turned off), so no label was applied.

## Phase 9: Semantic model

### What was built
`sm_northwind_revenue`: Direct Lake on OneLake over `wh_gold` with 11 tables, 18 many-to-one single-direction relationships (the inactive `fact_opportunity.close_date_key` relationship is used through USERELATIONSHIP), `dim_date` marked as the date table on `full_date`, 12 measures in `semantic_model/measures.dax`, endorsed as Promoted. Certified and Master data endorsement need tenant-level setup and were not available.

### Why Direct Lake on OneLake
It never falls back to DirectQuery. The trade-off is that it ignores the SQL endpoint's RLS policy, which is why the model has no RLS (see Phase 8).

### Validation (all from the model)
Recognised revenue 114,003,503.78 against invoiced 114,003,504 (rounding gap 0.22, same as the Gold reconciliation); win rate 0.7473 (14,220 won of 19,028 closed); 14,974 open opportunities; average won deal 12,244.15; average won cycle 49.42 days; 13,834 new customers; CAC 4,867.37 (ad spend only, no sales cost; the generated ad spend is high relative to revenue, a quirk of the synthetic data).

### Problems found and how they were solved
- **Ambiguous-path error when saving a relationship.** One relationship had been created backwards (dimension in the From column), which created two competing paths. Deleting and recreating it with the fact table as From fixed it.
- **NRR with a 12-month lookback was not meaningful.** History starts in 2025-12 with a tiny base, and months after 2026-11 only contain revenue recognised from invoices already issued. The measure uses a 3-month lookback (quarterly NRR) and matches on `account_id` rather than the SCD2 surrogate key; months after 2026-11 are ignored.

## Phase 6 (continued): Orchestration build status
`pl_bronze_ingest` now runs: Lookup of sources, ForEach Bronze ingest, `nb_silver_load`, Refresh SQL analytics endpoint, `load_gold`, then `refresh_semantic_model` (Direct Lake refresh, waits on completion). Parameters `env` (default `dev`) and `run_date` (default empty = today) feed the failure messages; both loads are watermark-driven, so `run_date` labels the run and does not select data. Every step has its own failure path: a Fail activity with an error code and a message containing step, env, run_date and run_id. One shared alert is not possible because multiple On fail lines into one activity behave as AND, so there is one Fail box per step. The Office 365 Email activity needs a mailbox and the trial account has none, so the alert is the Fail message in Monitor; with a mailbox it would be swapped for an Email or Teams activity. Daily schedule: 03:00 Pacific, ending 2026-12-10 (trial end).

Open: storage event trigger (OneLake FileCreated on `Files/landing` via Activator) is designed but deferred; it will be created, proven once with a dummy file and removed while capturing screenshots (see `docs/screenshot-checklist.md`). Recovery test (kill mid-run and rerun) still to do.

### Phase 8 (continued): column-level security and dynamic masking
Applied in `wh_gold` (`sql/05_column_security_and_masking_reference.sql`, sections 1 and 2): the role `gold_analyst_restricted` and a column-level grant that lets it read `fact_opportunity` without the deal amount. Verified from `sys.database_permissions`: nine granted columns, no `amount`. The role has no members, because a single trial identity cannot show a restricted user's view, so the behaviour is not demonstrated, only the applied definition. The partial mask on `dim_account.account_name` (sections 3 and 4) is written but not applied, since it alters a table the Gold load rewrites. As with RLS, the Direct Lake on OneLake model does not use the SQL endpoint for permission checks, so neither feature filters model queries.

### Phase 8 (continued): OneLake security on lh_silver

- Created OneLake security role `silverrestrictedreader` on `lh_silver` (2026-11-29), scoped to five silver tables: slv_opportunities, slv_invoices, slv_accounts, slv_dq_results, slv_invoice_lines. The quarantine table is deliberately excluded.
- Applied as a definition: no members were added and nothing was demonstrated with a second user.
- The role was created with permissions Read and ReadWrite. A true read-only role would use Read only; this was left as created.
- The default role `DefaultReader` was not changed. OneLake roles are additive (most permissive access wins), so the new role restricts nobody until DefaultReader is removed or narrowed.
- Workspace Admin, Member and Contributor roles bypass OneLake roles; enforcement applies to Viewer or read-only sharing.
- Layers: wh_gold is secured with T-SQL (RLS, column grant, masking definition); lh_silver is secured with OneLake roles.

### Phase 6 (continued): first full run with the extended pipeline

- Run 81db616f-56c3-4f38-8b64-4b4244deb045 (2026-11-29, started 9:59 PM Pacific) finished Succeeded with 41 activity rows.
- Every main-path activity completed: lkp_sources, fe_sources (per-source log_success), nb_silver_load, refresh_silver_endpoint, load_gold, refresh_semantic_model. No fail_* box fired.
- Reconciliation: `ctl.gold_reconciliation` holds 60 rows (12 checks for each of 5 runs, including run 81db616f). Every check is 0.00 in every run except "recognised revenue minus non-void line amount", which is -0.22 in all five (rounding). Screenshot: `docs/screenshots/05_gold_reconciliation_results.png`.

## Phase 11: dev to prod deployment pipeline

- Deployment pipeline `nw-pipeline` has two stages: Development (nw-dev) and Production (nw-prod). Before the first deploy, all 10 items showed "Only in source" in Production.
- Deployment pipelines copy item definitions (structure), not data. A lakehouse arrives as an empty container: no tables and no files.
- First deploy (2026-11-29, 11:32 PM): the lakehouses, environment and four notebooks deployed. The warehouse `wh_gold` failed its SQL project build ("SQL Project build failed", about 135 unresolved-reference errors for `[lh_silver].[dbo].[slv_*]` columns in `gold.usp_load_gold`), so the semantic model and the pipeline were not deployed. The failed build also left an empty `wh_gold` shell in prod, shown as "Not in source", which had to be deleted before a redeploy.
- Cause: the warehouse build resolves `lh_silver.dbo.slv_*`, and prod `lh_silver` had no tables. The SQL analytics endpoint of that lakehouse keeps its own table list and can lag behind the lakehouse, so a manual Metadata Sync was also run on it.
- Fix: a notebook in dev (`nb_schema_export`) printed one `CREATE TABLE IF NOT EXISTS` statement per silver table (15 tables, schema only). That script was run in prod (`nb_schema_import`). The first run printed "15 tables created" but created nothing in prod, because the lakehouse picker lists same-named lakehouses from both workspaces and the attached one was not the prod copy. After attaching `lh_silver` with Location nw-prod, the 15 tables appeared in prod. The printed count is only `len(stmts)`, so it is not proof; the lakehouse Explorer is.
- Second deploy (2026-11-30, 11:29 PM) succeeded. In the compare view `pl_bronze_ingest`, `sm_northwind_revenue` and `wh_gold` show "Same as source", and so do the lakehouses and four notebooks.
- Checked in prod `wh_gold`: schemas `ctl`, `dbo`, `gold`, `security`; procedures `ctl.usp_log_run`, `ctl.usp_set_watermark`, `gold.usp_load_gold`; role `gold_analyst_restricted`; security policy `region_policy`; the `ctl.*` and `gold.dim_*` / `gold.fact_*` tables. So the warehouse structure and the row-level security survive promotion. No data was promoted; prod holds structure only, which is the intended proof.
- Expected differences left in place: `nb_schema_import` is prod-only (Not in source) and `nb_schema_export` is dev-only (Only in source). `env_nw` shows "Different from source" because its Spark compute settings differ by design: dev uses a custom instance pool (4 cores, 28g, max 2 executors) and prod uses the default pool (8 cores, 56g, max 9). The dev pool id exists only in nw-dev, so it was not promoted.
- Lesson on order: the lakehouse tables (schema) must exist in the target stage before a warehouse that references them can deploy. Create them with an idempotent schema notebook, then deploy, then load data by running the pipeline in prod.
- Lesson on checking: a success message from a notebook is not proof of where it wrote. Check the item in the target workspace (the URL carries the workspace id: nw-dev `82b494dc`, nw-prod `4d825ebe`).
- Not verified (open): that prod `nb_silver_load` is bound to the prod lakehouse (its saved metadata named the dev lakehouse), that the prod semantic model is bound to the prod `wh_gold`, the prod pipeline's schedule and parameters, and whether the OneLake role `silverrestrictedreader` arrived in prod `lh_silver`.

## Phase 6 (continued): event trigger proof (2026-12-01)

- Activator item `act_landing_file_created`, rule `rule_landing_file_created`: source OneLake events, event type `Microsoft.Fabric.OneLake.FileCreated` only (the default of six types was reduced), scoped to `lh_bronze` `Files/landing`, action Run Pipeline `pl_bronze_ingest`.
- Test: uploaded one small text file to `Files/landing`. The Activator live feed showed the FileCreated event, and the rule's Action table showed one Run Pipeline invocation in the same second (7:01:05 AM UTC).
- Caveat: the Monitor historical-runs view did not show a new run when checked, so the evidence is the event plus the action invocation, not a Monitor row.
- The rule was then removed so it cannot start the pipeline again when new data lands. Screenshots: `docs/screenshots/08_event_trigger_*.png`.

## Phase 11 (continued): Git integration

- nw-dev is connected to this GitHub repo. Flow practised: Checkout new branch in the workspace (same workspace, branch created from the last synced commit), commit the 7 changed items from the Source control panel, open a pull request on GitHub (PR #1, 53 files), merge to `main`, then switch the workspace back to `main`.
- Checkout new branch keeps the same workspace; Branch out creates a new workspace plus a branch, which suits isolated development.
- Git stores item definitions only. It does not run or validate code, and GitHub's "Able to merge" only means no line-level conflicts. Validation would need CI such as GitHub Actions.
- A warehouse is stored in Git as a database project. The SQL project of `wh_gold` is also kept in `database_project/` and documented in `docs/data-dictionary.md`.
- Screenshots: `docs/screenshots/11_git_*.png`.

## Deferred
- Recovery test (break one step so its `fail_*` box fires, read the message in Monitor, fix, rerun) was not done.
- Prod data load was not done; promotion proof is structure only.
