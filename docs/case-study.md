# Northwind Cloud: case study

## Summary

Northwind Cloud is a fictitious B2B SaaS company whose leadership got three different revenue numbers, one each from marketing, sales and finance. I built the data platform that fixes this on Microsoft Fabric: raw files from four source systems flow through Bronze, Silver and Gold layers into one semantic model, with data quality checks, regional row-level security, orchestration, Git source control and dev-to-prod promotion. Source data is synthetic and generated in Fabric with deliberate mess (duplicates, nulls, invalid values, late events) so the quality work is real.

![The nw-dev workspace: every item synced to GitHub](screenshots/01_workspace_overview_nw_dev.png)

## Business questions the platform answers

| Question | How it is answered | Result in this dataset |
|---|---|---|
| What is our revenue, and does everyone agree? | One recognised-revenue measure, reconciled to billed amounts on every load | 114,003,503.78 recognised vs 114,003,504 invoiced (rounding gap of 0.22) |
| How well do we close deals? | Win rate on closed opportunities | 74.7% (14,220 won of 19,028 closed) |
| How fast does pipeline turn into revenue? | Pipeline velocity from open deals, win rate, average deal size and cycle time | Average won cycle 49.4 days, average deal 12,244 |
| What does it cost to win a customer? | Ad spend divided by new customers | 4,867 per customer (ad spend only; no sales cost) |
| Are existing customers growing? | Quarterly net revenue retention | No result reported: history is under 12 months, so the measure uses a 3-month lookback |
| Who can see what? | Regional row-level security on the warehouse | Warehouse queries return only the mapped region's rows; the semantic model is not restricted |

## End-to-end flow

```mermaid
flowchart LR
  subgraph SRC[Sources, simulated]
    M[Marketing]
    C[CRM]
    B[Billing]
    T[Product usage]
  end
  SRC --> LZ[Landing zone: Files/landing]
  EV[Activator: OneLake FileCreated] -.->|starts| PL

  subgraph ORCH[Orchestration: pl_bronze_ingest, daily 03:00]
    PL[Lookup, ForEach, Switch] --> NB[nb_silver_load] --> RF[Refresh SQL endpoint] --> LG[load_gold] --> RS[Refresh semantic model]
  end
  CTL[(Control tables in wh_gold: source_config, watermark, run_log)] --> PL
  LZ --> PL

  PL --> BR[(lh_bronze: raw plus audit columns)]
  NB --> SI[(lh_silver: typed, validated, quarantine, audit)]
  LG --> G[(wh_gold: star schema, reconciliation)]
  BR --> NB
  SI --> LG
  G --> SM[sm_northwind_revenue: Direct Lake, 12 measures]
  SEC[Row-level security by region] -.-> G

  subgraph DEL[Delivery]
    GH[GitHub: feature branch, pull request, main] --> DP[nw-pipeline: nw-dev to nw-prod]
  end
  DEL -.-> ORCH
```

*Layers move left to right. Solid arrows are data; dotted arrows are triggers, security and delivery.*

1. **Bronze:** one metadata-driven pipeline reads a control table and loads every source (CSV, JSON, Parquet) with audit columns, routing each source by configuration.
2. **Silver:** data contracts validate and type every table; rejected rows go to a quarantine table with a reason code, and each load proves rows in = valid + quarantined. Loads are incremental and idempotent.
3. **Gold:** a star schema (6 facts, 5 dimensions, SCD type 2 accounts, revenue recognised across the billing period) loaded by a rerunnable procedure that logs 12 reconciliation checks per run.
4. **Serving:** a Direct Lake semantic model with 18 relationships and 12 measures.
5. **Operations:** failure paths on every step, a daily schedule, an event trigger, Git with pull requests, and a deployment pipeline to production.

## Key results
- All nine sources balanced on every load; 82,946 of 4,921,393 usage events (1.7%) quarantined with reasons instead of silently dropped.
- Second incremental Silver run read 0 new rows for the four incremental sources; Gold reruns gave identical row counts and key sums.
- Gold load runs in about 20 to 25 seconds; a full pipeline run took about 15 minutes.
- Gold reconciles to Silver: 12 checks across five runs, all zero except the 0.22 rounding difference.

## Key design decisions
| Decision | Why |
|---|---|
| Warehouse for Gold, lakehouses for Bronze and Silver | T-SQL modelling, multi-table transactions and native row-level security |
| Copy into Bronze rather than shortcuts | Audit columns, watermark control and idempotent reruns need Bronze to own its data |
| Control tables and routing in metadata | A new source or a route change is a row update, not a pipeline change |
| Quarantine, never drop | Every rejected row is traceable and reconciliation always balances |
| MERGE and watermarks that advance only after success | Reruns cannot duplicate or skip data |
| Profile the data before modelling | Corrected two assumptions (opportunities have one snapshot; accounts have at most two versions) |
| Full reload of Gold facts in one transaction | The build takes seconds, and a full reload absorbs late-arriving events |

Formal records: [decisions/](../decisions/).

## Challenges and how I solved them
| Challenge | What I did |
|---|---|
| Trial capacity rejected parallel Spark jobs (HTTP 430) | Made the load sequential and stopped idle sessions before runs |
| Hive-style partition columns missing in Bronze | Enabled partition discovery and gave the flat folder its own route |
| Gold must not read stale Silver through the SQL endpoint | Added an endpoint refresh step between Silver and Gold |
| The warehouse failed to deploy to prod (unresolved Silver tables) | Created the Silver table schemas in prod first with an idempotent notebook, then redeployed |
| A notebook reported success but wrote to the wrong workspace | Verified the result in the target workspace, not from the success message |
| Row-level security would break the Gold load | Kept the load identity mapped to all regions so the full reload sees every row |

## What I learned
- Deployment pipelines move structure, not data, and the order matters: dependencies must exist in the target before the item that references them.
- Check the outcome where it should have landed; a success message is not proof.
- Idempotency comes from the write pattern (MERGE on keys, watermarks that advance after success), not from hoping runs are not repeated.
- Quarantine plus reconciliation turns data quality from a claim into evidence.
- Git stores definitions but does not run or validate code, so a clean merge is not a working pipeline.
- Profiling the data first changed the design; assumptions were wrong twice.

## Scope and extensions
The project covers ingestion through to a governed semantic model, with security, orchestration, source control and promotion. Natural extensions are real-time ingestion, monitoring and cost tracking, model-level row-level security and a sensitivity label, applying the masking definitions, a failure drill, and loading data in prod. The landing zone is a simulated source; a real source would connect through a shortcut or a copy activity.

---

# Technical detail by phase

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
- `ctl.watermark`: last loaded value per incremental source, with status and run ID .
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
- Watermark updates and the incremental load are covered under Phase 4 (incremental load); the run-level failure paths are covered under Phase 6.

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

![Silver load audit: rows in = valid + quarantined for every source](screenshots/04_silver_audit_and_quarantine.png)

### Problems found and how they were solved
- **Wrong reason code for missing keys.** A required `_id` column that was NULL was reported as `INVALID_VALUE`. Found by the local test suite; fixed so required id columns report `NULL_KEY`.
- **Misread VACUUM dry run.** Counting the rows of `VACUUM ... DRY RUN` returned 1, which looked like one file to delete. Listing the output showed it was the table's metadata folder, so there were no old data files.
- **Silver tables landing in the Bronze lakehouse.** The notebook's default lakehouse was `lh_bronze`, so Silver tables were created there. Resolved: Silver now has its own lakehouse, `lh_silver` (see below).

### Status
- Done: contracts, shared helper module, quarantine, reconciliation, idempotent MERGE for all nine sources, invoice lines, SCD2 accounts, referential checks, OPTIMIZE, partition test, packaged framework notebook.
- Late-arriving events are flagged (`late_event_count` in Gold) and absorbed by the full Gold reload; there is no separate reprocessing window. Silver has its own lakehouse (below). The watermark and incremental load are built (see Phase 4, incremental load).
- Pipeline orchestration done: `pl_bronze_ingest` runs `nb_silver_load` after Bronze ingestion, passing the pipeline run ID as `batch_id`.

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
The second Silver run read 0 new rows for the four incremental sources (audit batch `48239fc0...`), while the full-reload sources still ran.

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

![Gold reconciliation: 12 checks per run, all 0.00 except the -0.22 rounding difference](screenshots/05_gold_reconciliation_results.png)

### Problems found and how they were solved
- **CREATE SCHEMA and CREATE PROCEDURE must be first in their batch.** Running them after other statements failed; run them on their own.
- **Key checksum overflow.** Fabric IDENTITY keys start near 5.99e18, so summing them as BIGINT overflowed; the check now sums as DECIMAL(38,0).
- **Assumptions corrected by profiling.** Opportunities have one snapshot, not stage history, and accounts have at most two versions, so pipeline velocity and SCD2 were designed around that.

### Orchestration
`pl_bronze_ingest` now runs Bronze ingestion, `nb_silver_load`, a Refresh SQL Endpoint activity (so Gold does not read stale Silver through the Lakehouse's SQL analytics endpoint), then `load_gold` with the pipeline run id as `run_id`. The first full run of this chain is documented below.

### Status
- Done: star schema, rerunnable load procedure, reconciliation log, Gold wired into the pipeline.
- Data dictionary: `docs/data-dictionary.md`. The first full pipeline run is documented under Phase 6.

## Phase 6 (continued): Orchestration build status
`pl_bronze_ingest` now runs: Lookup of sources, ForEach Bronze ingest, `nb_silver_load`, Refresh SQL analytics endpoint, `load_gold`, then `refresh_semantic_model` (Direct Lake refresh, waits on completion). Parameters `env` (default `dev`) and `run_date` (default empty = today) feed the failure messages; both loads are watermark-driven, so `run_date` labels the run and does not select data. Every step has its own failure path: a Fail activity with an error code and a message containing step, env, run_date and run_id. One shared alert is not possible because multiple On fail lines into one activity behave as AND, so there is one Fail box per step. The Office 365 Email activity needs a mailbox, which the trial account does not have, so the alert is the Fail message in Monitor; with a mailbox it would be swapped for an Email or Teams activity. Daily schedule: 03:00 Pacific, ending 2026-12-10 (trial end).

![pl_bronze_ingest: the full chain with a failure path on every step](screenshots/02_pipeline_canvas.png)

The storage event trigger and the failure paths are covered in the sections below.

### Phase 6 (continued): first full run with the extended pipeline

- Run 81db616f-56c3-4f38-8b64-4b4244deb045 (2026-11-29, started 9:59 PM Pacific) finished Succeeded with 41 activity rows.
- Every main-path activity completed: lkp_sources, fe_sources (per-source log_success), nb_silver_load, refresh_silver_endpoint, load_gold, refresh_semantic_model. No fail_* box fired.
- Reconciliation: `ctl.gold_reconciliation` holds 60 rows (12 checks for each of 5 runs, including run 81db616f). Every check is 0.00 in every run except "recognised revenue minus non-void line amount", which is -0.22 in all five (rounding).

![Run 81db616f: Succeeded, 41 activity runs, about 15 minutes](screenshots/03_pipeline_run_succeeded.png)

## Phase 6 (continued): event trigger proof (2026-12-01)

- Activator item `act_landing_file_created`, rule `rule_landing_file_created`: source OneLake events, event type `Microsoft.Fabric.OneLake.FileCreated` only (the default of six types was reduced), scoped to `lh_bronze` `Files/landing`, action Run Pipeline `pl_bronze_ingest`.
- Test: uploaded one small text file to `Files/landing`. The Activator live feed showed the FileCreated event, and the rule's Action table showed one Run Pipeline invocation in the same second (7:01:05 AM UTC).
- Caveat: the Monitor historical-runs view did not show a new run when checked, so the evidence is the event plus the action invocation, not a Monitor row.
- The rule was then removed so it cannot start the pipeline again when new data lands. 

![Activator live feed: the FileCreated event was received](screenshots/08_event_trigger_event_received.png)

![Activator rule: one Run Pipeline action invoked for pl_bronze_ingest](screenshots/08_event_trigger_action_invoked.png)

## Phase 8: Row-level security (Gold warehouse)

### What was built
`sql/04_row_level_security.sql`: a mapping table `security.user_region` (user to region, `ALL` = unrestricted), one inline table-valued predicate function `security.fn_region_access(account_key)` that resolves account to sales rep to region, and one security policy `security.region_policy` applying it as a filter predicate to six tables (five facts and `dim_account`).

### Proof
Invoice lines grouped by region: mapped to `ALL` returned four regions summing to 52,712 (equal to the table row count); mapped to `EMEA` returned EMEA only. Mapping restored to `ALL` afterwards (verified by the total of 34,002 opportunities).

![Row-level security: the signed-in user is mapped to ALL and the four regions add up to 52,712 invoice lines](screenshots/06_rls_user_mapped_all_four_regions.png)

### Limits and decisions
- `fact_ad_spend` has no account or territory, so it cannot be filtered by region.
- Filter predicates also apply to DELETE, so the identity that runs the Gold load must stay mapped to `ALL`, otherwise the full reload would only delete visible rows and duplicate the rest.
- The predicate function uses SCHEMABINDING: drop the policy, then the function, before altering the tables it reads.
- The test switches the mapping row for the signed-in user.
- Column-level security and dynamic data masking are documented as definitions, described below.
- No row-level security role on the semantic model (design decision). Because the model uses Direct Lake on OneLake, it does not use the SQL endpoint for permission checks, so the SQL policy does not filter model queries.
- Sensitivity labels are disabled by the organisation's tenant settings (the Fabric UI reports the setting is turned off), so no label was applied.

### Phase 8 (continued): column-level security and dynamic masking
Applied in `wh_gold` (`sql/05_column_security_and_masking_reference.sql`, sections 1 and 2): the role `gold_analyst_restricted` and a column-level grant that lets it read `fact_opportunity` without the deal amount. Verified from `sys.database_permissions`: nine granted columns, no `amount`. The role is applied as a definition. The partial mask on `dim_account.account_name` (sections 3 and 4) is written as a definition for reuse, because it alters a table the Gold load rewrites. As with RLS, the Direct Lake on OneLake model does not use the SQL endpoint for permission checks, so neither feature filters model queries.

### Phase 8 (continued): OneLake security on lh_silver

- Created OneLake security role `silverrestrictedreader` on `lh_silver` (2026-11-29), scoped to five silver tables: slv_opportunities, slv_invoices, slv_accounts, slv_dq_results, slv_invoice_lines. The quarantine table is deliberately excluded.
- Applied as a definition.
- The role was created with permissions Read and ReadWrite. A true read-only role would use Read only; this was left as created.
- The default role `DefaultReader` was not changed. OneLake roles are additive (most permissive access wins), so the new role restricts nobody until DefaultReader is removed or narrowed.
- Workspace Admin, Member and Contributor roles bypass OneLake roles; enforcement applies to Viewer or read-only sharing.
- Layers: wh_gold is secured with T-SQL (RLS, column grant, masking definition); lh_silver is secured with OneLake roles.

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

![Semantic model: dimension tables](screenshots/07a_semantic_model_dimensions.png)

![Semantic model: fact tables and relationships](screenshots/07b_semantic_model_facts.png)

## Phase 11: dev to prod deployment pipeline

- Deployment pipeline `nw-pipeline` has two stages: Development (nw-dev) and Production (nw-prod). Before the first deploy, all 10 items showed "Only in source" in Production.
- Deployment pipelines copy item definitions (structure), not data. A lakehouse arrives as an empty container: no tables and no files.
- First deploy (2026-11-29, 11:32 PM): the lakehouses, environment and four notebooks deployed. The warehouse `wh_gold` failed its SQL project build ("SQL Project build failed", about 135 unresolved-reference errors for `[lh_silver].[dbo].[slv_*]` columns in `gold.usp_load_gold`), so the semantic model and the pipeline were not deployed. The failed build also left an empty `wh_gold` shell in prod, shown as "Not in source", which had to be deleted before a redeploy.
- Cause: the warehouse build resolves `lh_silver.dbo.slv_*`, and prod `lh_silver` had no tables. The SQL analytics endpoint of that lakehouse keeps its own table list and can lag behind the lakehouse, so a manual Metadata Sync was also run on it.
- Fix: a notebook in dev (`nb_schema_export`) printed one `CREATE TABLE IF NOT EXISTS` statement per silver table (15 tables, schema only). That script was run in prod (`nb_schema_import`). The first run printed "15 tables created" but created nothing in prod, because the lakehouse picker lists same-named lakehouses from both workspaces and the attached one was not the prod copy. After attaching `lh_silver` with Location nw-prod, the 15 tables appeared in prod. The printed count is only `len(stmts)`, so it is not proof; the lakehouse Explorer is.
- Second deploy (2026-11-30, 11:29 PM) succeeded. In the compare view `pl_bronze_ingest`, `sm_northwind_revenue` and `wh_gold` show "Same as source", and so do the lakehouses and four notebooks.
- Checked in prod `wh_gold`: schemas `ctl`, `dbo`, `gold`, `security`; procedures `ctl.usp_log_run`, `ctl.usp_set_watermark`, `gold.usp_load_gold`; role `gold_analyst_restricted`; security policy `region_policy`; the `ctl.*` and `gold.dim_*` / `gold.fact_*` tables. So the warehouse structure and the row-level security survive promotion. No data was promoted; prod holds structure only, which is the intended proof.
- Expected differences left in place: `nb_schema_import` is prod-only (Not in source) and `nb_schema_export` is dev-only (Only in source). `env_nw` shows "Different from source" because its Spark compute settings differ by design: dev uses a custom instance pool (4 cores, 28g, max 2 executors) and prod uses the default pool (8 cores, 56g, max 9). The dev pool id exists only in nw-dev, so it was not promoted.
![Deployment pipeline: dev to prod deployment succeeded](screenshots/09_deploy_dev_to_prod_success.png)

![Prod wh_gold: tables, procedures, role and security policy arrived](screenshots/11_prod_wh_gold_objects_query.png)

- Hardcoded dev reference found and fixed: checking prod `nb_silver_load` showed its default lakehouse correctly bound to `lh_silver` in nw-prod, but line 13 of the setup cell hardcoded the Bronze OneLake path with the nw-dev workspace id. A prod run would have written to prod Silver while reading dev Bronze. Deployment rules could not help: for a notebook the only rule type is the default lakehouse rule, and Bronze is not the default lakehouse, so a string in code is outside what a rule can change.
- Promotion checklist: a deployment copies definitions, not rows. After the first promotion, prod received its control-table rows from a seed script (`sql/06_seed_source_config.sql`), its Direct Lake on OneLake semantic model was repointed from the dev warehouse to the prod warehouse (semantic link labs), and `nb_generate_data` had its pinned dev workspace removed. These steps are the post-deployment checklist in `docs/runbook.md` (decision 008), ending with a manual run read inside nw-prod.
- Fix: the notebook now looks up `lh_bronze` in the workspace it runs in (`notebookutils.lakehouse.get("lh_bronze")`, which defaults to the current workspace) and builds the path from the returned workspace id and item id. The same code runs in either workspace with no per-deployment edit. Status: applied to the notebook code.
- At larger scale, environment-specific values would live in variable libraries or in `fabric-cicd` configuration files, so code is never edited per environment.
- Lesson on order: the lakehouse tables (schema) must exist in the target stage before a warehouse that references them can deploy. Create them with an idempotent schema notebook, then deploy, then load data by running the pipeline in prod.
- Lesson on checking: a success message from a notebook is not proof of where it wrote. Check the item in the target workspace (the URL carries the workspace id: nw-dev `82b494dc`, nw-prod `4d825ebe`).

## Phase 11 (continued): Git integration

- nw-dev is connected to this GitHub repo. Flow practised: Checkout new branch in the workspace (same workspace, branch created from the last synced commit), commit the 7 changed items from the Source control panel, open a pull request on GitHub (PR #1, 53 files), merge to `main`, then switch the workspace back to `main`.
- Checkout new branch keeps the same workspace; Branch out creates a new workspace plus a branch, which suits isolated development.
- Git stores item definitions only. It does not run or validate code, and GitHub's "Able to merge" only means no line-level conflicts. Validation would need CI such as GitHub Actions.
- A warehouse is stored in Git as a database project. The SQL project of `wh_gold` is also kept in `database_project/` and documented in `docs/data-dictionary.md`.
![Workspace changes committed and synced to the feature branch](screenshots/11_git_commit_synced.png)

![Pull request opened on GitHub: 53 files](screenshots/11_git_pull_request_open.png)

![Pull request merged into main](screenshots/10_git_pull_request_merged.png)

![Workspace switched back to main](screenshots/11_git_workspace_on_main.png)
