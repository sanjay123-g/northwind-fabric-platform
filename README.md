# Northwind Cloud: Fabric Revenue Intelligence Platform

> Status: complete for the portfolio scope (Bronze, Silver, Gold, orchestration, security, semantic model, Git and dev-to-prod promotion). Real-time, a recovery test and prod data load were deliberately left out; see Scope. Built as a client-style engagement on Microsoft Fabric.

## Architecture (as built)
```mermaid
flowchart LR
  L[Landing zone: simulated sources] --> P[pl_bronze_ingest: Lookup, ForEach, Switch]
  CFG[(ctl.source_config, ctl.watermark, ctl.run_log)] --> P
  P --> BR[(lh_bronze)]
  BR -->|nb_silver_load: contracts, quarantine, MERGE| SI[(lh_silver)]
  SI -->|gold.usp_load_gold: MERGE dims, reload facts, 12 checks| G[(wh_gold)]
  G --> SM[sm_northwind_revenue: Direct Lake]
  EV[Activator: OneLake FileCreated] -.-> P
  GIT[GitHub + nw-pipeline: nw-dev to nw-prod] -.-> P
```

See the [end-to-end walkthrough with screenshots](docs/case-study.md#end-to-end-walkthrough).

## Problem
Leadership gets three different revenue numbers because marketing, sales and finance use separate systems.
This platform ingests marketing, CRM, billing and product telemetry into one governed medallion model
(see [requirements](docs/requirements.md) and [architecture](docs/architecture.md)).

## Build log
| Phase | What | Status |
|---|---|---|
| 0 | Repo skeleton, requirements, architecture, first two decisions, naming conventions | done |
| 1 | Environment: workspaces, Git, deployment pipeline | partial: workspaces and Git in place; deployment pipeline in Phase 11 |
| 2 | Synthetic source data generated in Fabric (50-100M rows, deliberate mess) | done |
| 3 | Bronze: metadata-driven ingestion | done |
| 4 | Silver, with incremental load | done |
| 5 | Gold star schema and rerunnable load | built; data dictionary and views open |
| 6 | Orchestration | built: parameters, per-step failure paths, semantic model refresh, daily schedule; event trigger proven once (OneLake FileCreated via Activator started the pipeline) then removed; recovery test not done |
| 7 | Real-time | out of scope for this project |
| 8 | Security | RLS done; CLS and masking as definitions; no model RLS, no sensitivity label (tenant) |
| 9 | Semantic model | built: 18 relationships, 12 measures, validated, promoted |
| 10 to 12 | Per playbook | 10 skipped; 11 (feature branch to main, SQL database project of wh_gold, dev to prod deployment pipeline) and 12 todo |

## Results
Real numbers only, measured:
- Silver: all nine sources balanced (rows in = valid + quarantined); 82,946 of 4,921,393 usage events quarantined (1.7%).
- Incremental load: second Silver run read 0 new rows for the four incremental sources.
- Gold: 6 fact and 5 dimension tables (largest fact 1,261,912 rows); full load about 20 to 25 seconds; two runs gave identical counts and keys; all reconciliation checks to Silver pass (recognised revenue differs from billed by -0.22, rounding).
- Orchestration: full pipeline run 81db616f succeeded with every main-path activity complete and no failure box fired. Dev to prod promotion succeeded; prod holds structure only (deployment pipelines do not copy data).
- Event trigger: a file dropped in `Files/landing` produced a FileCreated event and an Activator action that started `pl_bronze_ingest` (screenshots in `docs/screenshots/`).
### Scope notes
- The landing zone is a simulated source. A real source would connect through a shortcut or a copy activity into Bronze (see decisions 002 and 003).
- Not done on purpose: Phase 10, real-time, model-level RLS, sensitivity label, masking applied (written only), failure-recovery test, prod data load.
