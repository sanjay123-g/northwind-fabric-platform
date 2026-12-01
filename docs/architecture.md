# Architecture

Medallion architecture on Microsoft Fabric: Bronze and Silver lakehouses, a Gold warehouse and a Direct Lake semantic model, orchestrated by one metadata-driven pipeline and promoted from dev to prod with a deployment pipeline.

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

## Components
- Workspaces: `nw-dev` and `nw-prod`, joined by the deployment pipeline `nw-pipeline`; `nw-dev` is connected to GitHub.
- Bronze lakehouse `lh_bronze`, Silver lakehouse `lh_silver`, Gold warehouse `wh_gold` (also holds the `ctl` control tables and the `security` objects).
- Pipeline `pl_bronze_ingest`; notebooks `nb_generate_data`, `nb_bronze_loader`, `nb_silver_load`, `nb_silver_test`; environment `env_nw`.
- Semantic model `sm_northwind_revenue` (Direct Lake on OneLake).
- Observability: Monitor hub run history, `ctl.run_log`, `slv_load_audit`, `slv_dq_results`, `ctl.gold_reconciliation`.

## Tables
- Bronze: 9 tables (campaigns, ad_spend, web_sessions, accounts, contacts, opportunities, subscriptions, invoices, usage events).
- Silver: typed and validated tables plus quarantine, watermark, load audit and data-quality result tables (15 `slv_*` tables).
- Gold: 6 facts and 5 dimensions; full column list in [data-dictionary.md](data-dictionary.md).
