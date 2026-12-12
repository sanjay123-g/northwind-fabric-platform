# Naming conventions
Examples first; the rest follow the same pattern.

| Item | Pattern | Example |
|---|---|---|
| Lakehouse | lh_<layer> | lh_bronze, lh_silver |
| Warehouse | wh_<layer> | wh_gold |
| Notebook | nb_<purpose> | nb_silver_load, nb_bronze_loader |
| Pipeline | pl_<layer>_<role> | pl_bronze_ingest |
| Tables | <layer or role prefix>_<entity>, snake_case | brz_accounts, slv_invoices, fact_subscription |
| Audit columns (Bronze) | _batch_id, _ingested_at on all tables; _source_file on notebook loads | |
