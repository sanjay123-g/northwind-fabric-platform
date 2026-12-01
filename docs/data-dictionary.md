# Data dictionary: wh_gold

Generated from the SQL database project in `database_project/` (the deployed definition of `wh_gold`). Column lists and types come from the DDL. The one-line purposes are descriptions of what each table holds, based on its columns and the load procedure `gold.usp_load_gold`.

Row-level security: `security.region_policy` applies `security.fn_region_access(account_key)` as a filter predicate on six tables: `dim_account` and the five fact tables that carry `account_key` (`fact_invoice_line`, `fact_revenue_monthly`, `fact_usage_daily`, `fact_opportunity`, `fact_subscription`). `fact_ad_spend` has no `account_key` and is not filtered. A user sees an account only when `security.user_region` maps them to that account's sales rep region, or to `ALL`. Role: `gold_analyst_restricted`.

## Schema `gold`

### `gold.dim_account`

Account dimension with history (valid_from, valid_to, is_current). One row per account version.

| Column | Type | Nullable |
|---|---|---|
| account_key | BIGINT IDENTITY | no |
| account_id | VARCHAR (50) | yes |
| source_valid_from | DATE | yes |
| account_name | VARCHAR (200) | yes |
| industry | VARCHAR (50) | yes |
| country | VARCHAR (10) | yes |
| tier | VARCHAR (20) | yes |
| account_status | VARCHAR (20) | yes |
| owner | VARCHAR (50) | yes |
| sales_rep_key | BIGINT | yes |
| created_date | DATE | yes |
| acquisition_campaign_id | VARCHAR (50) | yes |
| acquisition_campaign_key | BIGINT | yes |
| valid_from | DATE | yes |
| valid_to | DATE | yes |
| is_current | INT | yes |

### `gold.dim_campaign`

Marketing campaign dimension.

| Column | Type | Nullable |
|---|---|---|
| campaign_key | BIGINT IDENTITY | no |
| campaign_id | VARCHAR (50) | yes |
| campaign_name | VARCHAR (200) | yes |
| channel | VARCHAR (50) | yes |
| start_date | DATE | yes |
| end_date | DATE | yes |
| budget | DECIMAL (18, 2) | yes |

### `gold.dim_date`

Calendar dimension keyed by date_key (int).

| Column | Type | Nullable |
|---|---|---|
| date_key | INT | no |
| full_date | DATE | no |
| year | INT | yes |
| quarter | INT | yes |
| month_number | INT | yes |
| month_name | VARCHAR (20) | yes |
| month_start_date | DATE | yes |
| year_month | VARCHAR (7) | yes |
| day_name | VARCHAR (20) | yes |
| is_weekend | INT | yes |

### `gold.dim_product`

Product dimension: plan and billing cadence.

| Column | Type | Nullable |
|---|---|---|
| product_key | BIGINT IDENTITY | no |
| plan | VARCHAR (50) | yes |
| billing_cadence | VARCHAR (20) | yes |

### `gold.dim_sales_rep`

Sales owner and region. Region drives row-level security.

| Column | Type | Nullable |
|---|---|---|
| sales_rep_key | BIGINT IDENTITY | no |
| owner | VARCHAR (50) | yes |
| region | VARCHAR (50) | yes |

### `gold.fact_ad_spend`

Ad spend, impressions and clicks per campaign per date.

| Column | Type | Nullable |
|---|---|---|
| campaign_key | BIGINT | yes |
| date_key | INT | yes |
| spend | DECIMAL (18, 2) | yes |
| impressions | BIGINT | yes |
| clicks | BIGINT | yes |

### `gold.fact_invoice_line`

One row per invoice line.

| Column | Type | Nullable |
|---|---|---|
| invoice_id | VARCHAR (50) | yes |
| line_id | VARCHAR (50) | yes |
| account_key | BIGINT | yes |
| product_key | BIGINT | yes |
| invoice_date_key | INT | yes |
| period_start | DATE | yes |
| period_end | DATE | yes |
| invoice_status | VARCHAR (20) | yes |
| is_void | INT | yes |
| product_name | VARCHAR (100) | yes |
| quantity | INT | yes |
| unit_price | DECIMAL (18, 2) | yes |
| line_amount | DECIMAL (18, 2) | yes |

### `gold.fact_opportunity`

One row per sales opportunity, with closed/won flags and cycle days.

| Column | Type | Nullable |
|---|---|---|
| opportunity_id | VARCHAR (50) | yes |
| account_key | BIGINT | yes |
| created_date_key | INT | yes |
| close_date_key | INT | yes |
| stage | VARCHAR (30) | yes |
| opportunity_type | VARCHAR (20) | yes |
| amount | DECIMAL (18, 2) | yes |
| is_closed | INT | yes |
| is_won | INT | yes |
| cycle_days | INT | yes |

### `gold.fact_revenue_monthly`

Invoice line amount recognised per month (days in month over days in period).

| Column | Type | Nullable |
|---|---|---|
| invoice_id | VARCHAR (50) | yes |
| line_id | VARCHAR (50) | yes |
| account_key | BIGINT | yes |
| product_key | BIGINT | yes |
| month_key | INT | yes |
| days_in_month | INT | yes |
| days_in_period | INT | yes |
| recognised_amount | DECIMAL (18, 4) | yes |

### `gold.fact_subscription`

One row per subscription, with status, seats and a derived end date.

| Column | Type | Nullable |
|---|---|---|
| subscription_id | VARCHAR (50) | yes |
| account_key | BIGINT | yes |
| product_key | BIGINT | yes |
| start_date_key | INT | yes |
| status | VARCHAR (20) | yes |
| is_cancelled | INT | yes |
| seats | INT | yes |
| last_change_type | VARCHAR (20) | yes |
| derived_end_date | DATE | yes |
| derived_end_date_key | INT | yes |

### `gold.fact_usage_daily`

Usage events summarised per account per day, with a count of late-arriving events.

| Column | Type | Nullable |
|---|---|---|
| account_key | BIGINT | yes |
| date_key | INT | yes |
| event_count | INT | yes |
| total_quantity | BIGINT | yes |
| active_users | INT | yes |
| late_event_count | INT | yes |

## Schema `ctl`

### `ctl.gold_reconciliation`

Reconciliation check values written per gold load run.

| Column | Type | Nullable |
|---|---|---|
| run_id | VARCHAR (50) | yes |
| run_ts | DATETIME2 (6) | yes |
| check_name | VARCHAR (200) | yes |
| value | DECIMAL (38, 2) | yes |

### `ctl.run_log`

One row per source per run: row counts, status and error message.

| Column | Type | Nullable |
|---|---|---|
| run_id | VARCHAR (100) | no |
| source_name | VARCHAR (100) | no |
| started_at | DATETIME2 (6) | no |
| finished_at | DATETIME2 (6) | yes |
| rows_read | BIGINT | yes |
| rows_written | BIGINT | yes |
| status | VARCHAR (20) | no |
| error_message | VARCHAR (2000) | yes |

### `ctl.source_config`

Config that drives ingestion: landing path, format, load type, watermark column, target table, ingest method.

| Column | Type | Nullable |
|---|---|---|
| source_name | VARCHAR (100) | no |
| source_system | VARCHAR (50) | no |
| landing_path | VARCHAR (300) | no |
| file_format | VARCHAR (20) | no |
| load_type | VARCHAR (20) | no |
| watermark_column | VARCHAR (100) | yes |
| watermark_type | VARCHAR (20) | yes |
| target_table | VARCHAR (100) | no |
| is_active | BIT | no |
| ingest_method | VARCHAR (30) | yes |

### `ctl.watermark`

Last processed watermark value per source.

| Column | Type | Nullable |
|---|---|---|
| source_name | VARCHAR (100) | no |
| watermark_value | VARCHAR (50) | no |
| last_run_id | VARCHAR (100) | yes |
| status | VARCHAR (20) | no |
| updated_at | DATETIME2 (6) | no |

## Schema `security`

### `security.user_region`

Maps a user name to a region (or ALL). Read by the row-level security function.

| Column | Type | Nullable |
|---|---|---|
| user_name | VARCHAR (256) | yes |
| region | VARCHAR (50) | yes |
