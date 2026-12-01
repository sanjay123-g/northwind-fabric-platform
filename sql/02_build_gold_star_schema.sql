-- Build the Gold star schema in wh_gold: schema, small dimensions, dim_account, seven fact tables, and Silver-to-Gold reconciliation
-- Run order: (0) CREATE SCHEMA alone once, (1) everything from section 1 down in one run. Sections 1 to 8 are rerunnable while building.
-- Sources are read from Silver through three-part names (lh_silver.dbo.<table>). Run date: 2026-11-29.

-- 0. Run this single statement on its own, once (CREATE SCHEMA must be alone in its batch):
-- CREATE SCHEMA gold;

-- 1. dim_date: one row per calendar day from 2025-01-01 to 2027-12-31 (1,095 days)
DROP TABLE IF EXISTS gold.dim_date;
CREATE TABLE gold.dim_date (
    date_key INT NOT NULL,                                       -- yyyymmdd, e.g. 20261121; stable, so facts can join on it
    full_date DATE NOT NULL,
    [year] INT, [quarter] INT, month_number INT,
    month_name VARCHAR(20), month_start_date DATE, year_month VARCHAR(7),
    day_name VARCHAR(20), is_weekend INT);
INSERT INTO gold.dim_date
SELECT CAST(YEAR(full_date) * 10000 + MONTH(full_date) * 100 + DAY(full_date) AS INT),
       full_date, YEAR(full_date), DATEPART(quarter, full_date), MONTH(full_date),
       DATENAME(month, full_date),
       DATEADD(day, 1 - DAY(full_date), full_date),              -- first day of this date's month
       CONVERT(VARCHAR(7), full_date, 23),                       -- yyyy-mm
       DATENAME(weekday, full_date),
       CASE WHEN DATENAME(weekday, full_date) IN ('Saturday', 'Sunday') THEN 1 ELSE 0 END
FROM (SELECT DATEADD(day, a.n + 10*b.n + 100*c.n + 1000*e.n, CAST('2025-01-01' AS DATE)) AS full_date
      FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS a(n)
      CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS b(n)
      CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS c(n)
      CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS e(n)
      WHERE a.n + 10*b.n + 100*c.n + 1000*e.n < 1095) AS x;

-- 2. dim_product: one row per plan and billing cadence found in Silver subscriptions
DROP TABLE IF EXISTS gold.dim_product;
CREATE TABLE gold.dim_product (product_key BIGINT IDENTITY, [plan] VARCHAR(50), billing_cadence VARCHAR(20));
INSERT INTO gold.dim_product ([plan], billing_cadence)
SELECT DISTINCT [plan], billing_cadence FROM lh_silver.dbo.slv_subscriptions;

-- 3. dim_sales_rep: the territory lookup for row-level security (owner to region; synthetic mapping)
DROP TABLE IF EXISTS gold.dim_sales_rep;
CREATE TABLE gold.dim_sales_rep (sales_rep_key BIGINT IDENTITY, owner VARCHAR(50), region VARCHAR(50));
INSERT INTO gold.dim_sales_rep (owner, region)
VALUES ('owner_a', 'North America West'), ('owner_b', 'North America East'),
       ('owner_c', 'EMEA'), ('owner_d', 'APAC'), ('owner_e', 'EMEA');

-- 4. dim_campaign: one row per marketing campaign
DROP TABLE IF EXISTS gold.dim_campaign;
CREATE TABLE gold.dim_campaign (campaign_key BIGINT IDENTITY, campaign_id VARCHAR(50), campaign_name VARCHAR(200),
                                channel VARCHAR(50), start_date DATE, end_date DATE, budget DECIMAL(18,2));
INSERT INTO gold.dim_campaign (campaign_id, campaign_name, channel, start_date, end_date, budget)
SELECT campaign_id, campaign_name, channel, start_date, end_date, budget FROM lh_silver.dbo.slv_campaigns;

-- 5. dim_account: Silver account history (SCD2) plus surrogate key, open-ended dates, rep key and campaign key
DROP TABLE IF EXISTS gold.dim_account;
CREATE TABLE gold.dim_account (
    account_key BIGINT IDENTITY,
    account_id VARCHAR(50), account_name VARCHAR(200), industry VARCHAR(50), country VARCHAR(10),
    tier VARCHAR(20), account_status VARCHAR(20), owner VARCHAR(50), sales_rep_key BIGINT,
    created_date DATE, acquisition_campaign_id VARCHAR(50), acquisition_campaign_key BIGINT,
    valid_from DATE, valid_to DATE, is_current INT);
INSERT INTO gold.dim_account
    (account_id, account_name, industry, country, tier, account_status, owner, sales_rep_key,
     created_date, acquisition_campaign_id, acquisition_campaign_key, valid_from, valid_to, is_current)
SELECT h.account_id, h.account_name, h.industry, h.country, h.tier, h.account_status, h.owner,
       r.sales_rep_key, h.created_date, h.acquisition_campaign_id, c.campaign_key,
       CASE WHEN h.valid_from = MIN(h.valid_from) OVER (PARTITION BY h.account_id)
            THEN CAST('1900-01-01' AS DATE) ELSE h.valid_from END,   -- earliest version is valid from the beginning of time
       ISNULL(h.valid_to, CAST('9999-12-31' AS DATE)),               -- open version is valid forever (valid_to is exclusive)
       CASE WHEN h.is_current = 1 THEN 1 ELSE 0 END
FROM lh_silver.dbo.slv_account_history h
LEFT JOIN gold.dim_sales_rep r ON r.owner = h.owner
LEFT JOIN gold.dim_campaign c ON c.campaign_id = h.acquisition_campaign_id;

-- 6. fact_invoice_line: one row per invoice line, keyed to the account version valid on the invoice date
DROP TABLE IF EXISTS gold.fact_invoice_line;
CREATE TABLE gold.fact_invoice_line (
    invoice_id VARCHAR(50), line_id VARCHAR(50), account_key BIGINT, product_key BIGINT,
    invoice_date_key INT, period_start DATE, period_end DATE, invoice_status VARCHAR(20), is_void INT,
    product_name VARCHAR(100), quantity INT, unit_price DECIMAL(18,2), line_amount DECIMAL(18,2));
INSERT INTO gold.fact_invoice_line
SELECT l.invoice_id, l.line_id, a.account_key, p.product_key,
       CAST(CONVERT(VARCHAR(8), i.invoice_date, 112) AS INT),
       COALESCE(l.period_start, i.period_start), COALESCE(l.period_end, i.period_end),
       i.status, CASE WHEN i.status = 'void' THEN 1 ELSE 0 END,
       l.product, l.quantity, CAST(l.unit_price AS DECIMAL(18,2)), CAST(l.amount AS DECIMAL(18,2))
FROM lh_silver.dbo.slv_invoice_lines l
JOIN lh_silver.dbo.slv_invoices i ON i.invoice_id = l.invoice_id
LEFT JOIN lh_silver.dbo.slv_subscriptions s ON s.subscription_id = i.subscription_id
LEFT JOIN gold.dim_product p ON p.[plan] = s.[plan] AND p.billing_cadence = s.billing_cadence
LEFT JOIN gold.dim_account a ON a.account_id = i.account_id
     AND i.invoice_date >= a.valid_from AND i.invoice_date < a.valid_to;

-- 7. fact_revenue_monthly: each non-void invoice line spread across the months of its billing period, by days
DROP TABLE IF EXISTS gold.fact_revenue_monthly;
CREATE TABLE gold.fact_revenue_monthly (
    invoice_id VARCHAR(50), line_id VARCHAR(50), account_key BIGINT, product_key BIGINT,
    month_key INT, days_in_month INT, days_in_period INT, recognised_amount DECIMAL(18,4));
INSERT INTO gold.fact_revenue_monthly
SELECT f.invoice_id, f.line_id, f.account_key, f.product_key,
       d.[year] * 10000 + d.month_number * 100 + 1,
       COUNT(*),
       DATEDIFF(day, f.period_start, f.period_end) + 1,
       CAST(f.line_amount * COUNT(*) / (DATEDIFF(day, f.period_start, f.period_end) + 1.0) AS DECIMAL(18,4))
FROM gold.fact_invoice_line f
JOIN gold.dim_date d ON d.full_date BETWEEN f.period_start AND f.period_end
WHERE f.is_void = 0
GROUP BY f.invoice_id, f.line_id, f.account_key, f.product_key, f.period_start, f.period_end, f.line_amount,
         d.[year], d.month_number;

-- 8. fact_usage_daily: one row per account per day (usage grain decision D1)
DROP TABLE IF EXISTS gold.fact_usage_daily;
CREATE TABLE gold.fact_usage_daily (
    account_key BIGINT, date_key INT, event_count INT, total_quantity BIGINT, active_users INT, late_event_count INT);
INSERT INTO gold.fact_usage_daily
SELECT a.account_key, CAST(CONVERT(VARCHAR(8), u.event_date, 112) AS INT),
       u.event_count, u.total_quantity, u.active_users, u.late_event_count
FROM (SELECT account_id, CAST(event_ts AS DATE) AS event_date,
             COUNT(*) AS event_count, SUM(CAST(quantity AS BIGINT)) AS total_quantity,
             COUNT(DISTINCT user_id) AS active_users,
             SUM(CASE WHEN CAST(event_ts AS DATE) < ingest_date THEN 1 ELSE 0 END) AS late_event_count
      FROM lh_silver.dbo.slv_usage_events
      GROUP BY account_id, CAST(event_ts AS DATE)) u
LEFT JOIN gold.dim_account a ON a.account_id = u.account_id
     AND u.event_date >= a.valid_from AND u.event_date < a.valid_to;

-- 9. fact_opportunity: one row per opportunity (single snapshot), with cycle length for closed deals
DROP TABLE IF EXISTS gold.fact_opportunity;
CREATE TABLE gold.fact_opportunity (
    opportunity_id VARCHAR(50), account_key BIGINT, created_date_key INT, close_date_key INT,
    stage VARCHAR(30), opportunity_type VARCHAR(20), amount DECIMAL(18,2),
    is_closed INT, is_won INT, cycle_days INT);
INSERT INTO gold.fact_opportunity
SELECT o.opportunity_id, a.account_key,
       CAST(CONVERT(VARCHAR(8), o.created_date, 112) AS INT), CAST(CONVERT(VARCHAR(8), o.close_date, 112) AS INT),
       o.stage, o.opportunity_type, o.amount,
       CASE WHEN o.stage IN ('Closed Won', 'Closed Lost') THEN 1 ELSE 0 END,
       CASE WHEN o.stage = 'Closed Won' THEN 1 ELSE 0 END,
       CASE WHEN o.stage IN ('Closed Won', 'Closed Lost') THEN DATEDIFF(day, o.created_date, o.close_date) END
FROM lh_silver.dbo.slv_opportunities o
LEFT JOIN gold.dim_account a ON a.account_id = o.account_id
     AND o.created_date >= a.valid_from AND o.created_date < a.valid_to
WHERE o.snapshot_date = (SELECT MAX(snapshot_date) FROM lh_silver.dbo.slv_opportunities);

-- 10. fact_ad_spend: one row per campaign per day
DROP TABLE IF EXISTS gold.fact_ad_spend;
CREATE TABLE gold.fact_ad_spend (
    campaign_key BIGINT, date_key INT, spend DECIMAL(18,2), impressions BIGINT, clicks BIGINT);
INSERT INTO gold.fact_ad_spend
SELECT c.campaign_key, CAST(CONVERT(VARCHAR(8), s.spend_date, 112) AS INT), s.spend, s.impressions, s.clicks
FROM lh_silver.dbo.slv_ad_spend s
LEFT JOIN gold.dim_campaign c ON c.campaign_id = s.campaign_id;

-- 11. fact_subscription: one row per subscription; cancelled ones get an end date from their last billed period
DROP TABLE IF EXISTS gold.fact_subscription;
CREATE TABLE gold.fact_subscription (
    subscription_id VARCHAR(50), account_key BIGINT, product_key BIGINT, start_date_key INT,
    status VARCHAR(20), is_cancelled INT, seats INT, last_change_type VARCHAR(20),
    derived_end_date DATE, derived_end_date_key INT);
INSERT INTO gold.fact_subscription
SELECT s.subscription_id, a.account_key, p.product_key, CAST(CONVERT(VARCHAR(8), s.start_date, 112) AS INT),
       s.status, CASE WHEN s.status = 'cancelled' THEN 1 ELSE 0 END, s.seats, s.last_change_type,
       CASE WHEN s.status = 'cancelled' THEN li.last_period_end END,
       CASE WHEN s.status = 'cancelled' THEN CAST(CONVERT(VARCHAR(8), li.last_period_end, 112) AS INT) END
FROM lh_silver.dbo.slv_subscriptions s
LEFT JOIN gold.dim_product p ON p.[plan] = s.[plan] AND p.billing_cadence = s.billing_cadence
LEFT JOIN gold.dim_account a ON a.account_id = s.account_id
     AND s.start_date >= a.valid_from AND s.start_date < a.valid_to
LEFT JOIN (SELECT subscription_id, MAX(period_end) AS last_period_end
           FROM lh_silver.dbo.slv_invoices WHERE status <> 'void' GROUP BY subscription_id) li
       ON li.subscription_id = s.subscription_id;

-- 12. Reconciliation: Gold must tie back to Silver; differences are listed, not hidden
SELECT 'dim_account rows vs slv_account_history (diff, expect 0)' AS check_name,
       CAST((SELECT COUNT(*) FROM gold.dim_account) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_account_history) AS DECIMAL(38,2)) AS n
UNION ALL SELECT 'accounts without exactly one current row (expect 0)',
       CAST((SELECT COUNT(*) FROM (SELECT account_id FROM gold.dim_account GROUP BY account_id HAVING SUM(is_current) <> 1) x) AS DECIMAL(38,2))
UNION ALL SELECT 'accounts with more than one version',
       CAST((SELECT COUNT(*) FROM (SELECT account_id FROM gold.dim_account GROUP BY account_id HAVING COUNT(*) > 1) m) AS DECIMAL(38,2))
UNION ALL SELECT 'fact_invoice_line rows vs slv_invoice_lines (diff, expect 0)',
       CAST((SELECT COUNT(*) FROM gold.fact_invoice_line) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_invoice_lines) AS DECIMAL(38,2))
UNION ALL SELECT 'non-void line amount: Gold minus Silver (expect 0)',
       CAST((SELECT SUM(line_amount) FROM gold.fact_invoice_line WHERE is_void = 0)
          - (SELECT SUM(CAST(l.amount AS DECIMAL(18,2))) FROM lh_silver.dbo.slv_invoice_lines l
             JOIN lh_silver.dbo.slv_invoices i ON i.invoice_id = l.invoice_id WHERE i.status <> 'void') AS DECIMAL(38,2))
UNION ALL SELECT 'recognised revenue minus non-void line amount (small = rounding)',
       CAST((SELECT SUM(recognised_amount) FROM gold.fact_revenue_monthly)
          - (SELECT SUM(line_amount) FROM gold.fact_invoice_line WHERE is_void = 0) AS DECIMAL(38,2))
UNION ALL SELECT 'non-void line amount minus non-void invoice totals (bad lines show here)',
       CAST((SELECT SUM(line_amount) FROM gold.fact_invoice_line WHERE is_void = 0)
          - (SELECT SUM(total_amount) FROM lh_silver.dbo.slv_invoices WHERE status <> 'void') AS DECIMAL(38,2))
UNION ALL SELECT 'usage events: Gold sum minus Silver count (expect 0)',
       CAST((SELECT SUM(event_count) FROM gold.fact_usage_daily) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_usage_events) AS DECIMAL(38,2))
UNION ALL SELECT 'opportunities: Gold minus Silver latest snapshot (expect 0)',
       CAST((SELECT COUNT(*) FROM gold.fact_opportunity)
          - (SELECT COUNT(*) FROM lh_silver.dbo.slv_opportunities WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM lh_silver.dbo.slv_opportunities)) AS DECIMAL(38,2))
UNION ALL SELECT 'ad_spend rows: Gold minus Silver (expect 0)',
       CAST((SELECT COUNT(*) FROM gold.fact_ad_spend) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_ad_spend) AS DECIMAL(38,2))
UNION ALL SELECT 'subscriptions: Gold minus Silver (expect 0)',
       CAST((SELECT COUNT(*) FROM gold.fact_subscription) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_subscriptions) AS DECIMAL(38,2))
UNION ALL SELECT 'fact rows with no account_key (all facts, expect 0)',
       CAST((SELECT COUNT(*) FROM gold.fact_invoice_line WHERE account_key IS NULL)
          + (SELECT COUNT(*) FROM gold.fact_usage_daily WHERE account_key IS NULL)
          + (SELECT COUNT(*) FROM gold.fact_opportunity WHERE account_key IS NULL)
          + (SELECT COUNT(*) FROM gold.fact_subscription WHERE account_key IS NULL) AS DECIMAL(38,2))
UNION ALL SELECT 'ad_spend rows with no campaign_key (expect 0)',
       CAST((SELECT COUNT(*) FROM gold.fact_ad_spend WHERE campaign_key IS NULL) AS DECIMAL(38,2));
