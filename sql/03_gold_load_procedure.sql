/*
  03_gold_load_procedure.sql  (warehouse: wh_gold)

  Purpose : rerunnable Gold load. Dimensions are MERGEd (surrogate keys stay stable);
            the seven fact tables are fully reloaded from Silver inside one transaction;
            12 reconciliation checks are logged to ctl.gold_reconciliation per run.
  Design  : decisions/004-gold-design-analysis.md (D6 changed: full reload, not windowed
            delete-and-insert, because the whole build runs in ~20-25 s).
  Proven  : run twice -> identical row counts and identical dimension key sums (idempotent);
            all "(expect 0)" reconciliation checks = 0; recognised revenue vs billed = -0.22 (rounding).
  Run     : PART 1 once (alone), then PART 2 (CREATE OR ALTER PROCEDURE must be the first
            statement in its batch). Execute with:  EXEC gold.usp_load_gold @run_id = '<label>';
  Note    : Fabric IDENTITY keys are unique BIGINTs starting from a very large base; never use
            them for display or ordering, and sum them as DECIMAL(38,0) (BIGINT SUM overflows).
*/

-- ===== PART 1: setup tables (run once, on its own) =====
-- DROP TABLE IF EXISTS ctl.gold_reconciliation;
-- CREATE TABLE ctl.gold_reconciliation (run_id VARCHAR(50), run_ts DATETIME2(6), check_name VARCHAR(200), value DECIMAL(38,2));
--
-- DROP TABLE IF EXISTS gold.dim_account;
-- CREATE TABLE gold.dim_account (
--     account_key BIGINT IDENTITY,
--     account_id VARCHAR(50), source_valid_from DATE,
--     account_name VARCHAR(200), industry VARCHAR(50), country VARCHAR(10),
--     tier VARCHAR(20), account_status VARCHAR(20), owner VARCHAR(50), sales_rep_key BIGINT,
--     created_date DATE, acquisition_campaign_id VARCHAR(50), acquisition_campaign_key BIGINT,
--     valid_from DATE, valid_to DATE, is_current INT);

-- ===== PART 2: the procedure (run on its own) =====
CREATE OR ALTER PROCEDURE gold.usp_load_gold @run_id VARCHAR(50) = 'manual'
AS
BEGIN
    -- Dimensions: MERGE keeps existing surrogate keys stable (insert new rows, update changed ones)
    MERGE gold.dim_product AS t
    USING (SELECT DISTINCT [plan], billing_cadence FROM lh_silver.dbo.slv_subscriptions) AS s
       ON t.[plan] = s.[plan] AND t.billing_cadence = s.billing_cadence
    WHEN NOT MATCHED THEN INSERT ([plan], billing_cadence) VALUES (s.[plan], s.billing_cadence);

    MERGE gold.dim_sales_rep AS t
    USING (VALUES ('owner_a', 'North America West'), ('owner_b', 'North America East'),
                  ('owner_c', 'EMEA'), ('owner_d', 'APAC'), ('owner_e', 'EMEA')) AS s(owner, region)
       ON t.owner = s.owner
    WHEN MATCHED AND t.region <> s.region THEN UPDATE SET region = s.region
    WHEN NOT MATCHED THEN INSERT (owner, region) VALUES (s.owner, s.region);

    MERGE gold.dim_campaign AS t
    USING lh_silver.dbo.slv_campaigns AS s ON t.campaign_id = s.campaign_id
    WHEN MATCHED THEN UPDATE SET campaign_name = s.campaign_name, channel = s.channel,
                                 start_date = s.start_date, end_date = s.end_date, budget = s.budget
    WHEN NOT MATCHED THEN INSERT (campaign_id, campaign_name, channel, start_date, end_date, budget)
         VALUES (s.campaign_id, s.campaign_name, s.channel, s.start_date, s.end_date, s.budget);

    MERGE gold.dim_account AS t
    USING (SELECT h.account_id, h.valid_from AS source_valid_from, h.account_name, h.industry, h.country,
                  h.tier, h.account_status, h.owner, r.sales_rep_key, h.created_date,
                  h.acquisition_campaign_id, c.campaign_key AS acquisition_campaign_key,
                  CASE WHEN h.valid_from = MIN(h.valid_from) OVER (PARTITION BY h.account_id)
                       THEN CAST('1900-01-01' AS DATE) ELSE h.valid_from END AS valid_from,
                  ISNULL(h.valid_to, CAST('9999-12-31' AS DATE)) AS valid_to,
                  CASE WHEN h.is_current = 1 THEN 1 ELSE 0 END AS is_current
           FROM lh_silver.dbo.slv_account_history h
           LEFT JOIN gold.dim_sales_rep r ON r.owner = h.owner
           LEFT JOIN gold.dim_campaign c ON c.campaign_id = h.acquisition_campaign_id) AS s
       ON t.account_id = s.account_id AND t.source_valid_from = s.source_valid_from
    WHEN MATCHED THEN UPDATE SET account_name = s.account_name, industry = s.industry, country = s.country,
         tier = s.tier, account_status = s.account_status, owner = s.owner, sales_rep_key = s.sales_rep_key,
         created_date = s.created_date, acquisition_campaign_id = s.acquisition_campaign_id,
         acquisition_campaign_key = s.acquisition_campaign_key, valid_from = s.valid_from,
         valid_to = s.valid_to, is_current = s.is_current
    WHEN NOT MATCHED THEN INSERT (account_id, source_valid_from, account_name, industry, country, tier,
         account_status, owner, sales_rep_key, created_date, acquisition_campaign_id,
         acquisition_campaign_key, valid_from, valid_to, is_current)
         VALUES (s.account_id, s.source_valid_from, s.account_name, s.industry, s.country, s.tier,
         s.account_status, s.owner, s.sales_rep_key, s.created_date, s.acquisition_campaign_id,
         s.acquisition_campaign_key, s.valid_from, s.valid_to, s.is_current);

    -- Facts: full reload from Silver inside one transaction
    BEGIN TRANSACTION;

    DELETE FROM gold.fact_invoice_line;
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

    DELETE FROM gold.fact_revenue_monthly;
    INSERT INTO gold.fact_revenue_monthly
    SELECT f.invoice_id, f.line_id, f.account_key, f.product_key,
           d.[year] * 10000 + d.month_number * 100 + 1, COUNT(*),
           DATEDIFF(day, f.period_start, f.period_end) + 1,
           CAST(f.line_amount * COUNT(*) / (DATEDIFF(day, f.period_start, f.period_end) + 1.0) AS DECIMAL(18,4))
    FROM gold.fact_invoice_line f
    JOIN gold.dim_date d ON d.full_date BETWEEN f.period_start AND f.period_end
    WHERE f.is_void = 0
    GROUP BY f.invoice_id, f.line_id, f.account_key, f.product_key, f.period_start, f.period_end, f.line_amount,
             d.[year], d.month_number;

    DELETE FROM gold.fact_usage_daily;
    INSERT INTO gold.fact_usage_daily
    SELECT a.account_key, CAST(CONVERT(VARCHAR(8), u.event_date, 112) AS INT),
           u.event_count, u.total_quantity, u.active_users, u.late_event_count
    FROM (SELECT account_id, CAST(event_ts AS DATE) AS event_date, COUNT(*) AS event_count,
                 SUM(CAST(quantity AS BIGINT)) AS total_quantity, COUNT(DISTINCT user_id) AS active_users,
                 SUM(CASE WHEN CAST(event_ts AS DATE) < ingest_date THEN 1 ELSE 0 END) AS late_event_count
          FROM lh_silver.dbo.slv_usage_events GROUP BY account_id, CAST(event_ts AS DATE)) u
    LEFT JOIN gold.dim_account a ON a.account_id = u.account_id
         AND u.event_date >= a.valid_from AND u.event_date < a.valid_to;

    DELETE FROM gold.fact_opportunity;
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

    DELETE FROM gold.fact_ad_spend;
    INSERT INTO gold.fact_ad_spend
    SELECT c.campaign_key, CAST(CONVERT(VARCHAR(8), s.spend_date, 112) AS INT), s.spend, s.impressions, s.clicks
    FROM lh_silver.dbo.slv_ad_spend s
    LEFT JOIN gold.dim_campaign c ON c.campaign_id = s.campaign_id;

    DELETE FROM gold.fact_subscription;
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

    COMMIT TRANSACTION;

    -- Reconciliation: keep every check with run id and time
    INSERT INTO ctl.gold_reconciliation (run_id, run_ts, check_name, value)
    SELECT @run_id, GETUTCDATE(), r.check_name, r.n
    FROM (
        SELECT 'dim_account rows minus slv_account_history (expect 0)' AS check_name,
               CAST((SELECT COUNT(*) FROM gold.dim_account) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_account_history) AS DECIMAL(38,2)) AS n
        UNION ALL SELECT 'accounts without exactly one current row (expect 0)',
               CAST((SELECT COUNT(*) FROM (SELECT account_id FROM gold.dim_account GROUP BY account_id HAVING SUM(is_current) <> 1) x) AS DECIMAL(38,2))
        UNION ALL SELECT 'fact_invoice_line rows minus slv_invoice_lines (expect 0)',
               CAST((SELECT COUNT(*) FROM gold.fact_invoice_line) - (SELECT COUNT(*) FROM lh_silver.dbo.slv_invoice_lines) AS DECIMAL(38,2))
        UNION ALL SELECT 'non-void line amount: Gold minus Silver (expect 0)',
               CAST((SELECT SUM(line_amount) FROM gold.fact_invoice_line WHERE is_void = 0)
                  - (SELECT SUM(CAST(l.amount AS DECIMAL(18,2))) FROM lh_silver.dbo.slv_invoice_lines l
                     JOIN lh_silver.dbo.slv_invoices i ON i.invoice_id = l.invoice_id WHERE i.status <> 'void') AS DECIMAL(38,2))
        UNION ALL SELECT 'recognised revenue minus non-void line amount (small = rounding)',
               CAST((SELECT SUM(recognised_amount) FROM gold.fact_revenue_monthly)
                  - (SELECT SUM(line_amount) FROM gold.fact_invoice_line WHERE is_void = 0) AS DECIMAL(38,2))
        UNION ALL SELECT 'non-void line amount minus non-void invoice totals (expect 0)',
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
        UNION ALL SELECT 'fact rows with no account_key (expect 0)',
               CAST((SELECT COUNT(*) FROM gold.fact_invoice_line WHERE account_key IS NULL)
                  + (SELECT COUNT(*) FROM gold.fact_usage_daily WHERE account_key IS NULL)
                  + (SELECT COUNT(*) FROM gold.fact_opportunity WHERE account_key IS NULL)
                  + (SELECT COUNT(*) FROM gold.fact_subscription WHERE account_key IS NULL) AS DECIMAL(38,2))
        UNION ALL SELECT 'ad_spend rows with no campaign_key (expect 0)',
               CAST((SELECT COUNT(*) FROM gold.fact_ad_spend WHERE campaign_key IS NULL) AS DECIMAL(38,2))
    ) r;
END;
