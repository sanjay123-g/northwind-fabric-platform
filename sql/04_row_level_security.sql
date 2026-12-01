-- 04_row_level_security.sql
-- Purpose: Phase 8 row-level security on wh_gold. Users see only fact/dim rows
--          for accounts owned by sales reps in their mapped region.
-- Design:  one inline TVF predicate (account_key -> dim_account -> dim_sales_rep.region)
--          reused by one security policy across six tables. Mapping table
--          security.user_region holds user -> region ('ALL' = no restriction).
-- Run:     each block as its own batch (CREATE SCHEMA / FUNCTION must be first in batch).
-- Proof:   region-count query: ALL -> 4 regions (52,712 invoice lines);
--          mapped to EMEA -> EMEA only. Screenshots in docs/screenshots.
-- Limits:  fact_ad_spend has no account/territory so it is not filtered.
--          Keep the load identity mapped to 'ALL': DELETE in usp_load_gold only
--          removes rows visible to the caller (filter predicates apply to DELETE).
--          Direct Lake on SQL falls back to DirectQuery for tables with RLS.
--          SCHEMABINDING: drop policy, then function, before altering bound tables.

-- Block 1
CREATE SCHEMA security;

-- Block 2
CREATE TABLE security.user_region (user_name VARCHAR(256), region VARCHAR(50));
INSERT INTO security.user_region VALUES (USER_NAME(), 'ALL');

-- Block 3
CREATE FUNCTION security.fn_region_access(@account_key BIGINT)
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN
    SELECT 1 AS allowed
    FROM gold.dim_account a
    JOIN gold.dim_sales_rep r ON r.sales_rep_key = a.sales_rep_key
    JOIN security.user_region ur ON (ur.region = r.region OR ur.region = 'ALL')
    WHERE a.account_key = @account_key
      AND ur.user_name = USER_NAME();

-- Block 4
CREATE SECURITY POLICY security.region_policy
    ADD FILTER PREDICATE security.fn_region_access(account_key) ON gold.fact_invoice_line,
    ADD FILTER PREDICATE security.fn_region_access(account_key) ON gold.fact_revenue_monthly,
    ADD FILTER PREDICATE security.fn_region_access(account_key) ON gold.fact_usage_daily,
    ADD FILTER PREDICATE security.fn_region_access(account_key) ON gold.fact_opportunity,
    ADD FILTER PREDICATE security.fn_region_access(account_key) ON gold.fact_subscription,
    ADD FILTER PREDICATE security.fn_region_access(account_key) ON gold.dim_account
    WITH (STATE = ON);

-- Test (switch mapping, rerun, restore)
-- UPDATE security.user_region SET region = 'EMEA' WHERE user_name = USER_NAME();
-- SELECT r.region, COUNT(*) AS invoice_lines
-- FROM gold.fact_invoice_line f
-- JOIN gold.dim_account a ON a.account_key = f.account_key
-- JOIN gold.dim_sales_rep r ON r.sales_rep_key = a.sales_rep_key
-- GROUP BY r.region ORDER BY r.region;
-- UPDATE security.user_region SET region = 'ALL' WHERE user_name = USER_NAME();
