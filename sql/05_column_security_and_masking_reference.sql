-- 05_column_security_and_masking_reference.sql
-- STATUS: sections 1 and 2 (role and column-level grant) APPLIED to wh_gold on 2026-11-29 and verified from
-- sys.database_permissions (9 granted columns of fact_opportunity, no amount). Sections 3 and 4 (masking) are
-- DESIGNED, NOT APPLIED. Nothing is DEMONSTRATED with a restricted user: the trial has one identity, so the
-- role has no members. Statements follow Microsoft's Fabric Warehouse documentation (CLS and dynamic data masking).
-- Row-level security IS applied and tested: see 04_row_level_security.sql.
--
-- Design:
--   Column-level security (CLS): a role gold_analyst_restricted can read fact_opportunity but not the
--     deal amount column. CLS uses GRANT SELECT with a column list; only Microsoft Entra users and
--     groups are supported. Prefer roles over individuals.
--   Dynamic data masking (DDM): dim_account.account_name shows a partial value to users without UNMASK.
--     DDM masks by function (default, email, random, partial); admins and users with UNMASK see real data.
-- Notes:
--   * Power BI over Direct Lake on SQL falls back to DirectQuery when CLS applies; this project's model
--     uses Direct Lake on OneLake, which does not use the SQL endpoint for permission checks, so neither
--     CLS nor DDM filters model queries (same limit as RLS; see docs/case-study.md, Phase 8).
--   * Masking a column that the RLS predicate function reads is blocked by SCHEMABINDING; account_name is
--     not read by security.fn_region_access, so it is a safe candidate.
--   * Gold load procedure runs as the pipeline identity; keep that identity unrestricted.

-- 1. Role for restricted analysts (members would be Entra users or groups).
CREATE ROLE gold_analyst_restricted;
-- ALTER ROLE gold_analyst_restricted ADD MEMBER [<entra user or group>];

-- 2. CLS: grant every column of fact_opportunity except amount.
GRANT SELECT ON gold.fact_opportunity
    (opportunity_id, account_key, created_date_key, close_date_key, stage, opportunity_type,
     is_closed, is_won, cycle_days)
    TO gold_analyst_restricted;
-- Expected for a member: SELECT * FROM gold.fact_opportunity fails with "SELECT permission was denied
-- on the column 'amount'"; naming only the granted columns works.

-- 3. DDM: mask account_name (first 2 characters visible, rest replaced).
ALTER TABLE gold.dim_account
    ALTER COLUMN account_name ADD MASKED WITH (FUNCTION = 'partial(2,"XXXXXX",0)');
-- Expected for a member without UNMASK: account_name shows like 'NoXXXXXX'.

-- 4. Reveal real values to a trusted role only.
-- GRANT UNMASK ON gold.dim_account TO gold_analyst_unmasked;
