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

GO