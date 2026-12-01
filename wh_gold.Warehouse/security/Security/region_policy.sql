CREATE SECURITY POLICY [security].[region_policy]
    ADD FILTER PREDICATE [security].[fn_region_access]([account_key]) ON [gold].[fact_invoice_line],
    ADD FILTER PREDICATE [security].[fn_region_access]([account_key]) ON [gold].[fact_revenue_monthly],
    ADD FILTER PREDICATE [security].[fn_region_access]([account_key]) ON [gold].[fact_usage_daily],
    ADD FILTER PREDICATE [security].[fn_region_access]([account_key]) ON [gold].[fact_opportunity],
    ADD FILTER PREDICATE [security].[fn_region_access]([account_key]) ON [gold].[fact_subscription],
    ADD FILTER PREDICATE [security].[fn_region_access]([account_key]) ON [gold].[dim_account]
    WITH (STATE = ON);


GO