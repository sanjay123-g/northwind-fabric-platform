CREATE TABLE [gold].[fact_subscription] (
    [subscription_id]      VARCHAR (50) NULL,
    [account_key]          BIGINT       NULL,
    [product_key]          BIGINT       NULL,
    [start_date_key]       INT          NULL,
    [status]               VARCHAR (20) NULL,
    [is_cancelled]         INT          NULL,
    [seats]                INT          NULL,
    [last_change_type]     VARCHAR (20) NULL,
    [derived_end_date]     DATE         NULL,
    [derived_end_date_key] INT          NULL
);


GO