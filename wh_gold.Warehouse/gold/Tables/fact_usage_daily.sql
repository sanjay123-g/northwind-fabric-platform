CREATE TABLE [gold].[fact_usage_daily] (
    [account_key]      BIGINT NULL,
    [date_key]         INT    NULL,
    [event_count]      INT    NULL,
    [total_quantity]   BIGINT NULL,
    [active_users]     INT    NULL,
    [late_event_count] INT    NULL
);


GO