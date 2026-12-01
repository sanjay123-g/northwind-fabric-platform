CREATE TABLE [gold].[fact_opportunity] (
    [opportunity_id]   VARCHAR (50)    NULL,
    [account_key]      BIGINT          NULL,
    [created_date_key] INT             NULL,
    [close_date_key]   INT             NULL,
    [stage]            VARCHAR (30)    NULL,
    [opportunity_type] VARCHAR (20)    NULL,
    [amount]           DECIMAL (18, 2) NULL,
    [is_closed]        INT             NULL,
    [is_won]           INT             NULL,
    [cycle_days]       INT             NULL
);


GO