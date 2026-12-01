CREATE TABLE [gold].[fact_revenue_monthly] (
    [invoice_id]        VARCHAR (50)    NULL,
    [line_id]           VARCHAR (50)    NULL,
    [account_key]       BIGINT          NULL,
    [product_key]       BIGINT          NULL,
    [month_key]         INT             NULL,
    [days_in_month]     INT             NULL,
    [days_in_period]    INT             NULL,
    [recognised_amount] DECIMAL (18, 4) NULL
);


GO