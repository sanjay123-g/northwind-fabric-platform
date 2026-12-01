CREATE TABLE [gold].[fact_invoice_line] (
    [invoice_id]       VARCHAR (50)    NULL,
    [line_id]          VARCHAR (50)    NULL,
    [account_key]      BIGINT          NULL,
    [product_key]      BIGINT          NULL,
    [invoice_date_key] INT             NULL,
    [period_start]     DATE            NULL,
    [period_end]       DATE            NULL,
    [invoice_status]   VARCHAR (20)    NULL,
    [is_void]          INT             NULL,
    [product_name]     VARCHAR (100)   NULL,
    [quantity]         INT             NULL,
    [unit_price]       DECIMAL (18, 2) NULL,
    [line_amount]      DECIMAL (18, 2) NULL
);


GO