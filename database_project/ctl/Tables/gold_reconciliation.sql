CREATE TABLE [ctl].[gold_reconciliation] (
    [run_id]     VARCHAR (50)    NULL,
    [run_ts]     DATETIME2 (6)   NULL,
    [check_name] VARCHAR (200)   NULL,
    [value]      DECIMAL (38, 2) NULL
);


GO