CREATE TABLE [ctl].[run_log] (
    [run_id]        VARCHAR (100)  NOT NULL,
    [source_name]   VARCHAR (100)  NOT NULL,
    [started_at]    DATETIME2 (6)  NOT NULL,
    [finished_at]   DATETIME2 (6)  NULL,
    [rows_read]     BIGINT         NULL,
    [rows_written]  BIGINT         NULL,
    [status]        VARCHAR (20)   NOT NULL,
    [error_message] VARCHAR (2000) NULL
);


GO