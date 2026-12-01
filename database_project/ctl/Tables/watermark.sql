CREATE TABLE [ctl].[watermark] (
    [source_name]     VARCHAR (100) NOT NULL,
    [watermark_value] VARCHAR (50)  NOT NULL,
    [last_run_id]     VARCHAR (100) NULL,
    [status]          VARCHAR (20)  NOT NULL,
    [updated_at]      DATETIME2 (6) NOT NULL
);


GO