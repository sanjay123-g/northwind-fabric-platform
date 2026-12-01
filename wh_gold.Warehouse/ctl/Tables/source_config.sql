CREATE TABLE [ctl].[source_config] (
    [source_name]      VARCHAR (100) NOT NULL,
    [source_system]    VARCHAR (50)  NOT NULL,
    [landing_path]     VARCHAR (300) NOT NULL,
    [file_format]      VARCHAR (20)  NOT NULL,
    [load_type]        VARCHAR (20)  NOT NULL,
    [watermark_column] VARCHAR (100) NULL,
    [watermark_type]   VARCHAR (20)  NULL,
    [target_table]     VARCHAR (100) NOT NULL,
    [is_active]        BIT           NOT NULL,
    [ingest_method]    VARCHAR (30)  NULL
);


GO