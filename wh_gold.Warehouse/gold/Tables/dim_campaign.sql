CREATE TABLE [gold].[dim_campaign] (
    [campaign_key]  BIGINT          IDENTITY NOT NULL,
    [campaign_id]   VARCHAR (50)    NULL,
    [campaign_name] VARCHAR (200)   NULL,
    [channel]       VARCHAR (50)    NULL,
    [start_date]    DATE            NULL,
    [end_date]      DATE            NULL,
    [budget]        DECIMAL (18, 2) NULL
);


GO