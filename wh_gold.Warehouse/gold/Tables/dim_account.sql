CREATE TABLE [gold].[dim_account] (
    [account_key]              BIGINT        IDENTITY NOT NULL,
    [account_id]               VARCHAR (50)  NULL,
    [source_valid_from]        DATE          NULL,
    [account_name]             VARCHAR (200) NULL,
    [industry]                 VARCHAR (50)  NULL,
    [country]                  VARCHAR (10)  NULL,
    [tier]                     VARCHAR (20)  NULL,
    [account_status]           VARCHAR (20)  NULL,
    [owner]                    VARCHAR (50)  NULL,
    [sales_rep_key]            BIGINT        NULL,
    [created_date]             DATE          NULL,
    [acquisition_campaign_id]  VARCHAR (50)  NULL,
    [acquisition_campaign_key] BIGINT        NULL,
    [valid_from]               DATE          NULL,
    [valid_to]                 DATE          NULL,
    [is_current]               INT           NULL
);


GO