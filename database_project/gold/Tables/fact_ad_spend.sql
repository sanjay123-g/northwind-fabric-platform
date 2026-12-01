CREATE TABLE [gold].[fact_ad_spend] (
    [campaign_key] BIGINT          NULL,
    [date_key]     INT             NULL,
    [spend]        DECIMAL (18, 2) NULL,
    [impressions]  BIGINT          NULL,
    [clicks]       BIGINT          NULL
);


GO