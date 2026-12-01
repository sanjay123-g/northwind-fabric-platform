CREATE TABLE [gold].[dim_product] (
    [product_key]     BIGINT       IDENTITY NOT NULL,
    [plan]            VARCHAR (50) NULL,
    [billing_cadence] VARCHAR (20) NULL
);


GO