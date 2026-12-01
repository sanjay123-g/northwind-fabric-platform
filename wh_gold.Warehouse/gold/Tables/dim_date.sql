CREATE TABLE [gold].[dim_date] (
    [date_key]         INT          NOT NULL,
    [full_date]        DATE         NOT NULL,
    [year]             INT          NULL,
    [quarter]          INT          NULL,
    [month_number]     INT          NULL,
    [month_name]       VARCHAR (20) NULL,
    [month_start_date] DATE         NULL,
    [year_month]       VARCHAR (7)  NULL,
    [day_name]         VARCHAR (20) NULL,
    [is_weekend]       INT          NULL
);


GO