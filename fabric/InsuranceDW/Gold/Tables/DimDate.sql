CREATE TABLE [Gold].[DimDate] (
    [Date_PK]   INT          NOT NULL,
    [Date]      DATE         NULL,
    [Year]      INT          NULL,
    [Quarter]   INT          NULL,
    [Month]     INT          NULL,
    [Day]       INT          NULL,
    [MonthName] VARCHAR (50) NULL
);


GO