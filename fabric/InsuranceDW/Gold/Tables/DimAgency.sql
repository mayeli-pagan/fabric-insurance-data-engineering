CREATE TABLE [Gold].[DimAgency] (
    [Agency_PK]      BIGINT          IDENTITY NOT NULL,
    [AgencyId]       VARCHAR (25)    NULL,
    [AgencyName]     VARCHAR (50)    NULL,
    [City]           VARCHAR (50)    NULL,
    [StateCode]      VARCHAR (15)    NULL,
    [Channel]        VARCHAR (50)    NULL,
    [CommissionRate] DECIMAL (10, 2) NULL
);


GO

ALTER TABLE [Gold].[DimAgency]
    ADD CONSTRAINT [PK_DimAgency] PRIMARY KEY NONCLUSTERED ([Agency_PK] ASC) NOT ENFORCED;


GO