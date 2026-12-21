CREATE TABLE [Gold].[DimInsured] (
    [Insured_PK]           BIGINT        IDENTITY NOT NULL,
    [InsuredId]            VARCHAR (25)  NULL,
    [FirstName]            VARCHAR (50)  NULL,
    [LastName]             VARCHAR (50)  NULL,
    [FullName]             VARCHAR (100) NULL,
    [DateOfBirth]          DATE          NULL,
    [City]                 VARCHAR (50)  NULL,
    [ZipCode]              VARCHAR (15)  NULL,
    [HouseholdDriverCount] INT           NULL,
    [CustomerAsOf]         DATE          NULL
);


GO

ALTER TABLE [Gold].[DimInsured]
    ADD CONSTRAINT [PK_DimInsured] PRIMARY KEY NONCLUSTERED ([Insured_PK] ASC) NOT ENFORCED;


GO