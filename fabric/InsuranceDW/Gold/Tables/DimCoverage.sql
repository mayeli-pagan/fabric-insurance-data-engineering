CREATE TABLE [Gold].[DimCoverage] (
    [Coverage_PK]   BIGINT       IDENTITY NOT NULL,
    [CoverageCode]  VARCHAR (50) NULL,
    [CoverageName]  VARCHAR (50) NULL,
    [CoverageGroup] VARCHAR (50) NULL
);


GO

ALTER TABLE [Gold].[DimCoverage]
    ADD CONSTRAINT [PK_DimCoverage] PRIMARY KEY NONCLUSTERED ([Coverage_PK] ASC) NOT ENFORCED;


GO