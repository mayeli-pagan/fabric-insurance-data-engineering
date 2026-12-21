CREATE TABLE [Gold].[DimPolicy] (
    [Policy_PK]      BIGINT       IDENTITY NOT NULL,
    [PolicyId]       VARCHAR (25) NULL,
    [InsuredId]      VARCHAR (25) NULL,
    [AgencyId]       VARCHAR (25) NULL,
    [EffectiveDate]  DATE         NULL,
    [ExpirationDate] DATE         NULL,
    [PolicyStatus]   VARCHAR (50) NULL,
    [TermMonths]     INT          NULL,
    [PaymentPlan]    VARCHAR (50) NULL,
    [RiskTier]       VARCHAR (50) NULL
);


GO

ALTER TABLE [Gold].[DimPolicy]
    ADD CONSTRAINT [PK_DimPolicy] PRIMARY KEY NONCLUSTERED ([Policy_PK] ASC) NOT ENFORCED;


GO