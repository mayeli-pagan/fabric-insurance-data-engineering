CREATE TABLE [Gold].[DimClaim] (
    [Claim_PK]              BIGINT          IDENTITY NOT NULL,
    [ClaimId]               VARCHAR (25)    NULL,
    [PolicyId]              VARCHAR (25)    NULL,
    [VehicleId]             VARCHAR (25)    NULL,
    [LossDate]              DATE            NULL,
    [ReportDate]            DATE            NULL,
    [ClaimStatus]           VARCHAR (50)    NULL,
    [CauseOfLoss]           VARCHAR (50)    NULL,
    [FaultIndicator]        VARCHAR (50)    NULL,
    [BodilyInjuryIndicator] CHAR (1)        NULL,
    [CaseReserveAmount]     DECIMAL (12, 2) NULL
);


GO

ALTER TABLE [Gold].[DimClaim]
    ADD CONSTRAINT [PK_DimClaim] PRIMARY KEY NONCLUSTERED ([Claim_PK] ASC) NOT ENFORCED;


GO