CREATE TABLE [Gold].[FactPremiumTransaction] (
    [PremiumTransaction_PK] BIGINT          NOT NULL,
    [Policy_FK]             BIGINT          NOT NULL,
    [PolicyInsured_FK]      BIGINT          NOT NULL,
    [Agency_FK]             BIGINT          NOT NULL,
    [Vehicle_FK]            BIGINT          NOT NULL,
    [VehicleInsured_FK]     BIGINT          NOT NULL,
    [Coverage_FK]           BIGINT          NOT NULL,
    [TransactionId]         VARCHAR (25)    NOT NULL,
    [TransactionType]       VARCHAR (25)    NOT NULL,
    [TransactionDate_FK]    INT             NOT NULL,
    [WrittenPremiumAmount]  DECIMAL (12, 2) NOT NULL,
    [FeeAmount]             DECIMAL (12, 2) NOT NULL,
    [CommissionAmount]      DECIMAL (12, 2) NOT NULL
);


GO