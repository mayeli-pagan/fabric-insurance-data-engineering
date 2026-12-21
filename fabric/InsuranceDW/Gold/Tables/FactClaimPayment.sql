CREATE TABLE [Gold].[FactClaimPayment] (
    [ClaimPayment_PK]   BIGINT          NOT NULL,
    [Claim_FK]          BIGINT          NOT NULL,
    [Policy_FK]         BIGINT          NOT NULL,
    [PolicyInsured_FK]  BIGINT          NOT NULL,
    [Agency_FK]         BIGINT          NOT NULL,
    [Vehicle_FK]        BIGINT          NOT NULL,
    [VehicleInsured_FK] BIGINT          NOT NULL,
    [PaymentId]         VARCHAR (25)    NOT NULL,
    [PaymentDate_FK]    INT             NOT NULL,
    [PaymentType]       VARCHAR (50)    NOT NULL,
    [PaidAmount]        DECIMAL (12, 2) NOT NULL,
    [RecoveryAmount]    DECIMAL (12, 2) NOT NULL
);


GO