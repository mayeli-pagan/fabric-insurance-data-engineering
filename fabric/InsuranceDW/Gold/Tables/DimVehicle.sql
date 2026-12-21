CREATE TABLE [Gold].[DimVehicle] (
    [Vehicle_PK]        BIGINT       IDENTITY NOT NULL,
    [VehicleId]         VARCHAR (25) NULL,
    [InsuredId]         VARCHAR (25) NULL,
    [Make]              VARCHAR (50) NULL,
    [Model]             VARCHAR (50) NULL,
    [VehicleType]       VARCHAR (50) NULL,
    [AnnualMileageBand] VARCHAR (50) NULL,
    [GaragingStateCode] VARCHAR (15) NULL
);


GO

ALTER TABLE [Gold].[DimVehicle]
    ADD CONSTRAINT [PK_DimVehicle] PRIMARY KEY NONCLUSTERED ([Vehicle_PK] ASC) NOT ENFORCED;


GO