SELECT
(select count(*) FROM Gold.DimAgency) AS AgencyRowCt,
(select count(*) FROM Gold.DimClaim) AS ClaimRowCt,
(select count(*) FROM Gold.DimCoverage) AS CovRowCt,
(select count(*) FROM Gold.DimDate) AS DateRowCt,
(select count(*) FROM Gold.DimInsured) AS InsuRowCt,
(select count(*) FROM Gold.DimPolicy) AS PolicyRowCt,
(select count(*) FROM Gold.DimVehicle) AS VehicleRowCt,
(select count(*) FROM Gold.FactClaimPayment) AS FClmPmtCt,
(select count(*) FROM Gold.FactPremiumTransaction) AS FPrmTrnCt
