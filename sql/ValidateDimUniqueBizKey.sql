SELECT
    'Gold' LayerName, 'DimAgency' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.AgencyId) businessKey_rowCt
FROM [InsuranceDW].Gold.DimAgency d
UNION ALL
SELECT
    'Gold' LayerName, 'DimClaim' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.ClaimId) bk_rowCt
FROM [InsuranceDW].Gold.DimClaim d
UNION ALL
SELECT
    'Gold' LayerName, 'DimCoverage' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.CoverageCode) bk_rowCt
FROM [InsuranceDW].Gold.DimCoverage d

UNION ALL

SELECT
    'Gold' LayerName, 'DimDate' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.Date) bk_rowCt
FROM [InsuranceDW].Gold.DimDate d

UNION ALL

SELECT
    'Gold' LayerName, 'DimInsured' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.InsuredId) bk_rowCt
FROM [InsuranceDW].Gold.DimInsured d

UNION ALL

SELECT
    'Gold' LayerName, 'DimPolicy' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.PolicyId) bk_rowCt
FROM [InsuranceDW].Gold.DimPolicy d

UNION ALL

SELECT
    'Gold' LayerName, 'DimVehicle' TableName,
    COUNT(*) rowCt, COUNT(DISTINCT d.VehicleId) bk_rowCt
FROM [InsuranceDW].Gold.DimVehicle d;