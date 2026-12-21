-- SQL Dialect: Spark SQL
-- Execution Context: Insurance_LH Lakehouse
-- Purpose: Validate Bronze-to-Silver row count reconciliation.
SELECT 'Agencies' AS tableName,
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`agencies`) AS BronzeCt,
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`agency`) AS SilverCt

UNION ALL
SELECT 'Claim Payments',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`claimPayments`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`claimPayments`)

UNION ALL
SELECT 'Claims',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`claims`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`claims`)

UNION ALL
SELECT 'Coverage Reference',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`coverageReference`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`coverageReference`)

UNION ALL
SELECT 'Insureds',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`insureds`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`insureds`)

UNION ALL
SELECT 'Policies',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`policies`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`policies`)

UNION ALL
SELECT 'Policy Coverages',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`policyCoverages`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`policyCoverages`)

UNION ALL
SELECT 'Premium Transactions',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`premiumTransactions`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`premiumTransactions`)

UNION ALL
SELECT 'Vehicles',
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`vehicles`),
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Silver`.`vehicles`)

UNION ALL
SELECT 'Error Logging' AS tableName,
    (SELECT COUNT(*) FROM `Portfolio_Fabric_Insurance`.`Insurance_LH`.`Bronze`.`errorLogging`), 0