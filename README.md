# Insurance Data Engineering with Microsoft Fabric

An end-to-end property and casualty (P&C) insurance data engineering portfolio project demonstrating how raw transactional data can be ingested, cleansed, reconciled and transformed into a dimensional data warehouse using Microsoft Fabric.

**Project status:** Version 1.0 — development complete, with a successful end-to-end pipeline execution on December 20, 2026.

This independent project applies established enterprise ETL and dimensional modeling principles to a modern cloud data engineering platform. All source data is synthetic and intended for portfolio and demonstration purposes.

## Architecture

![End-to-end Fabric insurance data engineering architecture](docs/architecture.png)

The solution implements a medallion architecture: Bronze and Silver reside in the `Insurance_LH` Lakehouse; Gold resides in the `InsuranceDW` Warehouse. The Fabric pipeline coordinates ingestion, transformation, dimension loading and fact loading using success-based dependencies.

| Layer | Processing | Output |
| --- | --- | --- |
| Source | Nine insurance CSV files in Lakehouse Files | Synthetic operational data |
| Bronze | Fabric Copy Job, full-copy ingestion | Nine raw Delta tables |
| Silver | PySpark DataFrames and Spark SQL | Nine prepared Delta tables and a generated calendar |
| Gold | Dataflow Gen2 and PySpark Warehouse connector | Seven dimensions and two transaction-level facts |

The Silver notebook also records data quality exceptions in a separate Bronze Delta table.

## Technology stack

- Microsoft Fabric Lakehouse, OneLake and Delta Lake
- Fabric Data Factory: Copy Job, Dataflow Gen2 (CI/CD) and Data Pipeline
- Apache Spark, PySpark, Spark SQL
- Fabric Warehouse, T-SQL and the Spark Warehouse connector (`synapsesql`)
- Dimensional modeling, surrogate keys and role-playing dimensions
- Azure DevOps and Git source control

## Business objective

Insurance operational datasets span agencies, insureds, policies, vehicles, coverage, premiums, claims and payments. The project brings these entities together into a consistent analytical foundation for questions about written premium, commissions, fees, claim payments and recoveries. The warehouse is the delivery layer; a Power BI report or semantic model is intentionally outside the scope of Version 1.0.

## Fabric workspace inventory

Workspace: `Portfolio_Fabric_Insurance` (Insurance folder)

| Item | Purpose |
| --- | --- |
| `Insurance_LH` | Lakehouse containing source files, Bronze and Silver schemas, and its SQL analytics endpoint |
| `Bronze_CopyJob_Import` | Loads the source CSV files into Bronze Delta tables |
| `Silver_Notebook` | Cleansing, type conversion, deduplication, exception logging and calendar generation |
| `Gold_DF_DimLoad` | Loads the seven Gold warehouse dimensions |
| `Gold_Notebook` | Resolves dimensional keys and loads both Gold facts |
| `InsuranceDW` | Dimensional data warehouse containing the Gold schema |
| `IngestData_Pipeline` | Orchestrates the four processing activities |

## Bronze and Silver: ingestion and data quality

The Copy Job ingests the nine CSV sources into Bronze. Silver applies explicit column mappings and data type conversions, standardizes column names, derives insured full names, handles missing ZIP codes, checks business-key duplicates and identifies claim payments without a matching claim.

The generated calendar spans the minimum and maximum observed dates across policies, premium transactions, claims and claim payments, with one row per calendar date.

### Source-to-Silver reconciliation

| Source file | Bronze table | Silver table | Bronze | Silver |
| --- | --- | --- | ---: | ---: |
| agencies.csv | agencies | agency | 12 | 12 |
| claim_payments.csv | claimPayments | claimPayments | 115 | 114 |
| claims.csv | claims | claims | 78 | 78 |
| coverage_reference.csv | coverageReference | coverageReference | 7 | 7 |
| insureds.csv | insureds | insureds | 80 | 80 |
| policies.csv | policies | policies | 120 | 120 |
| policy_coverages.csv | policyCoverages | policyCoverages | 650 | 650 |
| premium_transactions.csv | premiumTransactions | premiumTransactions | 722 | 721 |
| vehicles.csv | vehicles | vehicles | 114 | 114 |
| **Total** | | | **1,898** | **1,896** |

Counts exclude the error log and generated calendar. The Bronze ingestion completed all nine copy operations. The two-record difference between Bronze and Silver is accounted for by logged data quality exceptions.

![Bronze-to-Silver row count validation](docs/screenshots/2_Validation_BronzeSilverRowCounts.png)

### Exception handling and lineage

The Silver notebook creates and populates `Bronze.errorLogging` with an error identifier, date, type, source table, record key, diagnostic message, batch ID, ingestion timestamp and source filename.

The demonstrated dataset contains two exceptions:

| Exception | Source | Record key | Handling |
| --- | --- | --- | --- |
| Duplicate record | premiumTransactions | T0000012 | Duplicate transaction excluded from clean data; key logged |
| Orphan record | claimPayments | C999999 | Payment with an unmatched claim excluded from clean data; key logged |

![Data quality exception log](docs/screenshots/3_ErrorLogging_BronzeEntries.png)

## Gold: dimensional data warehouse

The warehouse organizes data into two transaction-level facts sharing conformed dimensions. The dimension loading design is intended to demonstrate current-state (SCD Type 1) modeling. Historical dimension versions and attribute-change validation are outside this release.

![Gold logical dimensional model](docs/dimensional_model.png)

### Dimensions

| Dimension | Business entity / grain | Rows | Distinct business keys |
| --- | --- | ---: | ---: |
| DimAgency | One agency | 12 | 12 |
| DimClaim | One claim | 78 | 78 |
| DimCoverage | One coverage code | 7 | 7 |
| DimDate | One calendar date | 866 | 866 |
| DimInsured | One insured | 80 | 80 |
| DimPolicy | One policy | 120 | 120 |
| DimVehicle | One vehicle | 114 | 114 |
| **Total** | | **1,277** | **1,277** |

All seven dimension business-key checks passed: each table's total row count equals its distinct business-key count. This demonstrates uniqueness and non-nullness for the tested business-key expressions in the observed dataset.

Coverage attributes are modeled at the coverage-code grain, while policy-specific coverage information remains in the Silver policy coverage dataset.

### Facts and measures

| Fact table | Intended grain / business key | Measures |
| --- | --- | --- |
| FactClaimPayment | One claim payment / `PaymentId` | PaidAmount, RecoveryAmount |
| FactPremiumTransaction | One premium transaction / `TransactionId` | WrittenPremiumAmount, FeeAmount, CommissionAmount |

**Claim payment loading:** The Gold notebook reads Silver claim payments and resolves claim, policy, agency, vehicle and insured surrogate keys through business-key joins to the warehouse dimensions. It identifies distinct claim IDs before performing claim-level lookups, then joins the resulting lookups back to payment transactions.

**Premium transaction loading:** The notebook reads Silver premium transactions and policy coverages. It uses `PolicyCoverageId` to associate transactions with policy, vehicle and coverage business keys, resolves the corresponding dimension surrogate keys, then joins back to the transactions.

Both facts use `DimInsured` twice, in the policy-insured and vehicle-insured roles. Payment and transaction dates use integer keys in `yyyyMMdd` format for the logical association with the date dimension. The notebook generates BIGINT fact surrogate keys using `ROW_NUMBER` ordered by the transaction business key and writes to the Warehouse using the Fabric Spark connector in append mode.

The dimensional diagram describes logical relationships inferred from the fact load code, not enforced database constraints. The date-dimension key column name is omitted because its warehouse DDL was not supplied for this documentation.

### Monetary reconciliation

Five Silver-to-Gold aggregate monetary checks produced identical results.

| Measure | Silver | Gold | Difference |
| --- | ---: | ---: | ---: |
| Claim payments | $391,702.46 | $391,702.46 | $0.00 |
| Recoveries | $7,389.21 | $7,389.21 | $0.00 |
| Written premium | $101,926.60 | $101,926.60 | $0.00 |
| Fees | $4,755.00 | $4,755.00 | $0.00 |
| Commissions | $13,981.04 | $13,981.04 | $0.00 |

![Claim payment and recovery reconciliation](docs/screenshots/6_Validation_GoldClaimMeasures.png)

![Premium, fee and commission reconciliation](docs/screenshots/7_Validation_GoldPremiumMeasures.png)

The Silver counts provide expected transaction-grain fact counts of 114 claim payments and 721 premium transactions, assuming the dimension lookups preserve all clean transactions. Actual Gold fact row counts, exhaustive foreign-key integrity and fact-key uniqueness are not independently established by the supplied validation screenshots. Aggregate reconciliation is evidence of measure preservation, not a substitute for those checks.

## Orchestration and execution evidence

`IngestData_Pipeline` runs the activities sequentially with success-based dependencies:

1. Bronze Copy Job — ingest the nine source datasets.
2. Silver notebook — transform and validate records.
3. Gold Dataflow Gen2 — populate warehouse dimensions.
4. Gold notebook — populate both fact tables.

The recorded execution on December 20, 2026 succeeded for all four activities, with an elapsed time of approximately five minutes.

| Activity | Observed duration | Result |
| --- | ---: | --- |
| Bronze Load - Copy Source csvs | 1m 1s | Succeeded |
| Silver Load | 2m 6s | Succeeded |
| Gold Dataflow | 1m 5s | Succeeded |
| Gold Notebook | 51s | Succeeded |

![Successful pipeline execution](docs/screenshots/4_ETL_Pipeline.png)

## Repository guide

The repository is a curated snapshot of the Fabric development project, supplemented with synthetic source data and validation evidence.

| Path | Contents |
| --- | --- |
| [data/](data/) | Nine synthetic source CSV files and data-use note |
| [notebooks/Silver_Notebook.Notebook/](notebooks/Silver_Notebook.Notebook/) | Fabric notebook source and metadata |
| [notebooks/Gold_Notebook.Notebook/](notebooks/Gold_Notebook.Notebook/) | Fabric notebook source and metadata |
| [fabric/Bronze_CopyJob_Import.CopyJob/](fabric/Bronze_CopyJob_Import.CopyJob/) | Copy Job definition |
| [fabric/Gold_DF_DimLoad.Dataflow/](fabric/Gold_DF_DimLoad.Dataflow/) | Dimension load definition |
| [fabric/IngestData_Pipeline.DataPipeline/](fabric/IngestData_Pipeline.DataPipeline/) | Pipeline definition |
| [fabric/Insurance_LH.Lakehouse/](fabric/Insurance_LH.Lakehouse/) | Lakehouse definition |
| [fabric/InsuranceDW.Warehouse/](fabric/InsuranceDW.Warehouse/) | Warehouse definition and schema artifacts |
| [sql/](sql/) | Spark SQL and T-SQL validation and development scripts |
| [docs/](docs/) | Architecture, dimensional model and execution screenshots |

### SQL scripts

| Script | Dialect | Purpose |
| --- | --- | --- |
| [ValidateSilverInsertedRowCounts.sql](sql/ValidateSilverInsertedRowCounts.sql) | Spark SQL | Bronze-to-Silver row counts |
| [SelectGoldTableCounts.sql](sql/SelectGoldTableCounts.sql) | T-SQL | Gold table row counts |
| [ValidateDimUniqueBizKey.sql](sql/ValidateDimUniqueBizKey.sql) | T-SQL | Dimension business-key uniqueness |
| [ValidateGoldMeasures.sql](sql/ValidateGoldMeasures.sql) | T-SQL | Silver-to-Gold monetary reconciliation |
| [TruncGoldTables.sql](sql/TruncGoldTables.sql) | T-SQL | Development reset utility; destructive, not a validation query |

### Additional execution evidence

- [Source CSV inventory](docs/screenshots/1_SourceCSVFiles_BronzeData.png)
- [Gold dimension row counts](docs/screenshots/5_Validation_GoldRowCounts.png)
- [Gold dimension business-key validation](docs/screenshots/7b_Validation_GoldDimBusinessKeys.png)
- [Bronze table inventory](docs/screenshots/8_LH_BronzeLayer.png)
- [Silver table inventory](docs/screenshots/9_LH_SilverLayer.png)
- [Gold dimension and fact table inventory](docs/screenshots/10_WH_GoldLayer.png)

## Setup and execution

This is a guided reconstruction sequence, not an automated deployment or a verified clean-environment installation.

1. Provision an appropriately licensed Microsoft Fabric workspace with a schema-enabled Lakehouse named `Insurance_LH` and a Warehouse named `InsuranceDW`.
2. Restore or recreate the Fabric items from the supplied definitions where supported. Create the Bronze and Silver Lakehouse schemas and the Gold Warehouse schema.
3. Upload the nine synthetic CSV files from `data/` into the Lakehouse Files area.
4. Remap item IDs, default Lakehouse and Warehouse attachments, connections and destinations to the target workspace. Preserve the notebook cell boundaries in the Fabric source format.
5. Configure the Copy Job mappings and ingestion metadata, and verify the Dataflow Gen2 dimension mappings and warehouse DDL.
6. Configure the four activities with successful-completion dependencies in the pipeline as shown in the architecture.
7. Run the pipeline against an empty or intentionally reset demonstration target. Review its activity results, the Bronze error log and the SQL validation outputs.

The Gold notebook is an append-based demonstration using per-run generated fact keys; an uncontrolled repeat can duplicate rows or keys. Never run the truncation utility against a production or shared warehouse. Review its statements and use it only against a disposable demonstration environment when a reset is explicitly intended.

## Scope and design choices

- Designed as a batch-oriented demonstration rather than a production insurance system.
- Silver implements same-day cleanup logic; historical batch idempotency, deterministic duplicate precedence and generalized referential-integrity validation are not guaranteed.
- Gold dimensions use a current-state design intended for SCD Type 1; SCD Type 2 history is a possible separate learning exercise.
- Semantic models, dashboards, advanced monitoring, enterprise deployment and performance benchmarking are intentionally outside Version 1.0.

## About

Created by Mayeli Pagan as an independent portfolio project alongside earning the Microsoft Certified: Fabric Data Engineer Associate credential (DP-700). It builds on established experience in data warehousing, business intelligence and property and casualty insurance, demonstrating modern Microsoft Fabric data engineering in a hands-on implementation.
