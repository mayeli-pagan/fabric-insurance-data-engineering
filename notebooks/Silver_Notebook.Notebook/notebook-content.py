# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "64803186-5d61-472c-b203-79f7d04f9836",
# META       "default_lakehouse_name": "Insurance_LH",
# META       "default_lakehouse_workspace_id": "14d0fe46-4813-43e4-91d1-0e7898238a5f",
# META       "known_lakehouses": [
# META         {
# META           "id": "64803186-5d61-472c-b203-79f7d04f9836"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ###### **Bronze - Source Error Handling**

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS Bronze.errorLogging
(
    ErrorUUId        STRING,
    ErrorDate        DATE,
    ErrorType        STRING,
    SourceTable      STRING,
    RecordKey        STRING,
    ErrorMessage     STRING,
    BatchId          STRING,
    IngestionTimeStamp  TIMESTAMP,
    SourceFileName   STRING
)
USING DELTA
""")

# Clear any errors by SourceTable with todays date (Rerun handling).
    # AND SourceTable IN ('agencies', 'claims', 'coverageReference', 'insureds')
spark.sql("""
    DELETE FROM Bronze.errorLogging
    WHERE ErrorDate = current_date()
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Agencies**

# CELL ********************

from pyspark.sql.types import *
from pyspark.sql.functions import *

df_agency = spark.read.table("Bronze.agencies")

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_agency = df_agency.select(
            df_agency.agency_id.alias("AgencyId"),
            df_agency.agency_name.alias("AgencyName"),
            df_agency.city.alias("City"),
            df_agency.state.alias("StateCode"),
            df_agency.channel.alias("Channel"),
            df_agency.commission_rate.cast("double").alias("CommissionRate"),
            df_agency.batch_id.alias("BatchId"),
            df_agency.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_agency.source_file_name.alias("SourceFileName")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_agency_dups = (
    df_agency.groupBy("AgencyId").count().filter("count > 1")
)


# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_agency_dups.count() > 0:
        
    # 1 - Create clean dataset - drop duplicates
    df_agency = df_agency.dropDuplicates(["AgencyId"])


    # 2 - Identify duplicate key values.
    # 2A - Use key to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_agency_log_dups = df_agency.join(df_agency_dups, ["AgencyId"], "inner")

    # 2B - Set df error values
    df_agency_log_dups = df_agency_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("agencies").alias("SourceTable"),
        df_agency_log_dups.AgencyId.alias("RecordKey"),
        lit("Duplicate AgencyId found in source file").alias("ErrorMessage"),
        df_agency_log_dups.BatchId,
        df_agency_log_dups.IngestionTimeStamp,
        df_agency_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_agency_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check    


# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.agency"):
    spark.sql("""
        DELETE FROM Silver.agency
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_agency.write.format("delta").mode("append").saveAsTable("Silver.agency")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Claims**

# CELL ********************

df_claims = spark.read.table("Bronze.claims")
#display(df_claims.limit(5))

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_claims = df_claims.select(
            df_claims.claim_id.alias("ClaimId"),
            df_claims.policy_id.alias("PolicyId"),
            df_claims.vehicle_id.alias("VehicleId"),
            df_claims.loss_date.cast("date").alias("LossDate"),
            df_claims.report_date.cast("date").alias("ReportDate"),
            df_claims.claim_status.alias("ClaimStatus"),
            df_claims.cause_of_loss.alias("CauseOfLoss"),
            df_claims.fault_indicator.alias("FaultIndicator"),
            df_claims.bodily_injury_indicator.alias("BodilyInjuryIndicator"),
            df_claims.case_reserve_amount.cast("decimal(12,2)").alias("CaseReserveAmount"),
            df_claims.batch_id.alias("BatchId"),
            df_claims.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_claims.source_file_name.alias("SourceFileName")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_claims_dups = (
    df_claims.groupBy("ClaimId").count().filter("count > 1")
    )


# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_claims_dups.count() > 0:
        
    # 1 - Create clean dataset - drop duplicates
    df_claims = df_claims.dropDuplicates(["ClaimId"])


    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_claims_log_dups = df_claims.join(df_claims_dups, ["ClaimId"], "inner")


    # 2B - Set df error values
    df_claims_log_dups = df_claims_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("claims").alias("SourceTable"),
        df_claims_log_dups.ClaimId.alias("RecordKey"),
        lit("Duplicate ClaimId found in source file").alias("ErrorMessage"),
        df_claims_log_dups.BatchId,
        df_claims_log_dups.IngestionTimeStamp,
        df_claims_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_claims_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check    

# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.claims"):
    spark.sql("""
        DELETE FROM Silver.claims
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_claims.write.format("delta").mode("append").saveAsTable("Silver.claims")

#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.claims")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Claim Payments**

# CELL ********************

from pyspark.sql.functions import *

df_clmpmts = spark.read.table("Bronze.claimpayments")
#display(df_clmpmts.limit(10)) # 115 rows, 9 cols

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_clmpmts = df_clmpmts.select(
            df_clmpmts.payment_id.alias("PaymentId"),
            df_clmpmts.claim_id.alias("ClaimId"),
            df_clmpmts.payment_date.cast("date").alias("PaymentDate"),
            df_clmpmts.payment_type.alias("PaymentType"),
            df_clmpmts.paid_amount.cast("decimal(12,2)").alias("PaidAmount"),
            df_clmpmts.recovery_amount.cast("decimal(12,2)").alias("RecoveryAmount"),
            df_clmpmts.batch_id.alias("BatchId"),
            df_clmpmts.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_clmpmts.source_file_name.alias("SourceFileName")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_clmpmts_dups = (
    df_clmpmts.groupBy("PaymentId").count().filter("count > 1")
    )

# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_clmpmts_dups.count() > 0:
        
    # 1 - Create clean dataset - drop duplicates
    df_clmpmts = df_clmpmts.dropDuplicates(["PaymentId"])


    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_clmpmts_log_dups = df_clmpmts.join(df_clmpmts_dups, ["PaymentId"], "inner")


    # 2B - Set df error values
    df_clmpmts_log_dups = df_clmpmts_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("claimPayments").alias("SourceTable"),
        df_clmpmts_log_dups.PaymentId.alias("RecordKey"),
        lit("Duplicate PaymentId found in source file").alias("ErrorMessage"),
        df_clmpmts_log_dups.BatchId,
        df_clmpmts_log_dups.IngestionTimeStamp,
        df_clmpmts_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_clmpmts_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check 

# Get distinct ClaimIds
df_claims = spark.read.table("Silver.Claims")
df_claims = df_claims.select(df_claims.ClaimId.alias("Clm_ClaimId")).distinct()

# Join ClaimPayments to Claims
df_clmpmts = df_clmpmts.join(df_claims, df_clmpmts.ClaimId == df_claims.Clm_ClaimId, "left")


#------------------------Data Integrity Check: Orphan Records-----------------------------------------
#  Identify orphan records.        
df_clmpmts_orp = df_clmpmts.where(df_claims.Clm_ClaimId.isNull())
#display(df_clmpmts_orp.count())

# If orphans exist: Log into the errorlog table.
if df_clmpmts_orp.count() > 0:
    
    # Set df error values
    df_clmpmts_orp = df_clmpmts_orp.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Orphan Record").alias("ErrorType"),
        lit("claimPayments").alias("SourceTable"),
        df_clmpmts_orp.ClaimId.alias("RecordKey"),
        lit("Orphan ClaimId found in source file").alias("ErrorMessage"),
        df_clmpmts_orp.BatchId,
        df_clmpmts_orp.IngestionTimeStamp,
        df_clmpmts_orp.SourceFileName
    )

    # Insert df into the error log table
    df_clmpmts_orp.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end orp check 


# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.claimPayments"):
    spark.sql("""
        DELETE FROM Silver.claimPayments
        WHERE IngestionTimeStamp >= current_date()
    """)

# Use LEFT JOIN to retain unmatched claim payments for orphan detection and error logging.
# Exclude orphan records before writing to Silver.
# An INNER JOIN would silently discard these records before they could be logged.
df_clmpmts = df_clmpmts.where(df_clmpmts.Clm_ClaimId.isNotNull())
df_clmpmts = df_clmpmts.drop(df_clmpmts.Clm_ClaimId)

df_clmpmts.write.format("delta").mode("append").saveAsTable("Silver.claimPayments")

#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.claimPayments")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Coverage Reference**

# CELL ********************

df_covref = spark.read.table("Bronze.coverageReference")
#display(df_covref) --7 rows

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_covref = df_covref.select(
            df_covref.coverage_code.alias("CoverageCode"),
            df_covref.coverage_name.alias("CoverageName"),
            df_covref.coverage_group.alias("CoverageGroup"),
            df_covref.batch_id.alias("BatchId"),
            df_covref.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_covref.source_file_name.alias("SourceFileName")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_covrefdups = df_covref.groupBy(df_covref.CoverageCode).count().filter("count > 1")


# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_covrefdups.count() > 0:
    # 1 - Create clean dataset - drop duplicates
    df_covref = df_covref.dropDuplicates(["CoverageCode"])

    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_covref_log_dups = df_covref.join(df_covref_dups, ["CoverageCode"], "inner")


    # 2B - Set df error values
    df_covref_log_dups = df_covref_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("coverageReference").alias("SourceTable"),
        df_covref_log_dups.CoverageCode.alias("RecordKey"),
        lit("Duplicate CoverageCode found in source file").alias("ErrorMessage"),
        df_covref_log_dups.BatchId,
        df_covref_log_dups.IngestionTimeStamp,
        df_covref_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_covref_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check  

# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.coverageReference"):
    spark.sql("""
        DELETE FROM Silver.coverageReference
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_covref.write.format("delta").mode("append").saveAsTable("Silver.coverageReference")

#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.coverageReference")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Insureds**

# CELL ********************

from pyspark.sql.functions import *

df_insureds = spark.read.table("Bronze.insureds")
#display(df_insureds.limit(10)) #-- 80 records

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_insureds = df_insureds.select(
            df_insureds.insured_id.alias("InsuredId"),
            df_insureds.first_name.alias("FirstName"),
            df_insureds.last_name.alias("LastName"),
            concat(df_insureds.first_name, lit(" "), df_insureds.last_name).alias("FullName"),
            df_insureds.birth_date.cast("date").alias("DateOfBirth"),
            df_insureds.city.alias("City"),
            df_insureds.postal_code.alias("ZipCode"),
            df_insureds.household_driver_count.cast("int").alias("HouseholdDriverCount"),
            df_insureds.customer_since.cast("date").alias("CustomerAsOf"),
            df_insureds.batch_id.alias("BatchId"),
            df_insureds.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_insureds.source_file_name.alias("SourceFileName")
)

# Set NULL handling
df_insureds = df_insureds.fillna({"ZipCode": "(no zip)"})

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_insureds_dups = df_insureds.groupBy("InsuredId").count().where("count > 1")


# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_insureds_dups.count() > 0:
    # 1 - Create clean dataset - drop duplicates
    df_insureds = df_insureds.dropDuplicates(["InsuredId"])

    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_insureds_log_dups = df_insureds.join(df_insureds_dups, ["InsuredId"], "inner")


    # 2B - Set df error values
    df_insureds_log_dups = df_insureds_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("insureds").alias("SourceTable"),
        df_insureds_log_dups.InsuredId.alias("RecordKey"),
        lit("Duplicate InsuredId found in source file").alias("ErrorMessage"),
        df_insureds_log_dups.BatchId,
        df_insureds_log_dups.IngestionTimeStamp,
        df_insureds_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_insureds_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check    

# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.insureds"):
    spark.sql("""
        DELETE FROM Silver.insureds
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_insureds.write.format("delta").mode("append").saveAsTable("Silver.insureds")

#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.insureds")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Policies**

# CELL ********************

from pyspark.sql.functions import *

df_policies = spark.read.table("Bronze.policies")
#display(df_policies.orderBy("policy_id"))#120 rows; 12 columns

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_policies = df_policies.select(
            df_policies.policy_id.alias("PolicyId"),
            df_policies.insured_id.alias("InsuredId"),
            df_policies.agency_id.alias("AgencyId"),
            df_policies.effective_date.cast("date").alias("EffectiveDate"),
            df_policies.expiration_date.cast("date").alias("ExpirationDate"),
            df_policies.policy_status.alias("PolicyStatus"),
            df_policies.term_months.cast("int").alias("TermMonths"),
            df_policies.payment_plan.alias("PaymentPlan"),
            df_policies.risk_tier.alias("RiskTier"),
            df_policies.batch_id.alias("BatchId"),
            df_policies.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_policies.source_file_name.alias("SourceFileName")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_policies_dups = df_policies.groupBy(["PolicyId"]).count().where("count > 1")
#display(df_policies_dups.count())

# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_policies_dups.count() > 0:

    # 1 - Create clean dataset - drop duplicates
    df_policies = df_policies.dropDuplicates(["PolicyId"])

    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_policies_dups_log = df_policies.join(df_policies_dups, "PolicyId", "inner")

    # 2B - Set df error values
    df_policies_dups_log = df_policies_dups_log.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("policies").alias("SourceTable"),
        df_policies_dups_log.PolicyId.cast("string").alias("RecordKey"),
        lit("Duplicate PolicyId found in source file").alias("ErrorMessage"),
        df_policies_dups_log.BatchId,
        df_policies_dups_log.IngestionTimeStamp.cast("timestamp"),
        df_policies_dups_log.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_policies_dups_log.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")


# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.policies"):
    spark.sql("""
        DELETE FROM Silver.policies
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_policies.write.format("delta").mode("append").saveAsTable("Silver.policies")

#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.policies")
#display(df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Vehicles**

# CELL ********************

df_vehicles = spark.read.table("Bronze.vehicles")
#display(df_vehicles) # 114 rows; 11 columns

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_vehicles = df_vehicles.select(
            df_vehicles.vehicle_id.alias("VehicleId"),
            df_vehicles.insured_id.alias("InsuredId"),
            df_vehicles.model_year.cast("int").alias("ModelYear"),
            df_vehicles.make.alias("Make"),
            df_vehicles.model.alias("Model"),
            df_vehicles.vehicle_type.alias("VehicleType"),
            df_vehicles.annual_mileage_band.alias("AnnualMileageBand"),
            df_vehicles.garaging_state.alias("GaragingState"),
            df_vehicles.source_file_name.alias("SourceFileName"),
            df_vehicles.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_vehicles.batch_id.alias("BatchId")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_vehicles_dups = (
    df_vehicles.groupBy("VehicleId").count().filter("count > 1")
    )

# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_vehicles_dups.count() > 0:
        
    # 1 - Create clean dataset - drop duplicates
    df_vehicles = df_vehicles.dropDuplicates(["VehicleId"])


    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_vehicles_log_dups = df_vehicles.join(df_vehicles_dups, ["VehicleId"], "inner")


    # 2B - Set df error values
    df_vehicles_log_dups = df_vehicles_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("vehicles").alias("SourceTable"),
        df_vehicles_log_dups.VehicleId.cast("string").alias("RecordKey"),
        lit("Duplicate VehicleId found in source file").alias("ErrorMessage"),
        df_vehicles_log_dups.SourceFileName,
        df_vehicles_log_dups.IngestionTimeStamp.cast("timestamp"),
        df_vehicles_log_dups.BatchId
    )

    # 2C - Insert df into the error log table
    df_vehicles_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check

    # Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.vehicles"):
    spark.sql("""
        DELETE FROM Silver.vehicles
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_vehicles.write.format("delta").mode("append").saveAsTable("Silver.vehicles")

#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.vehicles")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Policy Coverages**

# CELL ********************

df_polcov= spark.read.table("Bronze.policyCoverages")
#display(df_polcov.limit(10)) # 650 rows, 9 cols

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_polcov = df_polcov.select(df_polcov.policy_coverage_id.alias("PolicyCoverageId"),
            df_polcov.policy_id.alias("PolicyId"),
            df_polcov.vehicle_id.alias("VehicleId"),
            df_polcov.coverage_code.alias("CoverageCode"),
            df_polcov.coverage_limit.alias("CoverageLimit"),
            df_polcov.deductible_amount.cast("int").alias("DeductibleAmount"),
            df_polcov.source_file_name.alias("SourceFileName"),
            df_polcov.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
            df_polcov.batch_id.alias("BatchId")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_polcov_dups = (
    df_polcov.groupBy("PolicyCoverageId").count().filter("count > 1")
    )

# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_polcov_dups.count() > 0:
        
    # 1 - Create clean dataset - drop duplicates
    df_polcov = df_polcov.dropDuplicates(["PolicyCoverageId"])


    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_polcov_log_dups = df_polcov.join(df_polcov_dups, ["PolicyCoverageId"], "inner")


    # 2B - Set df error values
    df_polcov_log_dups = df_polcov_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("policyCoverages").alias("SourceTable"),
        df_polcov_log_dups.PolicyCoverageId.alias("RecordKey"),
        lit("Duplicate PolicyCoverageId found in source file").alias("ErrorMessage"),
        df_polcov_log_dups.BatchId,
        df_polcov_log_dups.IngestionTimeStamp,
        df_polcov_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_polcov_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check    

# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.policyCoverages"):
    spark.sql("""
        DELETE FROM Silver.policyCoverages
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_polcov.write.format("delta").mode("append").saveAsTable("Silver.policyCoverages")


#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.policycoverages")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Premium Transactions**

# CELL ********************

from pyspark.sql.functions import *

df_prem = spark.read.table("Bronze.premiumTransactions")
#display(dr_prem.limit(25)) #11 columns, 722 rows

# Alias column names from Bronze and convert data types as needed for Silver insertion
df_prem = df_prem.select(
        df_prem.transaction_id.alias("TransactionId"),
        df_prem.policy_coverage_id.alias("PolicyCoverageId"),
        df_prem.transaction_date.cast("date").alias("TransactionDate"),
        df_prem.transaction_type.alias("TransactionType"),
        df_prem.written_premium.cast("decimal(12,2)").alias("WrittenPremium"),
        df_prem.fee_amount.cast("decimal(12,2)").alias("FeeAmount"),
        df_prem.commission_amount.cast("decimal(12,2)").alias("CommissionAmount"),
        df_prem.source_system.alias("SourceSystem"),
        df_prem.source_file_name.alias("SourceFileName"),
        df_prem.ingestion_timestamp.cast("timestamp").alias("IngestionTimeStamp"),
        df_prem.batch_id.alias("BatchId")
)

#------------------------Duplicate Handling----------------------------------------------
# Duplicate check
df_prem_dups = (
    df_prem.groupBy("TransactionId").count().filter("count > 1")
    )

# If duplicates exist: Log into the errorlog table. Drop Duplicates for clean data insert.
if df_prem_dups.count() > 0:

    # 1 - Create clean dataset - drop duplicates
    df_prem = df_prem.dropDuplicates(["TransactionId"])

    # 2 - Identify duplicate keys values.
    # 2A - Use keys to join back to bronze data and obtain batchId and other import values for troubleshooting.
    df_prem_log_dups = df_prem.join(df_prem_dups, ["TransactionId"], "inner")

    # 2B - Set df error values
    df_prem_log_dups = df_prem_log_dups.select(
        expr("uuid()").alias("ErrorUUId"),
        current_date().alias("ErrorDate"),
        lit("Duplicate Record").alias("ErrorType"),
        lit("premiumTransactions").alias("SourceTable"),
        df_prem_log_dups.TransactionId.alias("RecordKey"),
        lit("Duplicate TransactionId found in source file").alias("ErrorMessage"),
        df_prem_log_dups.BatchId,
        df_prem_log_dups.IngestionTimeStamp,
        df_prem_log_dups.SourceFileName
    )

    # 2C - Insert df into the error log table
    df_prem_log_dups.write.format("delta").mode("append").saveAsTable("Bronze.errorLogging")
    #end dup check   


# Clear existing data with todays date as insert data (Rerun handling).
if spark.catalog.tableExists("Silver.premiumTransactions"):
    spark.sql("""
        DELETE FROM Silver.premiumTransactions
        WHERE IngestionTimeStamp >= current_date()
    """)

# Insert clean data into Silver table
df_prem.write.format("delta").mode("append").saveAsTable("Silver.premiumTransactions")


#df = spark.sql("SELECT count(*) FROM Insurance_LH.Silver.premiumTransactions")
#display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ###### **Silver - Dates**

# CELL ********************

#Calendar attributes for effective, transaction, loss, report, and payment dates
from pyspark.sql.functions import *

# policies------------------------------
df = spark.read.table("Silver.policies")
df_effective = df.agg(min(df.EffectiveDate).alias("StartDate"),
                    max(df.EffectiveDate).alias("EndDate")) \
                .withColumn("Table_FieldName", lit("policies_EffectiveDate"))

df_expiration = df.agg(min(df.ExpirationDate).alias("StartDate"),
                        max(df.ExpirationDate).alias("EndDate")) \
                .withColumn("Table_FieldName", lit("policies_ExpirationDate"))
df_stgDates = df_effective.union(df_expiration)


# premium transactions------------------------------
df = spark.read.table("Silver.premiumTransactions")
df_trans = df.agg(min(df.TransactionDate).alias("StartDate"),
                  max(df.TransactionDate).alias("EndDate"))\
            .withColumn("Table_FieldName", lit("premiumTransactions_TransactionDate"))
df_stgDates = df_stgDates.union(df_trans)


# claims------------------------------
df = spark.read.table("Silver.claims")
df_loss = df.agg(min(df.LossDate).alias("StartDate"),
                 max(df.LossDate).alias("EndDate")) \
            .withColumn("Table_FieldName", lit("claims_LossDate"))

df_rpt = df.agg(min(df.ReportDate).alias("StartDate"),
                max(df.ReportDate).alias("EndDate")) \
            .withColumn("Table_FieldName", lit("claims_ReportDate"))
                  
df_stgDates = df_stgDates.union(df_loss)
df_stgDates = df_stgDates.union(df_rpt)


# claim payments------------------------------
df = spark.read.table("Silver.claimPayments")
df_pmt = df.agg(min(df.PaymentDate).alias("StartDate"),
                  max(df.PaymentDate).alias("EndDate"))\
            .withColumn("Table_FieldName", lit("claimPayments_PaymentDate"))
df_stgDates = df_stgDates.union(df_pmt)
#display(df_stgDates) #view all dates



# Get overall min and max date
df_daterange = df_stgDates.agg(
    min(df_stgDates.StartDate).alias("StartDate"),
    max(df_stgDates.EndDate).alias("EndDate")
)
#display(df_daterange) #view min and max overall

#generate a dataframe containing dates. The date values present will range from StartDate through EndDate.
df_cal = df_daterange.select(
    explode(
        sequence(
            df_daterange.StartDate,
            df_daterange.EndDate,
            expr("interval 1 day")
        )
    ).alias("Date")
)

df_cal = df_cal.select(
    df_cal.Date,
    year(df_cal.Date).alias("Year"),
    quarter(df_cal.Date).alias("Quarter"),
    month(df_cal.Date).alias("Month"),
    dayofmonth(df_cal.Date).alias("Day"),
    date_format(df_cal.Date, "MMMM").alias("MonthName")
)

# display(df_cal)
df_cal.write.format("delta").mode("overwrite").saveAsTable("Silver.calendar")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
