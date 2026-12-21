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
# META     },
# META     "warehouse": {
# META       "default_warehouse": "3c0a6a9e-3316-ae3c-41eb-0d0d7ec6005f",
# META       "known_warehouses": [
# META         {
# META           "id": "3c0a6a9e-3316-ae3c-41eb-0d0d7ec6005f",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ###### **Fact Table - Load**

# CELL ********************

from pyspark.sql.functions import *
import com.microsoft.spark.fabric
from com.microsoft.spark.fabric.Constants import Constants
from pyspark.sql.window import Window

# ------------------------------FactClaimPayment - Load------------------------------
# FactClaimPayment - Lakehouse claimpayments will be used to populate the fact table.
df_ClmPmtTrns = spark.read.table("Silver.claimpayments")


# Performance Enhancement: Get distinct list of ClaimIds from claimpayments. This will reduce the number of claim
# level joins to other dimensions
df_UQ_Clms = df_ClmPmtTrns.select("ClaimId").distinct()


# Lakehouse claimpayments ClaimId joins to [DimClaim] to obtain Claim_PK
df_ClmLvl = spark.read.synapsesql("InsuranceDW.Gold.DimClaim")
df_ClmLvl = df_ClmLvl.select("Claim_PK", "ClaimId", "PolicyId", "VehicleId")
df_ClmLvl = df_ClmLvl.join(df_UQ_Clms,"ClaimId", "inner") #limit the data in the df
#display(df_ClmLvl)

# PolicyId joins to [DimPolicy] to obtain Policy_PK
df_Pol = spark.read.synapsesql("InsuranceDW.Gold.DimPolicy")#.where("Policy_PK != '4116290059416633464'")
df_Pol = df_Pol.select("Policy_PK", "PolicyId", df_Pol.InsuredId.alias("PolicyInsuredId"), "AgencyId")
df_ClmLvl = df_ClmLvl.join(df_Pol, "PolicyId", "inner") #limit the data in the df


# InsuredId joins to [DimInsured] to obtain Insured_PK
df_Ins = spark.read.synapsesql("InsuranceDW.Gold.DimInsured")#.where("Insured_PK != '4116290059416633464'")
df_Ins = df_Ins.select(df_Ins.Insured_PK.alias("PolicyInsured_PK"), 
                       df_Ins.InsuredId.alias("PolicyInsuredId"))
df_ClmLvl = df_ClmLvl.join(df_Ins, "PolicyInsuredId", "inner") #limit the data in the df


# AgencyId joins to [DimAgency] to obtain Agency_PK
df_Ag = spark.read.synapsesql("InsuranceDW.Gold.DimAgency")#.where("Agency_PK != '4116290059416633464'")
df_Ag = df_Ag.select("Agency_PK", "AgencyId")
df_ClmLvl = df_ClmLvl.join(df_Ag, "AgencyId", "inner") #limit the data in the df


# VehicleId joins to [DimVehicle] to obtain Vehicle_PK
df_Veh = spark.read.synapsesql("InsuranceDW.Gold.DimVehicle")#.where("Vehicle_PK != '4116290059416633464'")
df_Veh = df_Veh.select("Vehicle_PK", "VehicleId", df_Veh.InsuredId.alias("VehicleInsuredId"))
df_ClmLvl = df_ClmLvl.join(df_Veh, "VehicleId", "inner") #limit the data in the df

# InsuredId joins to [DimInsured] to obtain VehicleInsured_PK
df_Ins = spark.read.synapsesql("InsuranceDW.Gold.DimInsured")#.where("Insured_PK != '4116290059416633464'")
df_Ins = df_Ins.select(df_Ins.Insured_PK.alias("VehicleInsured_PK"), 
                       df_Ins.InsuredId.alias("VehicleInsuredId"))
df_ClmLvl = df_ClmLvl.join(df_Ins, "VehicleInsuredId", "inner")
#display(df_ClmLvl)


# Fact table df created: Claim Payments join to claim df
df_FactClm = df_ClmPmtTrns.join(df_ClmLvl, "ClaimId", "inner")
#display(df_FactClm)

#Generate autoincrement number
windowSpec = Window.orderBy(df_FactClm.PaymentId)
df_FactClm = df_FactClm.withColumn("ClaimPayment_PK", row_number().over(windowSpec).cast("bigint"))

# Select Primary Keys (PK) and Business Key (BK) Ids
df_FactClm = df_FactClm.select(
            df_FactClm.ClaimPayment_PK,
            df_FactClm.Claim_PK.alias("Claim_FK"),
            df_FactClm.Policy_PK.alias("Policy_FK"),
            df_FactClm.PolicyInsured_PK.alias("PolicyInsured_FK"),
            df_FactClm.Agency_PK.alias("Agency_FK"),
            df_FactClm.Vehicle_PK.alias("Vehicle_FK"),
            df_FactClm.VehicleInsured_PK.alias("VehicleInsured_FK"),
            df_FactClm.PaymentId, 
            date_format(df_FactClm.PaymentDate, "yyyyMMdd").cast("int").alias("PaymentDate_FK"), 
            df_FactClm.PaymentType, 
            df_FactClm.PaidAmount, 
            df_FactClm.RecoveryAmount)


# Insert clean data into Gold table
df_FactClm.write.mode("append").synapsesql("InsuranceDW.Gold.FactClaimPayment")

#display(df_FactClm)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import *
import com.microsoft.spark.fabric
from com.microsoft.spark.fabric.Constants import Constants
from pyspark.sql.window import Window

# ------------------------------FactPremiumTransaction - Load------------------------------
# FactPremiumTransaction - Lakehouse premiumTransactions will be used to populate the fact table.
# Join to policycoverages table to obtain business keys needed.
df_PremTrns = spark.read.table("Silver.premiumTransactions")
df_PolCovLvl = spark.read.table("Silver.policyCoverages").select(
    "PolicyCoverageId",
    "PolicyId",
    "VehicleId",
    "CoverageCode"
)

#display(df_PremTrns)

# PolicyId joins to [DimPolicy] to obtain Policy_PK
df_Pol = spark.read.synapsesql("InsuranceDW.Gold.DimPolicy")#.where("Policy_PK != '4116290059416633464'")
df_Pol = df_Pol.select("Policy_PK", "PolicyId", df_Pol.InsuredId.alias("PolicyInsuredId"), "AgencyId")
df_PolCovLvl = df_PolCovLvl.join(df_Pol, "PolicyId", "inner") #limit the data in the df


# InsuredId joins to [DimInsured] to obtain Insured_PK
df_Ins = spark.read.synapsesql("InsuranceDW.Gold.DimInsured")#.where("Insured_PK != '4116290059416633464'")
df_Ins = df_Ins.select(df_Ins.Insured_PK.alias("PolicyInsured_PK"), 
                       df_Ins.InsuredId.alias("PolicyInsuredId"))
df_PolCovLvl = df_PolCovLvl.join(df_Ins, "PolicyInsuredId", "inner") #limit the data in the df


# AgencyId joins to [DimAgency] to obtain Agency_PK
df_Ag = spark.read.synapsesql("InsuranceDW.Gold.DimAgency")#.where("Agency_PK != '4116290059416633464'")
df_Ag = df_Ag.select("Agency_PK", "AgencyId")
df_PolCovLvl = df_PolCovLvl.join(df_Ag, "AgencyId", "inner") #limit the data in the df


# VehicleId joins to [DimVehicle] to obtain Vehicle_PK
df_Veh = spark.read.synapsesql("InsuranceDW.Gold.DimVehicle")#.where("Vehicle_PK != '4116290059416633464'")
df_Veh = df_Veh.select("Vehicle_PK", "VehicleId", df_Veh.InsuredId.alias("VehicleInsuredId"))
df_PolCovLvl = df_PolCovLvl.join(df_Veh, "VehicleId", "inner") #limit the data in the df


# InsuredId joins to [DimInsured] to obtain VehicleInsured_PK
df_Ins = spark.read.synapsesql("InsuranceDW.Gold.DimInsured")#.where("Insured_PK != '4116290059416633464'")
df_Ins = df_Ins.select(df_Ins.Insured_PK.alias("VehicleInsured_PK"), 
                       df_Ins.InsuredId.alias("VehicleInsuredId"))
df_PolCovLvl = df_PolCovLvl.join(df_Ins, "VehicleInsuredId", "inner")


# CoverageCode joins to [DimCoverage] to obtain Coverage_PK
df_Cv = spark.read.synapsesql("InsuranceDW.Gold.DimCoverage")
df_Cv = df_Cv.select("Coverage_PK", "CoverageCode")
df_PolCovLvl = df_PolCovLvl.join(df_Cv, "CoverageCode", "inner") #limit the data in the df


# Fact table df created: premium transactions join to policy coverage df
df_FactPT = df_PremTrns.join(df_PolCovLvl, "PolicyCoverageId")


#Generate autoincrement number
windowSpec = Window.orderBy(df_FactPT.TransactionId)
df_FactPT = df_FactPT.withColumn("PremiumTransaction_PK", row_number().over(windowSpec).cast("bigint"))

# Set Primary Key (PK) and Foreign keys (FK)
df_FactPT = df_FactPT.select(
            df_FactPT.PremiumTransaction_PK,
            df_FactPT.Policy_PK.alias("Policy_FK"),
            df_FactPT.PolicyInsured_PK.alias("PolicyInsured_FK"),
            df_FactPT.Agency_PK.alias("Agency_FK"),
            df_FactPT.Vehicle_PK.alias("Vehicle_FK"),
            df_FactPT.VehicleInsured_PK.alias("VehicleInsured_FK"),
            df_FactPT.Coverage_PK.alias("Coverage_FK"),
            df_FactPT.TransactionId, 
            df_FactPT.TransactionType,
            date_format(df_FactPT.TransactionDate, "yyyyMMdd").cast("int").alias("TransactionDate_FK"), 
            df_FactPT.WrittenPremium.alias('WrittenPremiumAmount'), 
            df_FactPT.FeeAmount,
            df_FactPT.CommissionAmount)

#display(df_FactPT)

# Insert clean data into Gold table
df_FactPT.write.mode("append").synapsesql("InsuranceDW.Gold.FactPremiumTransaction")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
