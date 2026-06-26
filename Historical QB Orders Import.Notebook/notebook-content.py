# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6df1079f-ee04-4717-8d74-7148c4e08241",
# META       "default_lakehouse_name": "lh_core_bronze",
# META       "default_lakehouse_workspace_id": "681e8701-84fa-4c34-bebc-53d1a1e19af6",
# META       "known_lakehouses": [
# META         {
# META           "id": "6df1079f-ee04-4717-8d74-7148c4e08241"
# META         },
# META         {
# META           "id": "8eb973b0-46f0-48ed-978a-84349fe4d8eb"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Biocidin QB Import Notebook
#
# PURPOSE:
#   Reads the QuickBooks Excel export of historical Biocidin orders and saves them
#   as Slv_Biocidin_QB_Orders in lh_core_silver. These are orders that existed in
#   QuickBooks but never went through Shopify (pre-Shopify era, phone orders etc).
#
# RUN:
#   Run this notebook ONCE after uploading a new QB Excel file.
#   The SilverToGold Orders block automatically unions these rows into Gold_Orders
#   on every daily pipeline run.
#
# FILE LOCATION:
#   lh_core_bronze -> Files/Historical Imports/Orders/Biocidin Data All Time 1-16-2025.xlsx
#
# OUTPUT:
#   lh_core_silver.dbo.Slv_Biocidin_QB_Orders

import pandas as pd
import re
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import col, sum as spark_sum, first, coalesce, lit, abs as spark_abs

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

EXCEL_PATH   = "Files/Historical Imports/Orders/Biocidin Data All Time 1-16-2025.xlsx"
TARGET_TABLE = "lh_core_silver.dbo.Slv_Biocidin_QB_Orders"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Step 1: Read Excel from Bronze lakehouse Files area ───────────────────────
full_path = f"/lakehouse/default/{EXCEL_PATH}"
print(f"Reading: {full_path}")

sheets = pd.read_excel(full_path, sheet_name=None)
print(f"Sheets found: {list(sheets.keys())}")

def clean_cols(df):
    df.columns = [re.sub(r"[^\w]", "_", c.strip()) for c in df.columns]
    return df

revenue_pd = clean_cols(sheets["Revenue"])
print(f"Revenue rows: {len(revenue_pd):,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Step 2: Build pseudo-orders from QB Revenue sheet ─────────────────────────
rev = spark.createDataFrame(revenue_pd)

for c in ["Debit", "Credit", "Gross", "Discount__Line_Item_level_",
          "COGS", "Net", "Shipping_Cost__Order_level_", "Discount__Order_level_"]:
    if c in rev.columns:
        rev = rev.withColumn(c, coalesce(col(c), lit(0.0)))

pseudo = (rev.groupBy("Invoice").agg(
    first("Date").alias("createdAt"),
    first("Name").alias("Name"),
    first("Customer_Type").alias("CustomerTypeSource"),
    spark_sum("Debit").alias("RefundAmount"),
    spark_sum("Gross").alias("GrossSales"),
    spark_sum("Discount__Line_Item_level_").alias("TotalItemDiscount"),
    spark_sum("Net").alias("Net_Price"),
    first("Shipping_Cost__Order_level_").alias("ShippingPrice"),
    spark_abs(first("Discount__Order_level_")).alias("TotalDiscount"),
).withColumnRenamed("Invoice", "OrderNumber")
 .withColumn("OrderNumber", F.regexp_replace(col("OrderNumber"), "(?i)Cr$", ""))
 .withColumn("Source", lit("Biocidin")))

print(f"QB pseudo-orders: {pseudo.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Step 3: Match CustomerId from Silver Biocidin customers ───────────────────
slv_cust = (spark.table("lh_core_silver.dbo.Slv_Shopify_customers")
            .filter(F.col("store_id") == "biocidin"))

name_to_id = (slv_cust
              .select(F.lower(F.trim(F.col("displayName"))).alias("name_key"),
                      F.col("customerId").alias("matched_id"))   # renamed to avoid case-insensitive drop conflict
              .dropDuplicates(["name_key"]))

pseudo_with_id = (pseudo
    .withColumn("name_key", F.lower(F.trim(col("Name"))))
    .join(name_to_id, on="name_key", how="left")
    .withColumn("CustomerId", coalesce(col("matched_id"), lit("1722299999")))
    .drop("name_key", "matched_id"))

matched   = pseudo_with_id.filter(F.col("CustomerId") != "1722299999").count()
unmatched = pseudo_with_id.filter(F.col("CustomerId") == "1722299999").count()
print(f"Matched customers: {matched:,} | Unmatched (fallback ID): {unmatched:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Step 4: Map to Silver schema ──────────────────────────────────────────────
money = T.DecimalType(38, 2)

qb_silver = (pseudo_with_id
    .withColumn("DateOnly",    F.to_date(col("createdAt")))
    .withColumn("YearMonth",   F.date_format(col("createdAt"), "yyyy-MM"))
    .withColumn("CreatedAt",   F.to_timestamp(col("createdAt")))
    .withColumn("GrossSales",        col("GrossSales").cast(money))
    .withColumn("TotalItemDiscount", col("TotalItemDiscount").cast(money))
    .withColumn("TotalDiscount",     col("TotalDiscount").cast(money))
    .withColumn("RefundAmount",      col("RefundAmount").cast(money))
    .withColumn("ShippingPrice",     col("ShippingPrice").cast(money))
    .withColumn("CartDiscount",      lit(0.0).cast(money))
    .withColumn("ShippingDiscount",  lit(0.0).cast(money))
    .withColumn("Tax",               lit(0.0).cast(money))
    .withColumn("GiftCard",          lit(0.0).cast(money))
    .withColumn("NetSales",
                (col("GrossSales") - col("CartDiscount") -
                 col("TotalItemDiscount") - col("RefundAmount")).cast(money))
    .withColumn("NetSalesAfterGiftCard", col("NetSales").cast(money))
    .withColumn("store_id",            lit("biocidin"))
    .withColumn("OrderId",             col("OrderNumber"))
    .withColumn("OrderClassification", lit("Recovered"))
    .withColumn("FinancialStatus",     lit("PAID"))
    .withColumn("FulfillmentStatus",   lit("FULFILLED"))
    .withColumn("BusinessSegment",
        F.when(F.lower(F.trim(col("CustomerTypeSource"))) == "distributor",      "Domestic Distributor")
         .when(F.lower(F.trim(col("CustomerTypeSource"))) == "professional",     "Professional")
         .when(F.lower(F.trim(col("CustomerTypeSource"))) == "consumer",         "Consumer")
         .when(F.lower(F.trim(col("CustomerTypeSource"))) == "patient",          "Patient")
         .otherwise("No Segment"))
    .withColumn("PricingType", lit("UNKNOWN"))
    .select(
        "store_id", "OrderId", "CustomerId", "OrderNumber", "CreatedAt",
        "CustomerTypeSource", "FinancialStatus", "FulfillmentStatus",
        "DateOnly", "YearMonth",
        "GrossSales", "TotalItemDiscount", "CartDiscount",
        "ShippingPrice", "ShippingDiscount", "Tax", "GiftCard",
        "RefundAmount", "TotalDiscount", "NetSales", "NetSalesAfterGiftCard",
        "Source", "OrderClassification", "BusinessSegment", "PricingType",
    ))

print(f"Recovery orders to save: {qb_silver.count():,}")
print(f"Date range:")
qb_silver.agg(F.min("DateOnly"), F.max("DateOnly")).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Step 5: Save to Silver (overwrite — safe to re-run with new Excel file) ───
(qb_silver.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(TARGET_TABLE))

final_count = spark.table(TARGET_TABLE).count()
print(f"✅ Saved to {TARGET_TABLE}")
print(f"   Row count: {final_count:,}")
print()
print("Next step: run SilverToGold Pipeline Run_ID 50 (Orders)")
print("The Gold Orders table will automatically include these QB recovery orders.")

mssparkutils.notebook.exit(str({"QB_Recovery_Rows": final_count}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
