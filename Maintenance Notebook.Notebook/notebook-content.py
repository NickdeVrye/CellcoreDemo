# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "75ee2483-3b7c-442e-ad3b-8e81aab978b5",
# META       "default_lakehouse_name": "Legacy_Lakehouse",
# META       "default_lakehouse_workspace_id": "681e8701-84fa-4c34-bebc-53d1a1e19af6",
# META       "known_lakehouses": [
# META         {
# META           "id": "75ee2483-3b7c-442e-ad3b-8e81aab978b5"
# META         },
# META         {
# META           "id": "995bf72e-7d2d-4c30-85b1-bc07959758e7"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Copy Orders table from old sandbox to Legacy_Lakehouse
# Run this in a Fabric notebook with Legacy_Lakehouse attached

# ── Source (old sandbox Microbe_Formulas lakehouse) ───────────────────────────
SOURCE_PATH = "abfss://34b357e8-bece-48ba-9600-9ab35b4dd7d5@onelake.dfs.fabric.microsoft.com/995bf72e-7d2d-4c30-85b1-bc07959758e7/Tables/Orders"

# ── Target ────────────────────────────────────────────────────────────────────
TARGET_TABLE = "Legacy_Lakehouse.dbo.Orders_Sandbox"

# ── Copy ──────────────────────────────────────────────────────────────────────
df = spark.read.format("delta").load(SOURCE_PATH)

print(f"Row count:  {df.count():,}")
print(f"Columns:    {len(df.columns)}")

df.write \
  .format("delta") \
  .mode("overwrite") \
  .option("overwriteSchema", "true") \
  .saveAsTable(TARGET_TABLE)

print(f"Done. Table available at: {TARGET_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
