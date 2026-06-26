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

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable
from notebookutils import mssparkutils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

Source_LakeHouse        = "lh_core_bronze"
Source_LakeHouse_Schema = "dbo"
Source_LakeHouse_Table  = "brz_shopify_orders_lineItems_totalDiscountSet"

Target_LakeHouse        = "lh_core_silver"
Target_LakeHouse_Schema = "dbo"
Target_LakeHouse_Table  = "Slv_Shopify_orders_lineItems_totalDiscountSet"

CopyAction = "upsert"
PrimaryKey = "store_id,orderId"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Shopify orders

# MARKDOWN ********************

# # Shopify orders

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id",    "store_id")
        .withColumnRenamed("_ingested_at", "ingested_at")
        .withColumn("orderId",    F.element_at(F.split(F.col("id"), "/"), -1))
        .withColumn("createdAt",  F.to_timestamp(F.col("createdAt")))
        .withColumn("updatedAt",  F.to_timestamp(F.col("updatedAt")))
        .withColumn("processedAt",F.to_timestamp(F.col("processedAt")))
        .withColumn("currentSubtotalLineItemsQuantity",
                    F.col("currentSubtotalLineItemsQuantity").cast("long"))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId", "id", "name",
        "createdAt", "updatedAt", "processedAt",
        "tags", "displayFinancialStatus", "displayFulfillmentStatus",
        "currentSubtotalLineItemsQuantity",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_billingAddress

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_billingAddress":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId",
        "city", "country", "province", "provinceCode", "zip",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Salesforce tables

# CELL ********************

def _sf_safe_select(df, cols):
    """Select only columns that exist — Salesforce schemas vary by environment."""
    available = set(df.columns)
    return df.select([c for c in cols if c in available])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Salesforce Account

# CELL ********************

if Target_LakeHouse_Table == "Slv_Salesforce_Account":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    ACCOUNT_COLS = [
        "Id", "Name", "Type", "IsDeleted",
        "Phone", "Fax", "Website",
        "BillingStreet", "BillingCity", "BillingState", "BillingPostalCode",
        "BillingCountry", "BillingStateCode", "BillingCountryCode",
        "Industry", "AnnualRevenue", "NumberOfEmployees", "Rating",
        "OwnerId", "CreatedDate", "CreatedById",
        "LastModifiedDate", "LastModifiedById", "LastActivityDate",
        # Key custom fields
        "Patient_Direct_Code__c", "Distributor__c", "Practice_Type__c",
        "Region__c", "All_Time_Orders__c", "All_Time_Sales__c",
        "Customer_Id__c", "PersonContactId",
    ]
    df_clean = _sf_safe_select(df_Load, ACCOUNT_COLS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Salesforce User

# CELL ********************

if Target_LakeHouse_Table == "Slv_Salesforce_User":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    USER_COLS = [
        "Id", "Username", "LastName", "FirstName", "Name", "Email",
        "IsActive", "Title", "Department", "CompanyName",
        "Street", "City", "State", "PostalCode", "Country",
        "StateCode", "CountryCode",
        "CreatedDate", "LastModifiedDate", "LastLoginDate",
        # PDC and practitioner enrichment fields
        "Sample_Discount_Code__c",
        "Practice_Type__c", "Number_of_Practitioners__c",
        "Practitioners_in_clinic__c", "of_Locations__c",
        "Avg_patients_month__c", "Brand_Interested__c",
        "Interest_level__c", "Supplement_source__c",
        "Personal_Use__c", "Runs_Labs_Assessment__c",
        "Muscle_Testing_Assessment__c", "Fullscript__c",
        "Reseller__c", "Approval_Date__c", "Registration_Verified__c",
        "MTW_Level_1__c", "MTW_Level_2__c", "BBR_Status__c",
    ]
    df_clean = _sf_safe_select(df_Load, USER_COLS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Salesforce Task

# CELL ********************

if Target_LakeHouse_Table == "Slv_Salesforce_Task":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    TASK_COLS = [
        "Id", "WhoId", "WhatId", "AccountId", "OwnerId",
        "Subject", "Status", "Type", "Priority", "IsDeleted",
        "CreatedDate", "CreatedById", "LastModifiedDate",
        "ActivityDate", "CompletedDateTime",
        "TaskType__c",
    ]
    df_clean = _sf_safe_select(df_Load, TASK_COLS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Salesforce Order

# CELL ********************

if Target_LakeHouse_Table == "Slv_Salesforce_Order":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    ORDER_COLS = [
        "Id", "AccountId", "OwnerId", "Type", "Status",
        "OrderNumber", "TotalAmount", "IsDeleted",
        "CreatedDate", "LastModifiedDate", "ActivatedDate",
        # Key custom fields
        "Patient_Direct_Code__c", "Dynamic_Code__c",
        "Assigned_Territory__c", "First_Order_Ever__c",
        "Sales_Rep__c", "Shopify_Order_Id__c",
    ]
    df_clean = _sf_safe_select(df_Load, ORDER_COLS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Salesforce Campaign

# CELL ********************

if Target_LakeHouse_Table == "Slv_Salesforce_Campaign":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    CAMPAIGN_COLS = [
        "Id", "Name", "Type", "Status", "IsActive", "IsDeleted",
        "StartDate", "EndDate",
        "OwnerId", "CreatedDate", "LastModifiedDate",
        "NumberOfLeads", "NumberOfContacts", "NumberOfOpportunities",
        "NumberOfWonOpportunities", "AmountAllOpportunities",
    ]
    df_clean = _sf_safe_select(df_Load, CAMPAIGN_COLS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Salesforce CampaignMember

# CELL ********************

if Target_LakeHouse_Table == "Slv_Salesforce_CampaignMember":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    MEMBER_COLS = [
        "Id", "CampaignId", "LeadId", "ContactId",
        "Type", "Status", "IsDeleted",
        "CreatedDate", "LastModifiedDate",
        "FirstRespondedDate",
    ]
    df_clean = _sf_safe_select(df_Load, MEMBER_COLS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_customAttributes

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_customAttributes":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "key", "value")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify products

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_products":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("productId",  F.element_at(F.split(F.col("id"), "/"), -1))
        .withColumn("createdAt",  F.to_timestamp(F.col("createdAt")))
        .withColumn("updatedAt",  F.to_timestamp(F.col("updatedAt")))
    )

    df_clean = df_cleaning.select(
        "store_id", "productId", "id",
        "title", "productType",
        "createdAt", "updatedAt",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_shippingAddress

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_shippingAddress":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId",
        "address1", "address2", "city", "country",
        "province", "provinceCode", "zip",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_customer

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_customer":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId",    F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("customerId", F.element_at(F.split(F.col("customerId"), "/"), -1))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "customerId")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_currentCartDiscountAmountSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_currentCartDiscountAmountSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_currentSubtotalPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_currentSubtotalPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_currentTotalDiscountsSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_currentTotalDiscountsSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_currentTotalPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_currentTotalPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_currentTotalTaxSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_currentTotalTaxSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_netPaymentSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_netPaymentSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Shopify orders_originalTotalPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_originalTotalPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_refundDiscrepancySet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_refundDiscrepancySet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_subtotalPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_subtotalPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_totalCapturableSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_totalCapturableSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_totalDiscountsSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_totalDiscountsSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_totalPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_totalPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_totalRefundedShippingSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_totalRefundedShippingSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_totalShippingPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_totalShippingPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId", F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "orderId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_currentTaxLines

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_currentTaxLines":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId",        F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("price",          F.col("price").cast(T.DecimalType(18, 2)))
        .withColumn("rate",           F.col("rate").cast("double"))
        .withColumn("ratePercentage", F.col("ratePercentage").cast("double"))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId", "price", "rate", "ratePercentage",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_taxLines

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_taxLines":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId",        F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("price",          F.col("price").cast(T.DecimalType(18, 2)))
        .withColumn("rate",           F.col("rate").cast("double"))
        .withColumn("ratePercentage", F.col("ratePercentage").cast("double"))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId", "price", "rate", "ratePercentage",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_fulfillmentOrders

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_fulfillmentOrders":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId",   F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("fulfillAt", F.to_timestamp(F.col("fulfillAt")))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId", "id", "fulfillAt", "status",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_fulfillments

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_fulfillments":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("fulfillmentId", F.element_at(F.split(F.col("id"),         "/"), -1))
        .withColumn("orderId",       F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("createdAt",     F.to_timestamp(F.col("createdAt")) if "createdAt" in df_Load.columns else F.lit(None).cast("timestamp"))
        .withColumn("deliveredAt",   F.to_timestamp(F.col("deliveredAt")))
        .withColumn("inTransitAt",   F.to_timestamp(F.col("inTransitAt")))
    )

    df_clean = df_cleaning.select(
        "store_id", "fulfillmentId", "id", "orderId",
        "createdAt", "deliveredAt", "inTransitAt",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_shippingLine

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_shippingLine":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("shippingLineId", F.element_at(F.split(F.col("id"),         "/"), -1))
        .withColumn("orderId",        F.element_at(F.split(F.col("_order_gid"), "/"), -1))
    )

    df_clean = df_cleaning.select(
        "store_id", "shippingLineId", "id", "orderId",
        "carrierIdentifier", "deliveryCategory",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_shippingLine_discountedPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_shippingLine_discountedPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("shippingLineId", F.element_at(F.split(F.col("_shipping_line_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "shippingLineId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_shippingLine_originalPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_shippingLine_originalPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("shippingLineId", F.element_at(F.split(F.col("_shipping_line_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "shippingLineId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("id"),         "/"), -1))
        .withColumn("orderId",    F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("quantity",   F.col("quantity").cast("long"))
    )

    df_clean = df_cleaning.select(
        "store_id", "lineItemId", "orderId",
        "name", "title", "variantTitle", "sku",
        "quantity", "fulfillmentStatus",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_taxLines

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_taxLines":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId",     F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("price",          F.col("price").cast(T.DecimalType(18, 2)))
        .withColumn("rate",           F.col("rate").cast("double"))
        .withColumn("ratePercentage", F.col("ratePercentage").cast("double"))
    )

    df_clean = df_cleaning.select(
        "store_id", "lineItemId", "price", "rate", "ratePercentage",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_discountAllocations_allocatedAmountSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select(
        "store_id", "lineItemId", "discountApplicationIndex", "presentmentMoneyAmount",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_discountedTotalSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_discountedTotalSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_discountedUnitPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_discountedUnitPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_originalTotalSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_originalTotalSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "presentmentMoneyAmount")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_originalUnitPriceSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_originalUnitPriceSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_totalDiscountSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_totalDiscountSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_product

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_product":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId", F.element_at(F.split(F.col("_line_item_gid"), "/"), -1))
        .withColumn("productId",  F.element_at(F.split(F.col("productId"),       "/"), -1))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "productId")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_lineItems_variant

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_lineItems_variant":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("lineItemId",       F.element_at(F.split(F.col("_line_item_gid"),   "/"), -1))
        .withColumn("productVariantId", F.element_at(F.split(F.col("productVariantId"), "/"), -1))
    )

    df_clean = df_cleaning.select("store_id", "lineItemId", "productVariantId")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_transactions

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_transactions":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId",     F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("amount",      F.col("amount").cast(T.DecimalType(18, 2)))
        .withColumn("createdAt",   F.to_timestamp(F.col("createdAt")))
        .withColumn("processedAt", F.to_timestamp(F.col("processedAt")))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId", "id",
        "amount", "createdAt", "formattedGateway",
        "kind", "paymentId", "processedAt", "status",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_refunds

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_refunds":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("refundId",  F.element_at(F.split(F.col("id"),         "/"), -1))
        .withColumn("orderId",   F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("createdAt", F.to_timestamp(F.col("createdAt")))
        .withColumn("updatedAt", F.to_timestamp(F.col("updatedAt")))
    )

    df_clean = df_cleaning.select(
        "store_id", "refundId", "id", "orderId",
        "createdAt", "updatedAt", "note",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_refunds_totalRefundedSet

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_refunds_totalRefundedSet":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("refundId", F.element_at(F.split(F.col("_refund_gid"), "/"), -1))
        .withColumn("presentmentMoneyAmount",
                    F.col("presentmentMoneyAmount").cast(T.DecimalType(18, 2)))
    )

    df_clean = df_cleaning.select("store_id", "refundId", "presentmentMoneyAmount")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify orders_metafields

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_orders_metafields":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("orderId",     F.element_at(F.split(F.col("_order_gid"), "/"), -1))
        .withColumn("metafieldId", F.element_at(F.split(F.col("id"),         "/"), -1))
    )

    df_clean = df_cleaning.select(
        "store_id", "orderId", "metafieldId",
        "description", "key", "type", "value",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify customers

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_customers":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id",    "store_id")
        .withColumnRenamed("_ingested_at", "ingested_at")
        .withColumn("customerId", F.element_at(F.split(F.col("id"), "/"), -1))
        .withColumn("createdAt",  F.to_timestamp(F.col("createdAt")))
        .withColumn("updatedAt",  F.to_timestamp(F.col("updatedAt")))
        .withColumn("numberOfOrders", F.col("numberOfOrders").cast("long"))
    )

    df_clean = df_cleaning.select(
        "store_id", "customerId", "id",
        "email", "firstName", "lastName", "displayName",
        "numberOfOrders", "state", "tags",
        "createdAt", "updatedAt",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Shopify customers_metafields

# CELL ********************

if Target_LakeHouse_Table == "Slv_Shopify_customers_metafields":
    print(Target_LakeHouse_Table)
    df_Load = spark.table(f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}")

    df_cleaning = (
        df_Load
        .withColumnRenamed("_store_id", "store_id")
        .withColumn("customerId", F.element_at(F.split(F.col("_customer_gid"), "/"), -1))
    )

    df_clean = df_cleaning.select(
        "store_id", "customerId", "metafieldId",
        "key", "type", "value",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Main Logic

# CELL ********************

source_fqtn = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}.{Source_LakeHouse_Table}"
target_fqtn = f"{Target_LakeHouse}.{Target_LakeHouse_Schema}.{Target_LakeHouse_Table}"

dedup_count = 0

if CopyAction == "Overwrite":
    (
        df_clean.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_fqtn)
    )
    print(f"✅ Overwrote table {target_fqtn}")

elif CopyAction == "Append":
    (
        df_clean.write
            .format("delta")
            .mode("append")
            .saveAsTable(target_fqtn)
    )
    print(f"✅ Appended to table {target_fqtn}")

elif CopyAction == "upsert":
    if not PrimaryKey or not PrimaryKey.strip():
        raise ValueError("PrimaryKey must be provided for upsert mode (comma-separated list).")
    keys = [k.strip() for k in PrimaryKey.split(",") if k.strip()]
    if not keys:
        raise ValueError("PrimaryKey parsed empty. Check the value passed in.")

    # Deduplicate source on PK before merge — prevents DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW
    # when the same record appears in multiple incremental JSONL files
    pre_dedup   = df_clean.count()
    df_clean    = df_clean.dropDuplicates(keys)
    post_dedup  = df_clean.count()
    dedup_count = pre_dedup - post_dedup
    if dedup_count > 0:
        print(f"  Deduped {dedup_count:,} duplicate rows ({pre_dedup:,} → {post_dedup:,})")

    cond = " AND ".join([f"source.`{k}` = target.`{k}`" for k in keys])

    # Try to load as DeltaTable. If it fails for any reason (doesn't exist,
    # stale metadata, missing files), fall through to creating it fresh.
    target = None
    try:
        if spark.catalog.tableExists(target_fqtn):
            target = DeltaTable.forName(spark, target_fqtn)
    except Exception as e:
        print(f"⚠️ Could not load existing target as Delta ({e}); will recreate.")
        target = None

    if target is not None:
        (target.alias("target")
               .merge(df_clean.alias("source"), cond)
               .whenMatchedUpdateAll()
               .whenNotMatchedInsertAll()
               .execute())
        print(f"🔄 Upserted into existing table {target_fqtn}")
    else:
        (
            df_clean.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(target_fqtn)
        )
        print(f"🆕 Created new table {target_fqtn} (Delta)")

else:
    raise ValueError(f"Unknown CopyAction: {CopyAction}")

spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql(f"VACUUM {target_fqtn} RETAIN 24 HOURS")
print(f"🧹 Vacuumed {target_fqtn} retaining 24 hours")

df_count = spark.table(f"{Target_LakeHouse}.{Target_LakeHouse_Schema}.{Target_LakeHouse_Table}").count()
mssparkutils.notebook.exit(str({"Table": Target_LakeHouse_Table, "Record_Count": df_count, "Deduped_Rows": dedup_count}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_clean)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
