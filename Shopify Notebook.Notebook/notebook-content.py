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
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": [
# META         {
# META           "id": "f176dd3c-98e4-ab0d-4fd9-38c7ce450a75",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# All values below are defaults for manual runs.
# The RawToBronze Pipeline injects these from Meta_Table at runtime.

APICall          = "orders"
ENTITY           = "orders"
RAW_FILES_ROOT   = "/lakehouse/default/Files/shopify/orders"
API_VERSION      = "2024-10"
KEY_VAULT_URL    = "https://kv-core-dataplatform-01.vault.azure.net/"
STORES_JSON      = '[{"store_id":"biocidin","shop":"bio-botanical-research.myshopify.com","secret_name":"shopify-graphql-biocidin-token"},{"store_id":"cellcore","shop":"cellcore-biosciences.myshopify.com","secret_name":"shopify-graphql-cellcore-token"}]'
WATERMARK_TABLE  = "metadata_watermarks"
RAW_FILES_TABLE  = "metadata_raw_files"
FORCE_FULL_LOAD  = False
PIPELINE_RUN     = None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import os
import requests
import struct
import threading
import time
import traceback
import pyodbc
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from pyspark.sql import functions as F, DataFrame
from pyspark.sql.types import (
    ArrayType, BooleanType, LongType, NullType, StringType, StructField, StructType
)
from pyspark.storagelevel import StorageLevel
from delta.tables import DeltaTable
from notebookutils import mssparkutils

if isinstance(FORCE_FULL_LOAD, str):
    FORCE_FULL_LOAD = FORCE_FULL_LOAD.strip().lower() in ("true", "1", "yes")

STORES = json.loads(STORES_JSON) if isinstance(STORES_JSON, str) else STORES_JSON

EPOCH                = "1970-01-01T00:00:00Z"
ENTITY_PATH_FRAGMENT = f"/shopify/{ENTITY}/"

WAREHOUSE_NAME     = "wh_etl_metadata"
AUDIT_TABLE        = "dbo.ETL_AuditLog"
WAREHOUSE_SQL_HOST = "n5b2xziiw3lufm22ybkiodi4ne-agdr42h2qq2ezpv4kpi2dym26y.datawarehouse.fabric.microsoft.com"

NOTEBOOK_START_UTC = datetime.now(timezone.utc)
PIPELINE_RUN_RESOLVED = (
    str(PIPELINE_RUN).strip()
    if PIPELINE_RUN and str(PIPELINE_RUN).strip()
    else "MANUAL_" + NOTEBOOK_START_UTC.strftime("%Y%m%dT%H%M%SZ")
)

_print_lock = threading.Lock()
def tprint(*args, **kwargs):
    with _print_lock:
        print(*args, **kwargs)

# Routing variables — set inside the APICall if-blocks below
query_builder    = None
bronze_builder   = None   # incremental path only
pk_map           = None   # incremental path only
overwrite_builder = None  # overwrite path only
IS_OVERWRITE     = False
store_files      = {}     # overwrite path: {store_id: file_path}

print(f"Entity        : {ENTITY}")
print(f"APICall       : {APICall}")
print(f"API_VERSION   : {API_VERSION}")
print(f"RAW_FILES_ROOT: {RAW_FILES_ROOT}")
print(f"Stores        : {[s['store_id'] for s in STORES]}")
print(f"FORCE_FULL    : {FORCE_FULL_LOAD}")
print(f"PipelineRun   : {PIPELINE_RUN_RESOLVED}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Metadata table helpers ────────────────────────────────────────────────────

def _ensure_metadata_tables():
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{WATERMARK_TABLE}` (
            store_id     STRING NOT NULL,
            entity       STRING NOT NULL,
            last_updated STRING NOT NULL
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{RAW_FILES_TABLE}` (
            store_id            STRING NOT NULL,
            run_ts              STRING NOT NULL,
            file_path           STRING NOT NULL,
            line_count          LONG,
            bronze_processed_at STRING
        ) USING DELTA
    """)

def get_watermark(store_id: str, entity: str) -> str:
    if FORCE_FULL_LOAD:
        return EPOCH
    rows = spark.sql(f"""
        SELECT last_updated FROM `{WATERMARK_TABLE}`
        WHERE store_id = '{store_id}' AND entity = '{entity}'
    """).collect()
    return rows[0]["last_updated"] if rows else EPOCH

def set_watermark(store_id: str, entity: str, ts: str):
    spark.sql(f"""
        MERGE INTO `{WATERMARK_TABLE}` AS t
        USING (SELECT '{store_id}' AS store_id,
                      '{entity}'   AS entity,
                      '{ts}'       AS last_updated) AS s
        ON t.store_id = s.store_id AND t.entity = s.entity
        WHEN MATCHED     THEN UPDATE SET t.last_updated = s.last_updated
        WHEN NOT MATCHED THEN INSERT *
    """)

def register_raw_file(store_id: str, run_ts: str, file_path: str, line_count: int):
    spark.sql(f"""
        MERGE INTO `{RAW_FILES_TABLE}` AS t
        USING (SELECT '{store_id}'  AS store_id,
                      '{run_ts}'    AS run_ts,
                      '{file_path}' AS file_path,
                      {line_count}  AS line_count,
                      NULL          AS bronze_processed_at) AS s
        ON t.store_id = s.store_id AND t.run_ts = s.run_ts
        WHEN NOT MATCHED THEN INSERT *
    """)

def get_pending_files() -> list:
    rows = spark.sql(f"""
        SELECT store_id, run_ts, file_path
        FROM `{RAW_FILES_TABLE}`
        WHERE file_path LIKE '%{ENTITY_PATH_FRAGMENT}%'
          AND bronze_processed_at IS NULL
        ORDER BY run_ts ASC
    """).collect()
    return [row.asDict() for row in rows]

def mark_file_processed(store_id: str, run_ts: str):
    processed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    spark.sql(f"""
        UPDATE `{RAW_FILES_TABLE}`
        SET bronze_processed_at = '{processed_at}'
        WHERE store_id = '{store_id}'
          AND run_ts = '{run_ts}'
          AND file_path LIKE '%{ENTITY_PATH_FRAGMENT}%'
    """)

if not IS_OVERWRITE:
    _ensure_metadata_tables()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── GraphQL / Bulk Operation helpers ─────────────────────────────────────────

_BULK_RUN_MUTATION = """
mutation ($query: String!) {
  bulkOperationRunQuery(query: $query) {
    bulkOperation { id status }
    userErrors { field message }
  }
}
"""

_BULK_POLL_QUERY = """
{
  currentBulkOperation {
    id status errorCode url objectCount
  }
}
"""

_BULK_CANCEL_MUTATION = """
mutation($id: ID!) {
  bulkOperationCancel(id: $id) {
    bulkOperation { id status }
    userErrors { field message }
  }
}
"""

def _gql(shop: str, token: str, payload: dict) -> dict:
    url  = f"https://{shop}/admin/api/{API_VERSION}/graphql.json"
    resp = requests.post(
        url, json=payload,
        headers={"X-Shopify-Access-Token": token, "Content-Type": "application/json"},
        timeout=60,
    )
    resp.raise_for_status()
    body = resp.json()
    if "errors" in body and "data" not in body:
        raise RuntimeError(f"GraphQL errors: {body['errors']}")
    return body

def _cancel_and_wait(shop: str, token: str, store_id: str):
    data = _gql(shop, token, {"query": _BULK_POLL_QUERY})
    op   = data["data"]["currentBulkOperation"]
    if not op or op["status"] not in ("RUNNING", "CREATED", "CANCELING"):
        return
    if op["status"] in ("RUNNING", "CREATED"):
        tprint(f"  [{store_id}] Cancelling existing operation {op['id']} ({op['status']})...")
        _gql(shop, token, {"query": _BULK_CANCEL_MUTATION, "variables": {"id": op["id"]}})
    else:
        tprint(f"  [{store_id}] Operation still CANCELING — waiting...")
    while True:
        time.sleep(10)
        data   = _gql(shop, token, {"query": _BULK_POLL_QUERY})
        op     = data["data"]["currentBulkOperation"]
        status = op["status"] if op else "NONE"
        tprint(f"  [{store_id}] Cancellation status: {status}")
        if status not in ("RUNNING", "CREATED", "CANCELING"):
            break
    tprint(f"  [{store_id}] Cleared — ready to start")

def start_bulk_operation(shop: str, token: str, inner_query: str, store_id: str) -> str:
    _cancel_and_wait(shop, token, store_id)
    data   = _gql(shop, token, {"query": _BULK_RUN_MUTATION, "variables": {"query": inner_query}})
    errors = data["data"]["bulkOperationRunQuery"]["userErrors"]
    if errors:
        raise RuntimeError(f"Bulk operation user errors: {errors}")
    op_id = data["data"]["bulkOperationRunQuery"]["bulkOperation"]["id"]
    tprint(f"  [{store_id}] Bulk operation started: {op_id}")
    return op_id

def wait_for_bulk_operation(shop: str, token: str, store_id: str, op_id: str, poll_secs: int = 15):
    start    = time.time()
    interval = 5
    while True:
        data   = _gql(shop, token, {"query": _BULK_POLL_QUERY})
        op     = data["data"]["currentBulkOperation"]
        if op is None:
            raise RuntimeError(f"[{store_id}] Bulk operation {op_id} disappeared (no current operation)")
        if op["id"] != op_id:
            raise RuntimeError(
                f"[{store_id}] Bulk operation superseded: started {op_id}, "
                f"current is {op['id']} ({op['status']}). "
                f"Parallel pipeline activities are conflicting — run entities sequentially."
            )
        status = op["status"]
        tprint(f"  [{store_id}] Status: {status}  objects: {op.get('objectCount', '?')}")
        if status == "COMPLETED":
            return op.get("url")
        if status in ("FAILED", "CANCELED"):
            raise RuntimeError(f"Bulk operation {status}: {op.get('errorCode')}")
        elapsed  = time.time() - start
        interval = 5 if elapsed < 60 else (poll_secs if elapsed < 600 else poll_secs * 2)
        time.sleep(interval)

def stream_jsonl_to_file(url: str, file_path: str, store_id: str) -> int:
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    line_count = 0
    resp = requests.get(url, timeout=600, stream=True)
    resp.raise_for_status()
    with open(file_path, "wb") as fh:
        for chunk in resp.iter_content(chunk_size=1024 * 1024):
            if chunk:
                fh.write(chunk)
                line_count += chunk.count(b"\n")
    tprint(f"  [{store_id}] Streamed {line_count:,} lines -> {file_path}")
    return line_count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Shared schema coercion helpers ────────────────────────────────────────────

def _is_struct_array(df: DataFrame, col_name: str) -> bool:
    if col_name not in df.columns:
        return False
    dt = df.schema[col_name].dataType
    return isinstance(dt, ArrayType) and isinstance(dt.elementType, StructType)

def _is_struct(df: DataFrame, col_name: str) -> bool:
    return col_name in df.columns and isinstance(df.schema[col_name].dataType, StructType)

def _coerce_array_columns(df: DataFrame, coercions: list) -> DataFrame:
    for col_name, schema in coercions:
        if not _is_struct_array(df, col_name):
            df = df.withColumn(col_name, F.lit(None).cast(schema))
            print(f"    Coerced {col_name}: not array<struct>, replaced with typed null")
    return df

def _coerce_struct_columns(df: DataFrame, coercions: list) -> DataFrame:
    for col_name, schema in coercions:
        if not _is_struct(df, col_name):
            df = df.withColumn(col_name, F.lit(None).cast(schema))
            print(f"    Coerced {col_name}: not struct, replaced with typed null")
    return df

def _coerce_struct(df: DataFrame, col_name: str, schema: StructType) -> DataFrame:
    if not _is_struct(df, col_name):
        df = df.withColumn(col_name, F.lit(None).cast(schema))
    return df

def _coerce_array(df: DataFrame, col_name: str, schema: ArrayType) -> DataFrame:
    if col_name not in df.columns:
        return df.withColumn(col_name, F.lit(None).cast(schema))
    dt = df.schema[col_name].dataType
    if not (isinstance(dt, ArrayType) and isinstance(dt.elementType, StructType)):
        df = df.withColumn(col_name, F.lit(None).cast(schema))
    return df

def _ensure_column(df: DataFrame, col_name: str, dtype) -> DataFrame:
    if col_name not in df.columns:
        df = df.withColumn(col_name, F.lit(None).cast(dtype))
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Orders process

# CELL ********************

if APICall == "orders":
    print(f"APICall: {APICall}")

    # ── Schema constants ──────────────────────────────────────────────────────

    _MONEY_SET_SCHEMA = StructType([
        StructField("presentmentMoney", StructType([StructField("amount", StringType())])),
    ])
    _REFUND_SCHEMA = ArrayType(StructType([
        StructField("id",               StringType()),
        StructField("legacyResourceId", StringType()),
        StructField("createdAt",        StringType()),
        StructField("updatedAt",        StringType()),
        StructField("note",             StringType()),
        StructField("totalRefundedSet", _MONEY_SET_SCHEMA),
    ]))
    _TRANSACTION_SCHEMA = ArrayType(StructType([
        StructField("id",               StringType()),
        StructField("amount",           StringType()),
        StructField("createdAt",        StringType()),
        StructField("formattedGateway", StringType()),
        StructField("kind",             StringType()),
        StructField("paymentId",        StringType()),
        StructField("processedAt",      StringType()),
        StructField("status",           StringType()),
    ]))
    _FULFILLMENT_SCHEMA = ArrayType(StructType([
        StructField("id",               StringType()),
        StructField("legacyResourceId", StringType()),
        StructField("deliveredAt",      StringType()),
        StructField("inTransitAt",      StringType()),
    ]))
    _TAX_LINE_SCHEMA = ArrayType(StructType([
        StructField("price",          StringType()),
        StructField("rate",           StringType()),
        StructField("ratePercentage", StringType()),
    ]))
    _DISCOUNT_ALLOCATION_SCHEMA = ArrayType(StructType([
        StructField("allocatedAmountSet", _MONEY_SET_SCHEMA),
    ]))

    _ORDER_ARRAY_COERCIONS = [
        ("refunds",         _REFUND_SCHEMA),
        ("transactions",    _TRANSACTION_SCHEMA),
        ("fulfillments",    _FULFILLMENT_SCHEMA),
        ("currentTaxLines", _TAX_LINE_SCHEMA),
        ("taxLines",        _TAX_LINE_SCHEMA),
    ]
    _LINE_ITEM_ARRAY_COERCIONS = [
        ("taxLines",            _TAX_LINE_SCHEMA),
        ("discountAllocations", _DISCOUNT_ALLOCATION_SCHEMA),
    ]

    # ── GraphQL query builder ─────────────────────────────────────────────────

    def build_orders_query(updated_at_min: str) -> str:
        args = f'(query: "updated_at:>{updated_at_min}")' if updated_at_min and updated_at_min != EPOCH else ""
        return f"""
        {{
          orders{args} {{
            edges {{
              node {{
                id legacyResourceId name
                createdAt updatedAt processedAt
                tags displayFinancialStatus displayFulfillmentStatus
                currentSubtotalLineItemsQuantity

                billingAddress  {{ city country province provinceCode zip }}
                shippingAddress {{ address1 address2 city country province provinceCode zip }}
                customer        {{ id }}

                currentCartDiscountAmountSet {{ presentmentMoney {{ amount }} }}
                currentSubtotalPriceSet      {{ presentmentMoney {{ amount }} }}
                currentTotalDiscountsSet     {{ presentmentMoney {{ amount }} }}
                currentTotalPriceSet         {{ presentmentMoney {{ amount }} }}
                currentTotalTaxSet           {{ presentmentMoney {{ amount }} }}
                netPaymentSet                {{ presentmentMoney {{ amount }} }}
                originalTotalPriceSet        {{ presentmentMoney {{ amount }} }}
                refundDiscrepancySet         {{ presentmentMoney {{ amount }} }}
                subtotalPriceSet             {{ presentmentMoney {{ amount }} }}
                totalCapturableSet           {{ presentmentMoney {{ amount }} }}
                totalDiscountsSet            {{ presentmentMoney {{ amount }} }}
                totalPriceSet                {{ presentmentMoney {{ amount }} }}
                totalRefundedShippingSet     {{ presentmentMoney {{ amount }} }}
                totalShippingPriceSet        {{ presentmentMoney {{ amount }} }}

                currentTaxLines {{ price rate ratePercentage }}
                taxLines        {{ price rate ratePercentage }}

                fulfillmentOrders {{
                  edges {{ node {{ id fulfillAt status }} }}
                }}
                shippingLines {{
                  edges {{
                    node {{
                      id carrierIdentifier deliveryCategory
                      discountedPriceSet {{ presentmentMoney {{ amount }} }}
                      originalPriceSet   {{ presentmentMoney {{ amount }} }}
                    }}
                  }}
                }}
                fulfillments {{
                  id legacyResourceId createdAt deliveredAt inTransitAt
                }}
                lineItems {{
                  edges {{
                    node {{
                      id name title variantTitle sku quantity fulfillmentStatus
                      discountedTotalSet     {{ presentmentMoney {{ amount }} }}
                      discountedUnitPriceSet {{ presentmentMoney {{ amount }} }}
                      originalTotalSet       {{ presentmentMoney {{ amount }} }}
                      originalUnitPriceSet   {{ presentmentMoney {{ amount }} }}
                      totalDiscountSet       {{ presentmentMoney {{ amount }} }}
                      taxLines               {{ price rate ratePercentage }}
                      discountAllocations    {{ allocatedAmountSet {{ presentmentMoney {{ amount }} }} }}
                      product {{ id }}
                      variant {{ id }}
                    }}
                  }}
                }}
                transactions {{
                  id amount createdAt formattedGateway kind paymentId processedAt status
                }}
                refunds {{
                  id legacyResourceId createdAt updatedAt note
                  totalRefundedSet {{ presentmentMoney {{ amount }} }}
                }}
                metafields {{
                  edges {{ node {{ id legacyResourceId description key type value }} }}
                }}
                customAttributes {{ key value }}
              }}
            }}
          }}
        }}
        """

    # ── Bronze table builder ──────────────────────────────────────────────────

    def build_orders_bronze_tables(spark_path: str, store_id: str, ingested_at: str) -> dict:
        raw = (spark.read.option("multiLine", False).json(spark_path)
                   .withColumn("_store_id",    F.lit(store_id))
                   .withColumn("_ingested_at", F.lit(ingested_at)))
        raw.persist(StorageLevel.MEMORY_AND_DISK)

        has_parent = F.col("__parentId").isNotNull()
        orders   = raw.filter(~has_parent)
        children = raw.filter(has_parent).withColumn("_gid_type", F.element_at(F.split("id", "/"), -2))

        line_items           = children.filter(F.col("_gid_type") == "LineItem")
        fulfillment_orders_c = children.filter(F.col("_gid_type") == "FulfillmentOrder")
        shipping_lines_c     = children.filter(F.col("_gid_type") == "ShippingLine")
        metafields_c         = children.filter(F.col("_gid_type") == "Metafield")

        orders     = _coerce_array_columns(orders,     _ORDER_ARRAY_COERCIONS)
        line_items = _coerce_array_columns(line_items, _LINE_ITEM_ARRAY_COERCIONS)
        line_items.persist(StorageLevel.MEMORY_AND_DISK)

        META = ["_store_id", "_ingested_at"]
        b    = {}

        b["Brz_Shopify_orders"] = orders.select(
            *META, "id", "legacyResourceId", "name",
            "createdAt", "updatedAt", "processedAt",
            F.concat_ws(", ", "tags").alias("tags"),
            "displayFinancialStatus", "displayFulfillmentStatus",
            "currentSubtotalLineItemsQuantity",
        )
        b["Brz_Shopify_orders_billingAddress"] = (
            orders.filter(F.col("billingAddress").isNotNull())
                  .select(*META, F.col("id").alias("_order_gid"),
                          F.col("billingAddress.city").alias("city"),
                          F.col("billingAddress.country").alias("country"),
                          F.col("billingAddress.province").alias("province"),
                          F.col("billingAddress.provinceCode").alias("provinceCode"),
                          F.col("billingAddress.zip").alias("zip")))
        b["Brz_Shopify_orders_shippingAddress"] = (
            orders.filter(F.col("shippingAddress").isNotNull())
                  .select(*META, F.col("id").alias("_order_gid"),
                          F.col("shippingAddress.address1").alias("address1"),
                          F.col("shippingAddress.address2").alias("address2"),
                          F.col("shippingAddress.city").alias("city"),
                          F.col("shippingAddress.country").alias("country"),
                          F.col("shippingAddress.province").alias("province"),
                          F.col("shippingAddress.provinceCode").alias("provinceCode"),
                          F.col("shippingAddress.zip").alias("zip")))
        b["Brz_Shopify_orders_customer"] = (
            orders.filter(F.col("customer").isNotNull())
                  .select(*META, F.col("id").alias("_order_gid"),
                          F.col("customer.id").alias("customerId")))

        order_money_fields = [
            ("Brz_Shopify_orders_currentCartDiscountAmountSet", "currentCartDiscountAmountSet"),
            ("Brz_Shopify_orders_currentSubtotalPriceSet",      "currentSubtotalPriceSet"),
            ("Brz_Shopify_orders_currentTotalDiscountsSet",     "currentTotalDiscountsSet"),
            ("Brz_Shopify_orders_currentTotalPriceSet",         "currentTotalPriceSet"),
            ("Brz_Shopify_orders_currentTotalTaxSet",           "currentTotalTaxSet"),
            ("Brz_Shopify_orders_netPaymentSet",                "netPaymentSet"),
            ("Brz_Shopify_orders_originalTotalPriceSet",        "originalTotalPriceSet"),
            ("Brz_Shopify_orders_refundDiscrepancySet",         "refundDiscrepancySet"),
            ("Brz_Shopify_orders_subtotalPriceSet",             "subtotalPriceSet"),
            ("Brz_Shopify_orders_totalCapturableSet",           "totalCapturableSet"),
            ("Brz_Shopify_orders_totalDiscountsSet",            "totalDiscountsSet"),
            ("Brz_Shopify_orders_totalPriceSet",                "totalPriceSet"),
            ("Brz_Shopify_orders_totalRefundedShippingSet",     "totalRefundedShippingSet"),
            ("Brz_Shopify_orders_totalShippingPriceSet",        "totalShippingPriceSet"),
        ]
        for tname, field in order_money_fields:
            amt = f"{field}.presentmentMoney.amount"
            b[tname] = (orders.filter(F.col(amt).isNotNull())
                              .select(*META, F.col("id").alias("_order_gid"),
                                      F.col(amt).alias("presentmentMoneyAmount")))

        for tname, field in [("Brz_Shopify_orders_currentTaxLines", "currentTaxLines"),
                              ("Brz_Shopify_orders_taxLines",        "taxLines")]:
            b[tname] = (orders.filter(F.col(field).isNotNull())
                              .select(*META, F.col("id").alias("_order_gid"),
                                      F.explode(F.col(field)).alias("tl"))
                              .select(*META, "_order_gid",
                                      F.col("tl.price").alias("price"),
                                      F.col("tl.rate").alias("rate"),
                                      F.col("tl.ratePercentage").alias("ratePercentage")))

        b["Brz_Shopify_orders_transactions"] = (
            orders.filter(F.col("transactions").isNotNull())
                  .select(*META, F.col("id").alias("_order_gid"),
                          F.explode(F.col("transactions")).alias("t"))
                  .select(*META, "_order_gid",
                          F.col("t.id").alias("id"), F.col("t.amount").alias("amount"),
                          F.col("t.createdAt").alias("createdAt"),
                          F.col("t.formattedGateway").alias("formattedGateway"),
                          F.col("t.kind").alias("kind"), F.col("t.paymentId").alias("paymentId"),
                          F.col("t.processedAt").alias("processedAt"),
                          F.col("t.status").alias("status")))

        b["Brz_Shopify_orders_fulfillments"] = (
            orders.filter(F.col("fulfillments").isNotNull())
                  .select(*META, F.col("id").alias("_order_gid"),
                          F.explode(F.col("fulfillments")).alias("f"))
                  .select(*META, "_order_gid",
                          F.col("f.id").alias("id"),
                          F.col("f.legacyResourceId").alias("legacyResourceId"),
                          F.col("f.createdAt").alias("createdAt"),
                          F.col("f.deliveredAt").alias("deliveredAt"),
                          F.col("f.inTransitAt").alias("inTransitAt")))

        refunds_x = (orders.filter(F.col("refunds").isNotNull())
                           .select(*META, F.col("id").alias("_order_gid"),
                                   F.explode(F.col("refunds")).alias("r")))
        b["Brz_Shopify_orders_refunds"] = refunds_x.select(
            *META, "_order_gid",
            F.col("r.id").alias("id"), F.col("r.legacyResourceId").alias("legacyResourceId"),
            F.col("r.createdAt").alias("createdAt"), F.col("r.updatedAt").alias("updatedAt"),
            F.col("r.note").alias("note"))
        b["Brz_Shopify_orders_refunds_totalRefundedSet"] = (
            refunds_x.filter(F.col("r.totalRefundedSet.presentmentMoney.amount").isNotNull())
                     .select(*META, F.col("r.id").alias("_refund_gid"),
                             F.col("r.totalRefundedSet.presentmentMoney.amount").alias("presentmentMoneyAmount")))

        b["Brz_Shopify_orders_fulfillmentOrders"] = fulfillment_orders_c.select(
            *META, F.col("__parentId").alias("_order_gid"), "id", "fulfillAt", "status")

        b["Brz_Shopify_orders_shippingLine"] = shipping_lines_c.select(
            *META, F.col("__parentId").alias("_order_gid"), "id", "carrierIdentifier", "deliveryCategory")
        for tname, field in [
            ("Brz_Shopify_orders_shippingLine_discountedPriceSet", "discountedPriceSet"),
            ("Brz_Shopify_orders_shippingLine_originalPriceSet",   "originalPriceSet"),
        ]:
            amt = f"{field}.presentmentMoney.amount"
            b[tname] = (shipping_lines_c.filter(F.col(amt).isNotNull())
                                        .select(*META, F.col("id").alias("_shipping_line_gid"),
                                                F.col(amt).alias("presentmentMoneyAmount")))

        b["Brz_Shopify_orders_lineItems"] = line_items.select(
            *META, F.col("__parentId").alias("_order_gid"),
            "id", "name", "title", "variantTitle", "sku", "quantity", "fulfillmentStatus")
        for tname, field in [
            ("Brz_Shopify_orders_lineItems_discountedTotalSet",     "discountedTotalSet"),
            ("Brz_Shopify_orders_lineItems_discountedUnitPriceSet", "discountedUnitPriceSet"),
            ("Brz_Shopify_orders_lineItems_originalTotalSet",       "originalTotalSet"),
            ("Brz_Shopify_orders_lineItems_originalUnitPriceSet",   "originalUnitPriceSet"),
            ("Brz_Shopify_orders_lineItems_totalDiscountSet",       "totalDiscountSet"),
        ]:
            amt = f"{field}.presentmentMoney.amount"
            b[tname] = (line_items.filter(F.col(amt).isNotNull())
                                  .select(*META, F.col("id").alias("_line_item_gid"),
                                          F.col(amt).alias("presentmentMoneyAmount")))
        b["Brz_Shopify_orders_lineItems_taxLines"] = (
            line_items.filter(F.col("taxLines").isNotNull())
                      .select(*META, F.col("id").alias("_line_item_gid"),
                              F.explode(F.col("taxLines")).alias("tl"))
                      .select(*META, "_line_item_gid",
                              F.col("tl.price").alias("price"),
                              F.col("tl.rate").alias("rate"),
                              F.col("tl.ratePercentage").alias("ratePercentage")))
        b["Brz_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet"] = (
            line_items.filter(F.col("discountAllocations").isNotNull())
                      .select(*META, F.col("id").alias("_line_item_gid"),
                              F.posexplode(F.col("discountAllocations")).alias("idx", "da"))
                      .select(*META, "_line_item_gid",
                              F.col("idx").cast("string").alias("discountApplicationIndex"),
                              F.col("da.allocatedAmountSet.presentmentMoney.amount").alias("presentmentMoneyAmount")))
        b["Brz_Shopify_orders_lineItems_product"] = (
            line_items.filter(F.col("product").isNotNull())
                      .select(*META, F.col("id").alias("_line_item_gid"),
                              F.col("product.id").alias("productId")))
        b["Brz_Shopify_orders_lineItems_variant"] = (
            line_items.filter(F.col("variant").isNotNull())
                      .select(*META, F.col("id").alias("_line_item_gid"),
                              F.col("variant.id").alias("productVariantId")))
        b["Brz_Shopify_orders_metafields"] = metafields_c.select(
            *META, F.col("__parentId").alias("_order_gid"),
            "id", "legacyResourceId", "description", "key", "type", "value")

        if "customAttributes" in orders.columns:
            b["Brz_Shopify_orders_customAttributes"] = (
                orders.filter(F.col("customAttributes").isNotNull())
                      .select(*META, F.col("id").alias("_order_gid"),
                              F.explode(F.col("customAttributes")).alias("ca"))
                      .select(*META, "_order_gid",
                              F.col("ca.key").alias("key"),
                              F.col("ca.value").alias("value")))
        return b

    # ── Primary key map ───────────────────────────────────────────────────────

    _PK_ORDERS = {
        "Brz_Shopify_orders":                                                    ["_store_id", "id"],
        "Brz_Shopify_orders_billingAddress":                                     ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_shippingAddress":                                    ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_customer":                                           ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_currentCartDiscountAmountSet":                       ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_currentSubtotalPriceSet":                            ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_currentTaxLines":                                    ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_currentTotalDiscountsSet":                           ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_currentTotalPriceSet":                               ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_currentTotalTaxSet":                                 ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_netPaymentSet":                                      ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_originalTotalPriceSet":                              ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_refundDiscrepancySet":                               ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_subtotalPriceSet":                                   ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_taxLines":                                           ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_totalCapturableSet":                                 ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_totalDiscountsSet":                                  ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_totalPriceSet":                                      ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_totalRefundedShippingSet":                           ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_totalShippingPriceSet":                              ["_store_id", "_order_gid"],
        "Brz_Shopify_orders_fulfillmentOrders":                                  ["_store_id", "id"],
        "Brz_Shopify_orders_fulfillments":                                       ["_store_id", "id"],
        "Brz_Shopify_orders_shippingLine":                                       ["_store_id", "id"],
        "Brz_Shopify_orders_shippingLine_discountedPriceSet":                    ["_store_id", "_shipping_line_gid"],
        "Brz_Shopify_orders_shippingLine_originalPriceSet":                      ["_store_id", "_shipping_line_gid"],
        "Brz_Shopify_orders_lineItems":                                          ["_store_id", "id"],
        "Brz_Shopify_orders_lineItems_taxLines":                                 ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet":   ["_store_id", "_line_item_gid", "discountApplicationIndex"],
        "Brz_Shopify_orders_lineItems_discountedTotalSet":                       ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_discountedUnitPriceSet":                   ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_originalTotalSet":                         ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_originalUnitPriceSet":                     ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_totalDiscountSet":                         ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_product":                                  ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_lineItems_variant":                                  ["_store_id", "_line_item_gid"],
        "Brz_Shopify_orders_transactions":                                       ["_store_id", "id"],
        "Brz_Shopify_orders_refunds":                                            ["_store_id", "id"],
        "Brz_Shopify_orders_refunds_totalRefundedSet":                           ["_store_id", "_refund_gid"],
        "Brz_Shopify_orders_metafields":                                         ["_store_id", "id"],
        "Brz_Shopify_orders_customAttributes":                                   ["_store_id", "_order_gid", "key"],
    }

    query_builder  = build_orders_query
    bronze_builder = build_orders_bronze_tables
    pk_map         = _PK_ORDERS

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Customers process

# CELL ********************

if APICall == "customers":
    print(f"APICall: {APICall}")

    # ── Schema constants ──────────────────────────────────────────────────────

    _AMOUNT_SPENT_SCHEMA = StructType([
        StructField("amount",       StringType()),
        StructField("currencyCode", StringType()),
    ])
    _DEFAULT_ADDRESS_SCHEMA = StructType([
        StructField("id",            StringType()),
        StructField("address1",      StringType()),
        StructField("address2",      StringType()),
        StructField("city",          StringType()),
        StructField("country",       StringType()),
        StructField("countryCodeV2", StringType()),
        StructField("province",      StringType()),
        StructField("provinceCode",  StringType()),
        StructField("zip",           StringType()),
    ])
    _LAST_ORDER_SCHEMA = StructType([StructField("id", StringType())])

    _CUSTOMER_STRUCT_COERCIONS = [
        ("amountSpent",    _AMOUNT_SPENT_SCHEMA),
        ("defaultAddress", _DEFAULT_ADDRESS_SCHEMA),
        ("lastOrder",      _LAST_ORDER_SCHEMA),
    ]

    # ── GraphQL query builder ─────────────────────────────────────────────────

    def build_customers_query(updated_at_min: str) -> str:
        args = f'(query: "updated_at:>{updated_at_min}")' if updated_at_min and updated_at_min != EPOCH else ""
        return f"""
        {{
          customers{args} {{
            edges {{
              node {{
                id legacyResourceId
                createdAt updatedAt
                displayName email firstName lastName
                numberOfOrders state tags

                amountSpent {{ amount currencyCode }}
                defaultAddress {{
                  id address1 address2 city country countryCodeV2
                  province provinceCode zip
                }}
                lastOrder {{ id }}
                metafields {{
                  edges {{ node {{ id description key type value }} }}
                }}
              }}
            }}
          }}
        }}
        """

    # ── Bronze table builder ──────────────────────────────────────────────────

    def build_customers_bronze_tables(spark_path: str, store_id: str, ingested_at: str) -> dict:
        raw = (spark.read.option("multiLine", False).json(spark_path)
                   .withColumn("_store_id",    F.lit(store_id))
                   .withColumn("_ingested_at", F.lit(ingested_at)))
        raw.persist(StorageLevel.MEMORY_AND_DISK)

        has_parent   = F.col("__parentId").isNotNull()
        customers    = raw.filter(~has_parent)
        children     = raw.filter(has_parent).withColumn("_gid_type", F.element_at(F.split("id", "/"), -2))
        metafields_c = children.filter(F.col("_gid_type") == "Metafield")

        customers = _coerce_struct_columns(customers, _CUSTOMER_STRUCT_COERCIONS)

        META = ["_store_id", "_ingested_at"]
        b    = {}

        b["Brz_Shopify_customers"] = customers.select(
            *META, "id", "legacyResourceId",
            "createdAt", "updatedAt",
            "displayName", "email", "firstName", "lastName",
            "numberOfOrders", "state",
            F.concat_ws(", ", "tags").alias("tags"))
        b["Brz_Shopify_customers_amountSpent"] = (
            customers.filter(F.col("amountSpent").isNotNull())
                     .select(*META, F.col("id").alias("_customer_gid"),
                             F.col("amountSpent.amount").alias("amount"),
                             F.col("amountSpent.currencyCode").alias("currencyCode")))
        b["Brz_Shopify_customers_defaultAddress"] = (
            customers.filter(F.col("defaultAddress").isNotNull())
                     .select(*META, F.col("id").alias("_customer_gid"),
                             F.col("defaultAddress.id").alias("id"),
                             F.col("defaultAddress.address1").alias("address1"),
                             F.col("defaultAddress.address2").alias("address2"),
                             F.col("defaultAddress.city").alias("city"),
                             F.col("defaultAddress.country").alias("country"),
                             F.col("defaultAddress.countryCodeV2").alias("countryCodeV2"),
                             F.col("defaultAddress.province").alias("province"),
                             F.col("defaultAddress.provinceCode").alias("provinceCode"),
                             F.col("defaultAddress.zip").alias("zip")))
        b["Brz_Shopify_customers_lastOrder"] = (
            customers.filter(F.col("lastOrder").isNotNull())
                     .select(*META, F.col("id").alias("_customer_gid"),
                             F.col("lastOrder.id").alias("orderId")))
        b["Brz_Shopify_customers_metafields"] = metafields_c.select(
            *META, F.col("__parentId").alias("_customer_gid"),
            "id", "description", "key", "type", "value")
        return b

    # ── Primary key map ───────────────────────────────────────────────────────

    _PK_CUSTOMERS = {
        "Brz_Shopify_customers":                ["_store_id", "id"],
        "Brz_Shopify_customers_amountSpent":    ["_store_id", "_customer_gid"],
        "Brz_Shopify_customers_defaultAddress": ["_store_id", "_customer_gid"],
        "Brz_Shopify_customers_lastOrder":      ["_store_id", "_customer_gid"],
        "Brz_Shopify_customers_metafields":     ["_store_id", "id"],
    }

    query_builder  = build_customers_query
    bronze_builder = build_customers_bronze_tables
    pk_map         = _PK_CUSTOMERS

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Products process (full overwrite)

# CELL ********************

if APICall == "products":
    print(f"APICall: {APICall}")

    # ── Schema constants ──────────────────────────────────────────────────────

    _CATEGORY_SCHEMA = StructType([
        StructField("id",         StringType()),
        StructField("name",       StringType()),
        StructField("fullName",   StringType()),
        StructField("isArchived", BooleanType()),
    ])
    _PRICE_RANGE_SCHEMA = StructType([
        StructField("maxVariantPrice", StructType([StructField("amount", StringType())])),
        StructField("minVariantPrice", StructType([StructField("amount", StringType())])),
    ])
    _VARIANTS_COUNT_SCHEMA = StructType([StructField("count", LongType())])
    _OPTIONS_SCHEMA = ArrayType(StructType([
        StructField("id",       StringType()),
        StructField("name",     StringType()),
        StructField("position", LongType()),
        StructField("values",   ArrayType(StringType())),
    ]))
    _INVENTORY_ITEM_SCHEMA = StructType([
        StructField("measurement", StructType([
            StructField("weight", StructType([
                StructField("unit",  StringType()),
                StructField("value", StringType()),
            ])),
        ])),
    ])
    _VARIANT_CHILD_COLUMNS = [
        ("legacyResourceId", StringType()),
        ("storefrontId",     StringType()),
        ("displayName",      StringType()),
        ("position",         LongType()),
        ("price",            StringType()),
        ("sku",              StringType()),
        ("createdAt",        StringType()),
    ]
    _METAFIELD_COLUMNS = [
        ("legacyResourceId", StringType()),
        ("key",              StringType()),
        ("type",             StringType()),
        ("value",            StringType()),
    ]

    # ── GraphQL query (no watermark filter — always full) ─────────────────────

    def build_products_query(_: str) -> str:
        return """
        {
          products {
            edges {
              node {
                id legacyResourceId storefrontId
                title productType createdAt updatedAt
                variantsCount { count }

                category { id name fullName isArchived }

                priceRangeV2 {
                  maxVariantPrice { amount }
                  minVariantPrice { amount }
                }

                options { id name position values }

                metafields {
                  edges { node { id legacyResourceId key type value } }
                }

                variants {
                  edges {
                    node {
                      id legacyResourceId storefrontId displayName
                      position price sku createdAt
                      inventoryItem {
                        measurement { weight { unit value } }
                      }
                      metafields {
                        edges { node { id legacyResourceId key type value } }
                      }
                    }
                  }
                }
              }
            }
          }
        }
        """

    # ── Overwrite table builder ───────────────────────────────────────────────

    def build_products_overwrite_tables(spark_path: str, store_id: str) -> dict:
        raw = (spark.read.option("multiLine", False).json(spark_path)
                   .withColumn("_store_id", F.lit(store_id)))
        raw.persist(StorageLevel.MEMORY_AND_DISK)

        has_parent = F.col("__parentId").isNotNull()
        products   = raw.filter(~has_parent)
        children   = raw.filter(has_parent).withColumn("_gid_type", F.element_at(F.split("id", "/"), -2))

        variants_c      = children.filter(F.col("_gid_type") == "ProductVariant")
        product_metas_c = children.filter(
            (F.col("_gid_type") == "Metafield") & F.col("__parentId").contains("/Product/"))
        variant_metas_c = children.filter(
            (F.col("_gid_type") == "Metafield") & F.col("__parentId").contains("/ProductVariant/"))

        products = _coerce_struct(products, "category",      _CATEGORY_SCHEMA)
        products = _coerce_struct(products, "priceRangeV2",  _PRICE_RANGE_SCHEMA)
        products = _coerce_struct(products, "variantsCount", _VARIANTS_COUNT_SCHEMA)
        products = _coerce_array(products,  "options",       _OPTIONS_SCHEMA)
        for col_name, dtype in _VARIANT_CHILD_COLUMNS:
            variants_c = _ensure_column(variants_c, col_name, dtype)
        variants_c = _coerce_struct(variants_c, "inventoryItem", _INVENTORY_ITEM_SCHEMA)
        for col_name, dtype in _METAFIELD_COLUMNS:
            product_metas_c = _ensure_column(product_metas_c, col_name, dtype)
            variant_metas_c = _ensure_column(variant_metas_c, col_name, dtype)

        b = {}
        b["Brz_Shopify_products"] = products.select(
            "_store_id", "id", "legacyResourceId", "storefrontId",
            "title", "productType", "createdAt", "updatedAt",
            F.col("variantsCount.count").alias("variantsCount"))
        b["Brz_Shopify_products_category"] = (
            products.filter(F.col("category").isNotNull())
                    .select("_store_id", F.col("id").alias("_product_gid"),
                            F.col("category.id").alias("id"),
                            F.col("category.name").alias("name"),
                            F.col("category.fullName").alias("fullName"),
                            F.col("category.isArchived").alias("isArchived")))
        b["Brz_Shopify_products_priceRange"] = (
            products.filter(F.col("priceRangeV2").isNotNull())
                    .select("_store_id", F.col("id").alias("_product_gid"),
                            F.col("priceRangeV2.minVariantPrice.amount").alias("minVariantPriceAmount"),
                            F.col("priceRangeV2.maxVariantPrice.amount").alias("maxVariantPriceAmount")))
        b["Brz_Shopify_products_options"] = (
            products.filter(F.col("options").isNotNull())
                    .select("_store_id", F.col("id").alias("_product_gid"),
                            F.explode(F.col("options")).alias("opt"))
                    .select("_store_id", "_product_gid",
                            F.col("opt.id").alias("id"),
                            F.col("opt.name").alias("name"),
                            F.col("opt.position").alias("position"),
                            F.concat_ws(", ", F.col("opt.values")).alias("values")))
        b["Brz_Shopify_products_metafields"] = product_metas_c.select(
            "_store_id", F.col("__parentId").alias("_product_gid"),
            F.col("id").alias("metafieldId"), "legacyResourceId", "key", "type", "value")
        b["Brz_Shopify_productVariants"] = variants_c.select(
            "_store_id", F.col("__parentId").alias("_product_gid"),
            "id", "legacyResourceId", "storefrontId", "displayName",
            "position", "price", "sku", "createdAt",
            F.col("inventoryItem.measurement.weight.value").alias("weight"),
            F.col("inventoryItem.measurement.weight.unit").alias("weightUnit"))
        b["Brz_Shopify_productVariants_metafields"] = variant_metas_c.select(
            "_store_id", F.col("__parentId").alias("_product_variant_gid"),
            F.col("id").alias("metafieldId"), "legacyResourceId", "key", "type", "value")
        return b

    IS_OVERWRITE      = True
    query_builder     = build_products_query
    overwrite_builder = build_products_overwrite_tables

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## FulfillmentOrders process (full overwrite)

# CELL ********************

if APICall == "fulfillmentOrders":
    print(f"APICall: {APICall}")

    # ── Schema constants ──────────────────────────────────────────────────────

    _DELIVERY_METHOD_SCHEMA = StructType([
        StructField("id", StringType()), StructField("methodType", StringType()),
    ])
    _DESTINATION_SCHEMA = StructType([
        StructField(n, StringType()) for n in
        ["id", "address1", "city", "company", "countryCode", "email",
         "firstName", "lastName", "phone", "province", "zip"]
    ])
    _ORDER_REF_SCHEMA     = StructType([StructField("id", StringType())])
    _WEIGHT_SCHEMA        = StructType([StructField("unit", StringType()), StructField("value", StringType())])
    _LINE_ITEM_REF_SCHEMA = StructType([
        StructField(n, StringType()) for n in ["title", "sku", "variantTitle", "vendor"]
    ])
    _FULFILLMENT_CHILD_COLUMNS = [
        ("createdAt",           StringType()),
        ("deliveredAt",         StringType()),
        ("displayStatus",       StringType()),
        ("estimatedDeliveryAt", StringType()),
        ("inTransitAt",         StringType()),
        ("legacyResourceId",    StringType()),
        ("name",                StringType()),
        ("requiresShipping",    BooleanType()),
        ("status",              StringType()),
        ("totalQuantity",       LongType()),
        ("updatedAt",           StringType()),
    ]

    # ── GraphQL query (no watermark filter — always full) ─────────────────────

    def build_fulfillment_orders_query(_: str) -> str:
        return """
        {
          fulfillmentOrders {
            edges {
              node {
                id createdAt fulfillAt fulfillBy status updatedAt
                deliveryMethod { id methodType }
                destination {
                  id address1 city company countryCode email
                  firstName lastName phone province zip
                }
                order { id }
                fulfillments {
                  edges {
                    node {
                      id createdAt deliveredAt displayStatus estimatedDeliveryAt
                      inTransitAt legacyResourceId name requiresShipping
                      status totalQuantity updatedAt
                    }
                  }
                }
                lineItems {
                  edges {
                    node {
                      id
                      weight { unit value }
                      lineItem { title sku variantTitle vendor }
                    }
                  }
                }
              }
            }
          }
        }
        """

    # ── Overwrite table builder ───────────────────────────────────────────────

    def build_fulfillment_orders_overwrite_tables(spark_path: str, store_id: str) -> dict:
        raw = (spark.read.option("multiLine", False).json(spark_path)
                   .withColumn("_store_id", F.lit(store_id)))
        raw.persist(StorageLevel.MEMORY_AND_DISK)

        has_parent     = F.col("__parentId").isNotNull()
        fo_root        = raw.filter(~has_parent)
        children       = raw.filter(has_parent).withColumn("_gid_type", F.element_at(F.split("id", "/"), -2))
        fulfillments_c = children.filter(F.col("_gid_type") == "Fulfillment")
        foli_c         = children.filter(F.col("_gid_type") == "FulfillmentOrderLineItem")

        fo_root = _coerce_struct(fo_root, "deliveryMethod", _DELIVERY_METHOD_SCHEMA)
        fo_root = _coerce_struct(fo_root, "destination",    _DESTINATION_SCHEMA)
        fo_root = _coerce_struct(fo_root, "order",          _ORDER_REF_SCHEMA)
        foli_c  = _coerce_struct(foli_c,  "weight",         _WEIGHT_SCHEMA)
        foli_c  = _coerce_struct(foli_c,  "lineItem",       _LINE_ITEM_REF_SCHEMA)
        for col_name, dtype in _FULFILLMENT_CHILD_COLUMNS:
            fulfillments_c = _ensure_column(fulfillments_c, col_name, dtype)

        b = {}
        b["Brz_Shopify_fulfillmentOrders"] = fo_root.select(
            "_store_id", "id", "createdAt", "fulfillAt", "fulfillBy", "status", "updatedAt")
        b["Brz_Shopify_fulfillmentOrders_deliveryMethod"] = (
            fo_root.filter(F.col("deliveryMethod").isNotNull())
                   .select("_store_id", F.col("id").alias("_fulfillment_order_gid"),
                           F.col("deliveryMethod.id").alias("id"),
                           F.col("deliveryMethod.methodType").alias("methodType")))
        b["Brz_Shopify_fulfillmentOrders_destination"] = (
            fo_root.filter(F.col("destination").isNotNull())
                   .select("_store_id", F.col("id").alias("_fulfillment_order_gid"),
                           F.col("destination.id").alias("id"),
                           F.col("destination.address1").alias("address1"),
                           F.col("destination.city").alias("city"),
                           F.col("destination.company").alias("company"),
                           F.col("destination.countryCode").alias("countryCode"),
                           F.col("destination.email").alias("email"),
                           F.col("destination.firstName").alias("firstName"),
                           F.col("destination.lastName").alias("lastName"),
                           F.col("destination.phone").alias("phone"),
                           F.col("destination.province").alias("province"),
                           F.col("destination.zip").alias("zip")))
        b["Brz_Shopify_fulfillmentOrders_order"] = (
            fo_root.filter(F.col("order").isNotNull())
                   .select("_store_id", F.col("id").alias("_fulfillment_order_gid"),
                           F.col("order.id").alias("orderId")))
        b["Brz_Shopify_fulfillmentOrders_fulfillments"] = fulfillments_c.select(
            "_store_id", F.col("__parentId").alias("_fulfillment_order_gid"),
            "id", "createdAt", "deliveredAt", "displayStatus", "estimatedDeliveryAt",
            "inTransitAt", "legacyResourceId", "name", "requiresShipping",
            "status", "totalQuantity", "updatedAt")
        b["Brz_Shopify_fulfillmentOrders_lineItems"] = foli_c.select(
            "_store_id", F.col("__parentId").alias("_fulfillment_order_gid"),
            "id",
            F.col("lineItem.title").alias("productTitle"),
            F.col("lineItem.sku").alias("sku"),
            F.col("lineItem.variantTitle").alias("variantTitle"),
            F.col("lineItem.vendor").alias("vendor"))
        b["Brz_Shopify_fulfillmentOrders_lineItems_weight"] = (
            foli_c.filter(F.col("weight").isNotNull())
                  .select("_store_id", F.col("id").alias("_fo_line_item_gid"),
                          F.col("weight.unit").alias("unit"),
                          F.col("weight.value").alias("value")))
        return b

    IS_OVERWRITE      = True
    query_builder     = build_fulfillment_orders_query
    overwrite_builder = build_fulfillment_orders_overwrite_tables

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if query_builder is None:
    raise ValueError(
        f"Unsupported APICall='{APICall}'. "
        f"Supported values: orders, customers, products, fulfillmentOrders"
    )
if IS_OVERWRITE and overwrite_builder is None:
    raise ValueError(f"APICall='{APICall}' is marked as overwrite but overwrite_builder was not set.")
if not IS_OVERWRITE and (bronze_builder is None or pk_map is None):
    raise ValueError(f"APICall='{APICall}' is incremental but bronze_builder or pk_map was not set.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Delta upsert helpers (incremental path only) ──────────────────────────────

def _upcast_null_columns(df: DataFrame) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, NullType):
            df = df.withColumn(field.name, F.col(field.name).cast("string"))
    return df

def _fix_target_null_columns(table_name: str):
    try:
        existing = spark.table(table_name)
    except Exception:
        return  # stale catalog entry — caller will recreate
    void_names = {f.name for f in existing.schema.fields if isinstance(f.dataType, NullType)}
    if not void_names:
        return
    cols = [
        F.lit(None).cast("string").alias(f.name) if f.name in void_names else F.col(f.name)
        for f in existing.schema.fields
    ]
    (existing.select(*cols).write
             .format("delta").mode("overwrite")
             .option("overwriteSchema", "true")
             .saveAsTable(table_name))
    print(f"    Recast NullType columns in {table_name}: {sorted(void_names)}")

def upsert_to_delta(df: DataFrame, table_name: str, pk_map: dict) -> int:
    keys = pk_map[table_name]
    df   = df.dropDuplicates(keys)
    df   = _upcast_null_columns(df)
    df.persist(StorageLevel.MEMORY_AND_DISK)
    written_count = df.count()
    if written_count == 0:
        df.unpersist()
        return 0
    try:
        if not spark.catalog.tableExists(table_name):
            df.write.format("delta").mode("overwrite").saveAsTable(table_name)
            print(f"    Created  {table_name}: {written_count:,} rows")
            return written_count
        _fix_target_null_columns(table_name)
        merge_cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        try:
            (DeltaTable.forName(spark, table_name)
                       .alias("t")
                       .merge(df.alias("s"), merge_cond)
                       .whenMatchedUpdateAll()
                       .whenNotMatchedInsertAll()
                       .execute())
        except Exception as e:
            if "DELTA_TABLE_NOT_FOUND" not in str(e):
                raise
            # Stale catalog entry — Delta file is gone; recreate
            df.write.format("delta").mode("overwrite").saveAsTable(table_name)
            print(f"    Created  {table_name}: {written_count:,} rows (recreated after stale catalog)")
            return written_count
        print(f"    Upserted {table_name}: {written_count:,} rows")
        return written_count
    finally:
        df.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Audit connection ──────────────────────────────────────────────────────────

_audit_counter_lock = threading.Lock()
_audit_counter = 0

def _make_id_run() -> int:
    global _audit_counter
    with _audit_counter_lock:
        _audit_counter = (_audit_counter + 1) % 1000
        counter = _audit_counter
    return int(time.time() * 1000) * 1000 + counter

def _open_audit_connection() -> pyodbc.Connection:
    token        = notebookutils.credentials.getToken("pbi")
    token_bytes  = bytes(token, "UTF-16-LE")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={WAREHOUSE_SQL_HOST},1433;"
        f"Database={WAREHOUSE_NAME};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )
    return pyodbc.connect(conn_str, attrs_before={1256: token_struct})

try:
    _audit_conn = _open_audit_connection()
    _audit_conn.autocommit = True
    print("Audit connection: connected.")
except Exception as _e:
    _audit_conn = None
    print(f"Audit connection FAILED: {_e} — ingestion will continue without audit rows.")

_AUDIT_SQL = f"""
INSERT INTO {AUDIT_TABLE}
    (ID_Run, ETL_RunTime, PipelineRun, Transformed_Filename, Source,
     LogMessage, Status, Start_Time, End_Time, Record_Count, Duration,
     Source_Table, Target_Table)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

def write_audit_row(*, store_id, run_ts, file_path, target_table, record_count,
                    status, log_message, start_time, end_time):
    if _audit_conn is None:
        return
    duration_sec = int(round((end_time - start_time).total_seconds()))
    try:
        cur = _audit_conn.cursor()
        cur.execute(_AUDIT_SQL, (
            _make_id_run(), NOTEBOOK_START_UTC, PIPELINE_RUN_RESOLVED,
            file_path, "Shopify", log_message, status,
            start_time, end_time, int(record_count), duration_sec,
            RAW_FILES_TABLE, target_table,
        ))
        cur.close()
    except Exception as audit_err:
        print(f"    AUDIT WRITE FAILED for {target_table}: {audit_err}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Phase 1 · Raw landing ─────────────────────────────────────────────────────

file_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

if IS_OVERWRITE:

    # ── Overwrite path: parallel full extract, no watermark or queue ──────────

    print(f"\n{'=' * 60}")
    print(f"  Full extract [{ENTITY}] — {len(STORES)} store(s) in parallel")
    print(f"{'=' * 60}")

    def _extract_store_full(store: dict):
        store_id = store["store_id"]
        shop     = store["shop"]
        token    = mssparkutils.credentials.getSecret(KEY_VAULT_URL, store["secret_name"])
        tprint(f"\n[{store_id}] Starting full extract")
        inner_query  = query_builder(None)
        op_id        = start_bulk_operation(shop, token, inner_query, store_id)
        download_url = wait_for_bulk_operation(shop, token, store_id, op_id)
        if not download_url:
            tprint(f"  [{store_id}] No records returned")
            return None
        file_path = f"{RAW_FILES_ROOT}/{store_id}/{file_ts}.jsonl"
        stream_jsonl_to_file(download_url, file_path, store_id)
        return file_path

    with ThreadPoolExecutor(max_workers=len(STORES)) as pool:
        futures = {pool.submit(_extract_store_full, store): store["store_id"] for store in STORES}
        for future in as_completed(futures):
            sid = futures[future]
            try:
                fp = future.result()
                if fp:
                    store_files[sid] = fp
            except Exception as e:
                tprint(f"\n  ERROR [{sid}]: {e}")
                raise  # fail fast — don't overwrite with partial data

    if not store_files:
        print(f"\n  No data returned from any store for [{ENTITY}].  Exiting.")
    else:
        print(f"\n  Full extract complete [{ENTITY}]. {len(store_files)} store(s) downloaded.")

else:

    # ── Incremental path: watermark + queue ───────────────────────────────────

    def process_store(store: dict, run_ts: str, file_ts: str):
        store_id  = store["store_id"]
        shop      = store["shop"]
        token     = mssparkutils.credentials.getSecret(KEY_VAULT_URL, store["secret_name"])
        watermark = get_watermark(store_id, ENTITY)
        is_full   = (watermark == EPOCH)

        tprint(f"\n{'=' * 60}")
        tprint(f"  Store    : {store_id}")
        tprint(f"  Entity   : {ENTITY}")
        tprint(f"  Mode     : {'FULL LOAD' if is_full else 'INCREMENTAL'}")
        tprint(f"  Watermark: {watermark}")
        tprint(f"{'=' * 60}")

        inner_query  = query_builder(watermark)
        op_id        = start_bulk_operation(shop, token, inner_query, store_id)
        download_url = wait_for_bulk_operation(shop, token, store_id, op_id)

        if not download_url:
            tprint(f"  [{store_id}] No records returned — watermark unchanged")
            return

        file_path  = f"{RAW_FILES_ROOT}/{store_id}/{file_ts}.jsonl"
        line_count = stream_jsonl_to_file(download_url, file_path, store_id)

        register_raw_file(store_id, run_ts, file_path, line_count)
        set_watermark(store_id, ENTITY, run_ts)
        tprint(f"  [{store_id}] Watermark -> {run_ts}")


    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    print(f"\n{'=' * 60}")
    print(f"  Raw landing [{ENTITY}] — {len(STORES)} store(s) in parallel")
    print(f"{'=' * 60}")

    landing_errors = []
    with ThreadPoolExecutor(max_workers=len(STORES)) as pool:
        futures = {
            pool.submit(process_store, store, run_ts, file_ts): store["store_id"]
            for store in STORES
        }
        for future in as_completed(futures):
            sid = futures[future]
            try:
                future.result()
            except Exception as e:
                landing_errors.append((sid, e))
                tprint(f"\n  ERROR [{sid}]: {e}")

    print(f"\n{'=' * 60}")
    if landing_errors:
        print(f"  Raw landing finished with {len(landing_errors)} error(s):")
        for sid, e in landing_errors:
            print(f"    {sid}: {e}")
    else:
        print(f"  Raw landing complete [{ENTITY}].")
    print(f"{'=' * 60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Phase 2 · Bronze ingestion ────────────────────────────────────────────────

total_written = 0

if IS_OVERWRITE:

    # ── Overwrite path: parse all stores, union, overwrite Delta tables ───────

    if store_files:
        print(f"\n{'=' * 60}")
        print(f"  Parsing JSONL [{ENTITY}]")
        print(f"{'=' * 60}")

        tables_per_store = {}
        for sid, fp in store_files.items():
            spark_path = fp.replace("/lakehouse/default/", "")
            print(f"  [{sid}] Reading {spark_path}")
            tables_per_store[sid] = overwrite_builder(spark_path, sid)

        all_table_names = sorted({n for t in tables_per_store.values() for n in t})
        unioned = {}
        for table_name in all_table_names:
            dfs = [t[table_name] for t in tables_per_store.values() if table_name in t]
            merged = dfs[0]
            for df in dfs[1:]:
                merged = merged.unionByName(df, allowMissingColumns=True)
            unioned[table_name] = merged

        print(f"\n{'=' * 60}")
        print(f"  Writing Delta tables (full overwrite) [{ENTITY}]")
        print(f"{'=' * 60}")

        for table_name, df in unioned.items():
            t_start = datetime.now(timezone.utc)
            df.persist(StorageLevel.MEMORY_AND_DISK)
            try:
                row_count = df.count()
                (df.write
                   .format("delta")
                   .mode("overwrite")
                   .option("overwriteSchema", "true")
                   .saveAsTable(table_name))
                total_written += row_count
                print(f"  Overwrote {table_name}: {row_count:,} rows")
                t_end = datetime.now(timezone.utc)
                write_audit_row(
                    store_id="all", run_ts=file_ts, file_path=RAW_FILES_ROOT,
                    target_table=table_name, record_count=row_count, status="Success",
                    log_message=f"Overwrote {row_count:,} rows",
                    start_time=t_start, end_time=t_end,
                )
            except Exception as e:
                t_end   = datetime.now(timezone.utc)
                err_msg = f"{type(e).__name__}: {e}"
                print(f"  FAILED   {table_name}: {err_msg}")
                print(traceback.format_exc())
                write_audit_row(
                    store_id="all", run_ts=file_ts, file_path=RAW_FILES_ROOT,
                    target_table=table_name, record_count=0, status="Failed",
                    log_message=err_msg[:4000], start_time=t_start, end_time=t_end,
                )
                raise
            finally:
                df.unpersist()

        spark.catalog.clearCache()

else:

    # ── Incremental path: process queue, upsert per file ─────────────────────

    ingested_at   = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    pending_files = get_pending_files()

    if not pending_files:
        print(f"No pending [{ENTITY}] files to process.")
    else:
        print(f"Found {len(pending_files)} [{ENTITY}] file(s) to process.\n")

    for file_meta in pending_files:
        store_id  = file_meta["store_id"]
        run_ts    = file_meta["run_ts"]
        file_path = file_meta["file_path"]

        print(f"\n{'=' * 60}")
        print(f"  Store : {store_id}")
        print(f"  Run ts: {run_ts}")
        print(f"  File  : {file_path}")
        print(f"{'=' * 60}")

        if not os.path.exists(file_path):
            print(f"  ERROR: file not found, skipping.")
            continue

        spark_path = file_path.replace("/lakehouse/default/", "")
        print(f"  Spark path: {spark_path}")
        print("  Building bronze DataFrames from JSONL...")

        buckets = bronze_builder(spark_path, store_id, ingested_at)

        print("\n  Writing tables...")
        for table_name, df in buckets.items():
            t_start = datetime.now(timezone.utc)
            try:
                written = upsert_to_delta(df, table_name, pk_map)
                total_written += written
                t_end = datetime.now(timezone.utc)
                write_audit_row(
                    store_id=store_id, run_ts=run_ts, file_path=file_path,
                    target_table=table_name, record_count=written, status="Success",
                    log_message=f"Upserted {written:,} rows" if written else "No rows in this file",
                    start_time=t_start, end_time=t_end,
                )
            except Exception as e:
                t_end   = datetime.now(timezone.utc)
                err_msg = f"{type(e).__name__}: {e}"
                print(f"    FAILED {table_name}: {err_msg}")
                print(traceback.format_exc())
                write_audit_row(
                    store_id=store_id, run_ts=run_ts, file_path=file_path,
                    target_table=table_name, record_count=0, status="Failed",
                    log_message=err_msg[:4000], start_time=t_start, end_time=t_end,
                )

        spark.catalog.clearCache()
        mark_file_processed(store_id, run_ts)
        print(f"\n  Marked processed: {file_path}")

try:
    if _audit_conn is not None:
        _audit_conn.close()
except Exception:
    pass

print(f"\n{'=' * 60}")
print(f"  Bronze ingestion complete [{ENTITY}].  Total rows written: {total_written:,}")
print(f"{'=' * 60}")

mssparkutils.notebook.exit(str({"Entity": ENTITY, "Record_Count": total_written}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
