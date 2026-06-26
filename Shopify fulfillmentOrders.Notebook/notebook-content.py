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
# META       "default_warehouse": "f176dd3c-98e4-ab0d-4fd9-38c7ce450a75",
# META       "known_warehouses": [
# META         {
# META           "id": "f176dd3c-98e4-ab0d-4fd9-38c7ce450a75",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ── Fabric Notebook · Shopify FulfillmentOrders (full extract → Delta) ──────
# Single-cell notebook.  Each run:
#   1. Pulls ALL fulfillmentOrders from each store via Shopify Bulk Operations
#   2. Parses the JSONL into 7 DataFrames
#   3. OVERWRITES the 7 Delta tables in lh_core_bronze with the latest snapshot
#
# No queues, watermarks, merge logic, or partition management.  If the run
# completes, the tables reflect the current state of Shopify.  If it fails
# mid-way, re-run and you get a fresh snapshot.
#
# Attach to lh_core_bronze.  /lakehouse/default/Files/ writes go to the
# lakehouse Files area; tables land directly in the lakehouse Tables area.

# ── Parameters ───────────────────────────────────────────────────────────────
KEY_VAULT_URL = "https://kv-core-dataplatform-01.vault.azure.net/"


# ── Imports & constants ──────────────────────────────────────────────────────
import os
import time
import threading
import traceback
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from pyspark.sql import functions as F, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, BooleanType, LongType
)
from pyspark.storagelevel import StorageLevel
from notebookutils import mssparkutils

SHOPIFY_API_VERSION = "2024-10"
RAW_FILES_ROOT      = "/lakehouse/default/Files/shopify/fulfillmentOrders"

STORES = [
    {
        "store_id":    "biocidin",
        "shop":        "bio-botanical-research.myshopify.com",
        "secret_name": "shopify-graphql-biocidin-token",
    },
    {
        "store_id":    "cellcore",
        "shop":        "cellcore-biosciences.myshopify.com",
        "secret_name": "shopify-graphql-cellcore-token",
    },
]

NOTEBOOK_START_UTC = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
FILE_TS            = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

_print_lock = threading.Lock()
def tprint(*args, **kwargs):
    with _print_lock:
        print(*args, **kwargs)


# ── Shopify GraphQL / Bulk Operation helpers ─────────────────────────────────
def get_secret(secret_name: str) -> str:
    return mssparkutils.credentials.getSecret(KEY_VAULT_URL, secret_name)

_BULK_RUN_MUTATION = """
mutation ($query: String!) {
  bulkOperationRunQuery(query: $query) {
    bulkOperation { id status }
    userErrors { field message }
  }
}
"""

_BULK_POLL_QUERY = """
{ currentBulkOperation { id status errorCode url objectCount } }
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
    url  = f"https://{shop}/admin/api/{SHOPIFY_API_VERSION}/graphql.json"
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
        tprint(f"  [{store_id}] Cancelling existing operation {op['id']}...")
        _gql(shop, token, {"query": _BULK_CANCEL_MUTATION, "variables": {"id": op["id"]}})
    while True:
        time.sleep(10)
        data = _gql(shop, token, {"query": _BULK_POLL_QUERY})
        op   = data["data"]["currentBulkOperation"]
        if not op or op["status"] not in ("RUNNING", "CREATED", "CANCELING"):
            break

def start_bulk_operation(shop: str, token: str, inner_query: str, store_id: str):
    _cancel_and_wait(shop, token, store_id)
    data   = _gql(shop, token, {"query": _BULK_RUN_MUTATION, "variables": {"query": inner_query}})
    errors = data["data"]["bulkOperationRunQuery"]["userErrors"]
    if errors:
        raise RuntimeError(f"Bulk operation user errors: {errors}")
    op_id = data["data"]["bulkOperationRunQuery"]["bulkOperation"]["id"]
    tprint(f"  [{store_id}] Bulk operation started: {op_id}")

def wait_for_bulk_operation(shop: str, token: str, store_id: str) -> str | None:
    start    = time.time()
    interval = 5
    while True:
        data   = _gql(shop, token, {"query": _BULK_POLL_QUERY})
        op     = data["data"]["currentBulkOperation"]
        status = op["status"]
        tprint(f"  [{store_id}] Status: {status}  objects: {op.get('objectCount', '?')}")
        if status == "COMPLETED":
            return op.get("url")
        if status in ("FAILED", "CANCELED"):
            raise RuntimeError(f"Bulk operation {status}: {op.get('errorCode')}")
        elapsed  = time.time() - start
        interval = 5 if elapsed < 60 else (15 if elapsed < 600 else 30)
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


# ── GraphQL query (full extract, no filter) ──────────────────────────────────
FULFILLMENT_ORDERS_QUERY = """
{
  fulfillmentOrders {
    edges {
      node {
        id
        createdAt
        fulfillAt
        fulfillBy
        status
        updatedAt
        deliveryMethod { id methodType }
        destination {
          id address1 city company countryCode email firstName lastName
          phone province zip
        }
        order { id }
        fulfillments {
          edges {
            node {
              id createdAt deliveredAt displayStatus estimatedDeliveryAt
              inTransitAt legacyResourceId name requiresShipping status
              totalQuantity updatedAt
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


# ── Per-store extract ────────────────────────────────────────────────────────
def extract_store(store: dict) -> str | None:
    """Run a bulk extract for one store and return the local JSONL path
    (or None if Shopify returned no records).
    """
    store_id = store["store_id"]
    shop     = store["shop"]
    token    = get_secret(store["secret_name"])

    tprint(f"\n[{store_id}] Starting extract")
    start_bulk_operation(shop, token, FULFILLMENT_ORDERS_QUERY, store_id)
    download_url = wait_for_bulk_operation(shop, token, store_id)
    if not download_url:
        tprint(f"  [{store_id}] No records returned")
        return None

    file_path = f"{RAW_FILES_ROOT}/{store_id}/{FILE_TS}.jsonl"
    stream_jsonl_to_file(download_url, file_path, store_id)
    return file_path


# ── Schema coercion helpers ──────────────────────────────────────────────────
# Spark infers JSON schemas, but if every row in a file has e.g. an empty
# array or a null struct, the inferred type is wrong.  These helpers patch
# the schema so downstream selects always find the columns they expect.

def _is_struct(df: DataFrame, col_name: str) -> bool:
    return col_name in df.columns and isinstance(df.schema[col_name].dataType, StructType)

_DELIVERY_METHOD_SCHEMA = StructType([
    StructField("id", StringType()), StructField("methodType", StringType()),
])
_DESTINATION_SCHEMA = StructType([
    StructField(n, StringType()) for n in
    ["id", "address1", "city", "company", "countryCode", "email",
     "firstName", "lastName", "phone", "province", "zip"]
])
_ORDER_REF_SCHEMA   = StructType([StructField("id", StringType())])
_WEIGHT_SCHEMA      = StructType([StructField("unit", StringType()), StructField("value", StringType())])
_LINE_ITEM_REF_SCHEMA = StructType([
    StructField(n, StringType()) for n in ["title", "sku", "variantTitle", "vendor"]
])

# Columns that may be missing entirely if a store has zero fulfillment
# child rows in a file.  Types match what Spark would infer from real data.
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

def _coerce_struct(df: DataFrame, col_name: str, schema: StructType) -> DataFrame:
    if not _is_struct(df, col_name):
        df = df.withColumn(col_name, F.lit(None).cast(schema))
    return df

def _ensure_column(df: DataFrame, col_name: str, dtype) -> DataFrame:
    if col_name not in df.columns:
        df = df.withColumn(col_name, F.lit(None).cast(dtype))
    return df


# ── Parse one store's JSONL into 7 DataFrames ────────────────────────────────
def build_store_dataframes(spark_path: str, store_id: str) -> dict:
    raw = (spark.read
                .option("multiLine", False)
                .json(spark_path)
                .withColumn("_store_id", F.lit(store_id)))

    has_parent = F.col("__parentId").isNotNull()
    fo_root    = raw.filter(~has_parent)
    children   = (raw.filter(has_parent)
                     .withColumn("_gid_type", F.element_at(F.split("id", "/"), -2)))

    fulfillments_c = children.filter(F.col("_gid_type") == "Fulfillment")
    foli_c         = children.filter(F.col("_gid_type") == "FulfillmentOrderLineItem")

    # Patch missing columns / mis-inferred structs
    fo_root = _coerce_struct(fo_root, "deliveryMethod", _DELIVERY_METHOD_SCHEMA)
    fo_root = _coerce_struct(fo_root, "destination",    _DESTINATION_SCHEMA)
    fo_root = _coerce_struct(fo_root, "order",          _ORDER_REF_SCHEMA)
    foli_c  = _coerce_struct(foli_c,  "weight",         _WEIGHT_SCHEMA)
    foli_c  = _coerce_struct(foli_c,  "lineItem",       _LINE_ITEM_REF_SCHEMA)
    for col_name, dtype in _FULFILLMENT_CHILD_COLUMNS:
        fulfillments_c = _ensure_column(fulfillments_c, col_name, dtype)

    return {
        "Brz_Shopify_fulfillmentOrders": fo_root.select(
            "_store_id", "id", "createdAt", "fulfillAt", "fulfillBy", "status", "updatedAt",
        ),
        "Brz_Shopify_fulfillmentOrders_deliveryMethod": (
            fo_root.filter(F.col("deliveryMethod").isNotNull())
                   .select("_store_id",
                           F.col("id").alias("_fulfillment_order_gid"),
                           F.col("deliveryMethod.id").alias("id"),
                           F.col("deliveryMethod.methodType").alias("methodType"))
        ),
        "Brz_Shopify_fulfillmentOrders_destination": (
            fo_root.filter(F.col("destination").isNotNull())
                   .select("_store_id",
                           F.col("id").alias("_fulfillment_order_gid"),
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
                           F.col("destination.zip").alias("zip"))
        ),
        "Brz_Shopify_fulfillmentOrders_order": (
            fo_root.filter(F.col("order").isNotNull())
                   .select("_store_id",
                           F.col("id").alias("_fulfillment_order_gid"),
                           F.col("order.id").alias("orderId"))
        ),
        "Brz_Shopify_fulfillmentOrders_fulfillments": fulfillments_c.select(
            "_store_id",
            F.col("__parentId").alias("_fulfillment_order_gid"),
            "id",
            "createdAt", "deliveredAt", "displayStatus", "estimatedDeliveryAt",
            "inTransitAt", "legacyResourceId", "name", "requiresShipping",
            "status", "totalQuantity", "updatedAt",
        ),
        "Brz_Shopify_fulfillmentOrders_lineItems": foli_c.select(
            "_store_id",
            F.col("__parentId").alias("_fulfillment_order_gid"),
            "id",
            F.col("lineItem.title").alias("productTitle"),
            F.col("lineItem.sku").alias("sku"),
            F.col("lineItem.variantTitle").alias("variantTitle"),
            F.col("lineItem.vendor").alias("vendor"),
        ),
        "Brz_Shopify_fulfillmentOrders_lineItems_weight": (
            foli_c.filter(F.col("weight").isNotNull())
                  .select("_store_id",
                          F.col("id").alias("_fo_line_item_gid"),
                          F.col("weight.unit").alias("unit"),
                          F.col("weight.value").alias("value"))
        ),
    }


# ── Main: extract every store, union, overwrite tables ───────────────────────
print(f"\n{'=' * 60}")
print(f"  FulfillmentOrders full extract — {len(STORES)} store(s)")
print(f"  Run time: {NOTEBOOK_START_UTC}")
print(f"{'=' * 60}")

# 1. Extract all stores in parallel (independent Shopify bulk ops)
store_files = {}
with ThreadPoolExecutor(max_workers=len(STORES)) as pool:
    futures = {pool.submit(extract_store, store): store["store_id"] for store in STORES}
    for future in as_completed(futures):
        store_id = futures[future]
        try:
            file_path = future.result()
            if file_path:
                store_files[store_id] = file_path
        except Exception as e:
            print(f"\n  ERROR extracting {store_id}: {e}")
            raise   # fail fast — don't overwrite with partial data

if not store_files:
    print("\nNo data returned from any store.  Exiting without touching tables.")
else:
    # 2. Parse each store's JSONL and union by table
    print(f"\n{'=' * 60}")
    print(f"  Parsing JSONL and building DataFrames")
    print(f"{'=' * 60}")

    tables_per_store = {}
    for store_id, file_path in store_files.items():
        spark_path = file_path.replace("/lakehouse/default/", "")
        print(f"  [{store_id}] Reading {spark_path}")
        tables_per_store[store_id] = build_store_dataframes(spark_path, store_id)

    # Union same-named tables across stores (byName handles slight schema diffs)
    all_table_names = sorted({n for store_tables in tables_per_store.values() for n in store_tables})
    unioned = {}
    for table_name in all_table_names:
        dfs = [t[table_name] for t in tables_per_store.values() if table_name in t]
        merged = dfs[0]
        for df in dfs[1:]:
            merged = merged.unionByName(df, allowMissingColumns=True)
        unioned[table_name] = merged

    # 3. Overwrite each Delta table
    print(f"\n{'=' * 60}")
    print(f"  Writing Delta tables (full overwrite)")
    print(f"{'=' * 60}")

    for table_name, df in unioned.items():
        df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            row_count = df.count()
            (df.write
               .format("delta")
               .mode("overwrite")
               .option("overwriteSchema", "true")
               .saveAsTable(table_name))
            print(f"  Overwrote {table_name}: {row_count:,} rows")
        except Exception as e:
            print(f"  FAILED   {table_name}: {type(e).__name__}: {e}")
            print(traceback.format_exc())
            raise
        finally:
            df.unpersist()

    spark.catalog.clearCache()

print(f"\n{'=' * 60}")
print(f"  FulfillmentOrders extract complete.")
print(f"{'=' * 60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
