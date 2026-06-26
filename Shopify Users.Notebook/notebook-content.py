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

# ── Fabric Notebook · Shopify Customers (full extract → Delta) ──────────────
# Single-cell notebook.  Each run:
#   1. Pulls ALL customers from each store via Shopify Bulk Operations
#   2. Parses the JSONL into 5 DataFrames
#   3. OVERWRITES the 5 Delta tables in lh_core_bronze with the latest snapshot
#
# Tables produced:
#   Brz_Shopify_customers                  (root)
#   Brz_Shopify_customers_amountSpent      (nested 1:1 — MoneyV2)
#   Brz_Shopify_customers_defaultAddress   (nested 1:1 — MailingAddress)
#   Brz_Shopify_customers_lastOrder        (nested 1:1 — Order back-ref)
#   Brz_Shopify_customers_metafields       (child connection — Metafield)
#
# Attach to lh_core_bronze.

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
    StructType, StructField, StringType, LongType
)
from pyspark.storagelevel import StorageLevel
from notebookutils import mssparkutils

SHOPIFY_API_VERSION = "2024-10"
RAW_FILES_ROOT      = "/lakehouse/default/Files/shopify/customers"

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
CUSTOMERS_QUERY = """
{
  customers {
    edges {
      node {
        id
        legacyResourceId
        createdAt
        updatedAt
        displayName
        email
        firstName
        lastName
        numberOfOrders
        state
        tags

        amountSpent { amount currencyCode }

        defaultAddress {
          id address1 address2 city country countryCodeV2
          province provinceCode zip
        }

        lastOrder { id }

        metafields {
          edges {
            node {
              id
              legacyResourceId
              description
              key
              type
              value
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
    store_id = store["store_id"]
    shop     = store["shop"]
    token    = get_secret(store["secret_name"])

    tprint(f"\n[{store_id}] Starting extract")
    start_bulk_operation(shop, token, CUSTOMERS_QUERY, store_id)
    download_url = wait_for_bulk_operation(shop, token, store_id)
    if not download_url:
        tprint(f"  [{store_id}] No records returned")
        return None

    file_path = f"{RAW_FILES_ROOT}/{store_id}/{FILE_TS}.jsonl"
    stream_jsonl_to_file(download_url, file_path, store_id)
    return file_path


# ── Schema coercion helpers ──────────────────────────────────────────────────
# Spark JSON inference can mis-type fields that are null in every row of a
# file (e.g. defaultAddress = null for every customer).  Patch with typed
# nulls so downstream selects always succeed.

def _is_struct(df: DataFrame, col_name: str) -> bool:
    return col_name in df.columns and isinstance(df.schema[col_name].dataType, StructType)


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

_LAST_ORDER_SCHEMA = StructType([
    StructField("id", StringType()),
])

# Columns that may be absent from metafield rows if a store has none in
# this file.  Types match what Spark infers from real data.
_METAFIELD_CHILD_COLUMNS = [
    ("legacyResourceId", StringType()),
    ("description",      StringType()),
    ("key",              StringType()),
    ("type",             StringType()),
    ("value",            StringType()),
]


def _coerce_struct(df: DataFrame, col_name: str, schema: StructType) -> DataFrame:
    if not _is_struct(df, col_name):
        df = df.withColumn(col_name, F.lit(None).cast(schema))
    return df

def _ensure_column(df: DataFrame, col_name: str, dtype) -> DataFrame:
    if col_name not in df.columns:
        df = df.withColumn(col_name, F.lit(None).cast(dtype))
    return df


# ── Parse one store's JSONL into 5 DataFrames ────────────────────────────────
def build_store_dataframes(spark_path: str, store_id: str) -> dict:
    raw = (spark.read
                .option("multiLine", False)
                .json(spark_path)
                .withColumn("_store_id", F.lit(store_id)))

    has_parent = F.col("__parentId").isNotNull()
    customers  = raw.filter(~has_parent)
    children   = (raw.filter(has_parent)
                     .withColumn("_gid_type", F.element_at(F.split("id", "/"), -2)))

    metafields_c = children.filter(F.col("_gid_type") == "Metafield")

    # Patch missing structs on the customers root
    customers = _coerce_struct(customers, "amountSpent",    _AMOUNT_SPENT_SCHEMA)
    customers = _coerce_struct(customers, "defaultAddress", _DEFAULT_ADDRESS_SCHEMA)
    customers = _coerce_struct(customers, "lastOrder",      _LAST_ORDER_SCHEMA)

    # Patch potentially-missing columns on metafields
    for col_name, dtype in _METAFIELD_CHILD_COLUMNS:
        metafields_c = _ensure_column(metafields_c, col_name, dtype)

    return {
        # Customers root
        "Brz_Shopify_customers": customers.select(
            "_store_id",
            "id",
            "legacyResourceId",
            "createdAt",
            "updatedAt",
            "displayName",
            "email",
            "firstName",
            "lastName",
            "numberOfOrders",
            "state",
            F.concat_ws(", ", "tags").alias("tags"),
        ),

        # Nested 1:1 — amountSpent (MoneyV2)
        "Brz_Shopify_customers_amountSpent": (
            customers.filter(F.col("amountSpent").isNotNull())
                     .select("_store_id",
                             F.col("id").alias("_customer_gid"),
                             F.col("amountSpent.amount").alias("amount"),
                             F.col("amountSpent.currencyCode").alias("currencyCode"))
        ),

        # Nested 1:1 — defaultAddress (MailingAddress)
        "Brz_Shopify_customers_defaultAddress": (
            customers.filter(F.col("defaultAddress").isNotNull())
                     .select("_store_id",
                             F.col("id").alias("_customer_gid"),
                             F.col("defaultAddress.id").alias("id"),
                             F.col("defaultAddress.address1").alias("address1"),
                             F.col("defaultAddress.address2").alias("address2"),
                             F.col("defaultAddress.city").alias("city"),
                             F.col("defaultAddress.country").alias("country"),
                             F.col("defaultAddress.countryCodeV2").alias("countryCodeV2"),
                             F.col("defaultAddress.province").alias("province"),
                             F.col("defaultAddress.provinceCode").alias("provinceCode"),
                             F.col("defaultAddress.zip").alias("zip"))
        ),

        # Nested 1:1 — lastOrder (Order back-ref, just the GID)
        "Brz_Shopify_customers_lastOrder": (
            customers.filter(F.col("lastOrder").isNotNull())
                     .select("_store_id",
                             F.col("id").alias("_customer_gid"),
                             F.col("lastOrder.id").alias("orderId"))
        ),

        # Child connection — metafields
        "Brz_Shopify_customers_metafields": metafields_c.select(
            "_store_id",
            F.col("__parentId").alias("_customer_gid"),
            F.col("id").alias("metafieldId"),
            "legacyResourceId",
            "description",
            "key",
            "type",
            "value",
        ),
    }


# ── Main: extract every store, union, overwrite tables ───────────────────────
print(f"\n{'=' * 60}")
print(f"  Customers full extract — {len(STORES)} store(s)")
print(f"  Run time: {NOTEBOOK_START_UTC}")
print(f"{'=' * 60}")

# 1. Extract all stores in parallel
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
            raise

if not store_files:
    print("\nNo data returned from any store.  Exiting without touching tables.")
else:
    # 2. Parse each store's JSONL
    print(f"\n{'=' * 60}")
    print(f"  Parsing JSONL and building DataFrames")
    print(f"{'=' * 60}")

    tables_per_store = {}
    for store_id, file_path in store_files.items():
        spark_path = file_path.replace("/lakehouse/default/", "")
        print(f"  [{store_id}] Reading {spark_path}")
        tables_per_store[store_id] = build_store_dataframes(spark_path, store_id)

    # 3. Union same-named tables across stores
    all_table_names = sorted({n for store_tables in tables_per_store.values() for n in store_tables})
    unioned = {}
    for table_name in all_table_names:
        dfs = [t[table_name] for t in tables_per_store.values() if table_name in t]
        merged = dfs[0]
        for df in dfs[1:]:
            merged = merged.unionByName(df, allowMissingColumns=True)
        unioned[table_name] = merged

    # 4. Overwrite each Delta table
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
print(f"  Customers extract complete.")
print(f"{'=' * 60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
