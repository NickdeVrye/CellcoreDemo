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

# ── Fabric Notebook · Shopify Products (full extract → Delta) ───────────────
# Single-cell notebook.  Each run:
#   1. Pulls ALL products + productVariants from each store via Bulk Operations
#   2. Parses the JSONL into 7 DataFrames
#   3. OVERWRITES the 7 Delta tables in lh_core_bronze with the latest snapshot
#
# Tables produced:
#   Brz_Shopify_products                       (root product)
#   Brz_Shopify_products_category              (nested 1:1 — Category)
#   Brz_Shopify_products_priceRange            (nested 1:1 — PriceRangeV2)
#   Brz_Shopify_products_options               (child connection — ProductOption)
#   Brz_Shopify_products_metafields            (child connection — Metafield)
#   Brz_Shopify_productVariants                (child connection — ProductVariant)
#   Brz_Shopify_productVariants_metafields     (grandchild — Metafield via __parentId)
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
    StructType, StructField, StringType, BooleanType, LongType, DoubleType, ArrayType
)
from pyspark.storagelevel import StorageLevel
from notebookutils import mssparkutils

SHOPIFY_API_VERSION = "2024-10"
RAW_FILES_ROOT      = "/lakehouse/default/Files/shopify/products"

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
# Shopify bulk-op rule: a connection can have nested connections, but only
# one connection per nesting level.  Variants and metafields are both
# connections, so we hoist variant.metafields to a separate connection at
# the same level — bulk export reassembles via __parentId.
#
# Note: weight and weightUnit were removed from ProductVariant in API
# 2024-01.  They now live on inventoryItem.measurement.weight.
PRODUCTS_QUERY = """
{
  products {
    edges {
      node {
        id
        legacyResourceId
        storefrontId
        title
        productType
        createdAt
        updatedAt
        variantsCount { count }

        category {
          id
          name
          fullName
          isArchived
        }

        priceRangeV2 {
          maxVariantPrice { amount }
          minVariantPrice { amount }
        }

        options {
          id
          name
          position
          values
        }

        metafields {
          edges {
            node {
              id
              legacyResourceId
              key
              type
              value
            }
          }
        }

        variants {
          edges {
            node {
              id
              legacyResourceId
              storefrontId
              displayName
              position
              price
              sku
              createdAt

              inventoryItem {
                measurement {
                  weight {
                    unit
                    value
                  }
                }
              }

              metafields {
                edges {
                  node {
                    id
                    legacyResourceId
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
    start_bulk_operation(shop, token, PRODUCTS_QUERY, store_id)
    download_url = wait_for_bulk_operation(shop, token, store_id)
    if not download_url:
        tprint(f"  [{store_id}] No records returned")
        return None

    file_path = f"{RAW_FILES_ROOT}/{store_id}/{FILE_TS}.jsonl"
    stream_jsonl_to_file(download_url, file_path, store_id)
    return file_path


# ── Schema coercion helpers ──────────────────────────────────────────────────
def _is_struct(df: DataFrame, col_name: str) -> bool:
    return col_name in df.columns and isinstance(df.schema[col_name].dataType, StructType)

# Nested struct schemas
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

_VARIANTS_COUNT_SCHEMA = StructType([
    StructField("count", LongType()),
])

# Options is an inline array of structs (not a connection)
_OPTIONS_SCHEMA = ArrayType(StructType([
    StructField("id",       StringType()),
    StructField("name",     StringType()),
    StructField("position", LongType()),
    StructField("values",   ArrayType(StringType())),
]))

# inventoryItem.measurement.weight nested struct
_INVENTORY_ITEM_SCHEMA = StructType([
    StructField("measurement", StructType([
        StructField("weight", StructType([
            StructField("unit",  StringType()),
            StructField("value", StringType()),
        ])),
    ])),
])

# Columns that may be missing from variant or metafield rows if a store has
# none of them in this file.  Types match what Spark infers from real data.
_VARIANT_CHILD_COLUMNS = [
    ("legacyResourceId", StringType()),
    ("storefrontId",     StringType()),
    ("displayName",      StringType()),
    ("position",         LongType()),
    ("price",            StringType()),    # Shopify returns price as a money string
    ("sku",              StringType()),
    ("createdAt",        StringType()),
]

_METAFIELD_CHILD_COLUMNS = [
    ("legacyResourceId", StringType()),
    ("key",              StringType()),
    ("type",             StringType()),
    ("value",            StringType()),
]


def _coerce_struct(df: DataFrame, col_name: str, schema: StructType) -> DataFrame:
    if not _is_struct(df, col_name):
        df = df.withColumn(col_name, F.lit(None).cast(schema))
    return df

def _coerce_array(df: DataFrame, col_name: str, schema: ArrayType) -> DataFrame:
    if col_name not in df.columns:
        df = df.withColumn(col_name, F.lit(None).cast(schema))
        return df
    dt = df.schema[col_name].dataType
    if not (isinstance(dt, ArrayType) and isinstance(dt.elementType, StructType)):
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
    products   = raw.filter(~has_parent)
    children   = (raw.filter(has_parent)
                     .withColumn("_gid_type", F.element_at(F.split("id", "/"), -2)))

    variants_c        = children.filter(F.col("_gid_type") == "ProductVariant")
    product_metas_c   = children.filter(
        (F.col("_gid_type") == "Metafield") &
        (F.col("__parentId").contains("/Product/"))
    )
    variant_metas_c   = children.filter(
        (F.col("_gid_type") == "Metafield") &
        (F.col("__parentId").contains("/ProductVariant/"))
    )

    # Patch missing structs / arrays on the products root
    products = _coerce_struct(products, "category",       _CATEGORY_SCHEMA)
    products = _coerce_struct(products, "priceRangeV2",   _PRICE_RANGE_SCHEMA)
    products = _coerce_struct(products, "variantsCount",  _VARIANTS_COUNT_SCHEMA)
    products = _coerce_array(products,  "options",        _OPTIONS_SCHEMA)

    # Patch potentially-missing scalar and struct columns on variants
    for col_name, dtype in _VARIANT_CHILD_COLUMNS:
        variants_c = _ensure_column(variants_c, col_name, dtype)
    variants_c = _coerce_struct(variants_c, "inventoryItem", _INVENTORY_ITEM_SCHEMA)

    # Patch potentially-missing columns on metafields
    for col_name, dtype in _METAFIELD_CHILD_COLUMNS:
        product_metas_c = _ensure_column(product_metas_c, col_name, dtype)
        variant_metas_c = _ensure_column(variant_metas_c, col_name, dtype)

    return {
        # Products root
        "Brz_Shopify_products": products.select(
            "_store_id",
            "id",
            "legacyResourceId",
            "storefrontId",
            "title",
            "productType",
            "createdAt",
            "updatedAt",
            F.col("variantsCount.count").alias("variantsCount"),
        ),

        # Nested 1:1 — category
        "Brz_Shopify_products_category": (
            products.filter(F.col("category").isNotNull())
                    .select("_store_id",
                            F.col("id").alias("_product_gid"),
                            F.col("category.id").alias("id"),
                            F.col("category.name").alias("name"),
                            F.col("category.fullName").alias("fullName"),
                            F.col("category.isArchived").alias("isArchived"))
        ),

        # Nested 1:1 — priceRange (min and max amounts only)
        "Brz_Shopify_products_priceRange": (
            products.filter(F.col("priceRangeV2").isNotNull())
                    .select("_store_id",
                            F.col("id").alias("_product_gid"),
                            F.col("priceRangeV2.minVariantPrice.amount").alias("minVariantPriceAmount"),
                            F.col("priceRangeV2.maxVariantPrice.amount").alias("maxVariantPriceAmount"))
        ),

        # Inline array — options (exploded to one row per option)
        "Brz_Shopify_products_options": (
            products.filter(F.col("options").isNotNull())
                    .select("_store_id",
                            F.col("id").alias("_product_gid"),
                            F.explode(F.col("options")).alias("opt"))
                    .select("_store_id", "_product_gid",
                            F.col("opt.id").alias("id"),
                            F.col("opt.name").alias("name"),
                            F.col("opt.position").alias("position"),
                            F.concat_ws(", ", F.col("opt.values")).alias("values"))
        ),

        # Child connection — product metafields
        "Brz_Shopify_products_metafields": product_metas_c.select(
            "_store_id",
            F.col("__parentId").alias("_product_gid"),
            F.col("id").alias("metafieldId"),
            "legacyResourceId",
            "key",
            "type",
            "value",
        ),

        # Child connection — product variants
        "Brz_Shopify_productVariants": variants_c.select(
            "_store_id",
            F.col("__parentId").alias("_product_gid"),
            "id",
            "legacyResourceId",
            "storefrontId",
            "displayName",
            "position",
            "price",
            "sku",
            "createdAt",
            F.col("inventoryItem.measurement.weight.value").alias("weight"),
            F.col("inventoryItem.measurement.weight.unit").alias("weightUnit"),
        ),

        # Grandchild connection — variant metafields
        "Brz_Shopify_productVariants_metafields": variant_metas_c.select(
            "_store_id",
            F.col("__parentId").alias("_product_variant_gid"),
            F.col("id").alias("metafieldId"),
            "legacyResourceId",
            "key",
            "type",
            "value",
        ),
    }


# ── Main: extract every store, union, overwrite tables ───────────────────────
print(f"\n{'=' * 60}")
print(f"  Products full extract — {len(STORES)} store(s)")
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
print(f"  Products extract complete.")
print(f"{'=' * 60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
