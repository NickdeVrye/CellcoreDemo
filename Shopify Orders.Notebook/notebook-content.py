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

# Fabric Notebook — Shopify Raw Landing
# Paste each cell block into a separate Fabric notebook cell.
# Mark Cell 1 as a "Parameters" cell in Fabric (toggle via the "..." menu on the cell).
#
# Responsibility: pull raw JSONL from Shopify and land it untouched into the
# Lakehouse Files section.  No parsing, no type casting — just bytes on disk.
#
# Output:
#   lh_core_bronze/Files/shopify/orders/{store_id}/{YYYYMMDD_HHMMSS}.jsonl
#   lh_core_bronze.metadata_raw_files  (one row per landed file)
#   lh_core_bronze.metadata_watermarks (updated after each successful landing)
#
# Run order:  Raw Landing  ->  Bronze Ingestion  ->  Silver Transformation
#
# IMPORTANT: This notebook must be attached to the lh_core_bronze Lakehouse so
# that /lakehouse/default/Files/ points to the correct Files section.

# ── CELL 1 · Parameters ──────────────────────────────────────────────────────
KEY_VAULT_URL   = "https://kv-core-dataplatform-01.vault.azure.net/"
FORCE_FULL_LOAD = False   # set True to ignore the stored watermark and re-pull everything


# ── CELL 2 · Imports & constants ─────────────────────────────────────────────
import os
import json
import requests
import time
import threading
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from notebookutils import mssparkutils

SHOPIFY_API_VERSION = "2024-10"
LAKEHOUSE           = "lh_core_bronze"
WATERMARK_TABLE     = "metadata_watermarks"
RAW_FILES_TABLE     = "metadata_raw_files"
EPOCH               = "1970-01-01T00:00:00Z"

RAW_FILES_ROOT = "/lakehouse/default/Files/shopify/orders"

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

# Thread-safe print so parallel store logs don't interleave mid-line
_print_lock = threading.Lock()
def tprint(*args, **kwargs):
    with _print_lock:
        print(*args, **kwargs)


# ── CELL 3 · Secrets, watermark & raw-file metadata helpers ──────────────────
def get_secret(secret_name: str) -> str:
    return mssparkutils.credentials.getSecret(KEY_VAULT_URL, secret_name)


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
            store_id             STRING NOT NULL,
            run_ts               STRING NOT NULL,
            file_path            STRING NOT NULL,
            line_count           LONG,
            bronze_processed_at  STRING
        ) USING DELTA
    """)

def get_watermark(store_id: str, entity: str) -> str:
    if FORCE_FULL_LOAD:
        return EPOCH
    rows = spark.sql(f"""
        SELECT last_updated
        FROM `{WATERMARK_TABLE}`
        WHERE store_id = '{store_id}' AND entity = '{entity}'
    """).collect()
    return rows[0]["last_updated"] if rows else EPOCH

def set_watermark(store_id: str, entity: str, ts: str):
    spark.sql(f"""
        MERGE INTO `{WATERMARK_TABLE}` AS t
        USING (
            SELECT '{store_id}' AS store_id,
                   '{entity}'   AS entity,
                   '{ts}'       AS last_updated
        ) AS s
        ON t.store_id = s.store_id AND t.entity = s.entity
        WHEN MATCHED     THEN UPDATE SET t.last_updated = s.last_updated
        WHEN NOT MATCHED THEN INSERT *
    """)

def register_raw_file(store_id: str, run_ts: str, file_path: str, line_count: int):
    spark.sql(f"""
        MERGE INTO `{RAW_FILES_TABLE}` AS t
        USING (
            SELECT '{store_id}'  AS store_id,
                   '{run_ts}'    AS run_ts,
                   '{file_path}' AS file_path,
                   {line_count}  AS line_count,
                   NULL          AS bronze_processed_at
        ) AS s
        ON t.store_id = s.store_id AND t.run_ts = s.run_ts
        WHEN NOT MATCHED THEN INSERT *
    """)

_ensure_metadata_tables()


# ── CELL 4 · Shopify GraphQL / Bulk Operation helpers ────────────────────────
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
    """Cancel any in-progress bulk operation and wait until Shopify confirms CANCELLED."""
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
    tprint(f"  [{store_id}] Cleared — ready to start new operation")


def start_bulk_operation(shop: str, token: str, inner_query: str, store_id: str) -> str:
    _cancel_and_wait(shop, token, store_id)
    data   = _gql(shop, token, {"query": _BULK_RUN_MUTATION, "variables": {"query": inner_query}})
    errors = data["data"]["bulkOperationRunQuery"]["userErrors"]
    if errors:
        raise RuntimeError(f"Bulk operation user errors: {errors}")
    op_id = data["data"]["bulkOperationRunQuery"]["bulkOperation"]["id"]
    tprint(f"  [{store_id}] Bulk operation started: {op_id}")
    return op_id


def wait_for_bulk_operation(shop: str, token: str, store_id: str, poll_secs: int = 15) -> str | None:
    """
    Poll until complete; return download URL or None when objectCount == 0.
    Uses adaptive polling: starts at 5 s, backs off to poll_secs after the
    first minute, then to 2× poll_secs after 10 minutes.
    """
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
        interval = 5 if elapsed < 60 else (poll_secs if elapsed < 600 else poll_secs * 2)
        time.sleep(interval)


def stream_jsonl_to_file(url: str, file_path: str, store_id: str) -> int:
    """
    Stream the Shopify JSONL export directly to disk in binary chunks —
    no full in-memory accumulation, no per-line decode overhead.
    Returns the number of lines written.
    """
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    line_count = 0
    resp = requests.get(url, timeout=600, stream=True)
    resp.raise_for_status()
    with open(file_path, "wb") as fh:
        for chunk in resp.iter_content(chunk_size=1024 * 1024):   # 1 MB chunks
            if chunk:
                fh.write(chunk)
                line_count += chunk.count(b"\n")
    tprint(f"  [{store_id}] Streamed {line_count:,} lines -> {file_path}")
    return line_count


# ── CELL 5 · GraphQL query builder ───────────────────────────────────────────
def build_orders_query(updated_at_min: str) -> str:
    if updated_at_min and updated_at_min != EPOCH:
        args = f'(query: "updated_at:>{updated_at_min}")'
    else:
        args = ""

    return f"""
    {{
      orders{args} {{
        edges {{
          node {{
            id
            legacyResourceId
            name
            createdAt
            updatedAt
            processedAt
            tags
            displayFinancialStatus
            displayFulfillmentStatus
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
              id legacyResourceId deliveredAt inTransitAt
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
          }}
        }}
      }}
    }}
    """


# ── CELL 6 · Per-store worker ─────────────────────────────────────────────────
def process_store(store: dict, run_ts: str, file_ts: str):
    store_id = store["store_id"]
    shop     = store["shop"]
    token    = get_secret(store["secret_name"])
    watermark = get_watermark(store_id, "orders")
    is_full   = (watermark == EPOCH)

    tprint(f"\n{'=' * 60}")
    tprint(f"  Store    : {store_id}")
    tprint(f"  Mode     : {'FULL LOAD' if is_full else 'INCREMENTAL'}")
    tprint(f"  Watermark: {watermark}")
    tprint(f"{'=' * 60}")

    inner_query  = build_orders_query(watermark)
    start_bulk_operation(shop, token, inner_query, store_id)
    download_url = wait_for_bulk_operation(shop, token, store_id)

    if not download_url:
        tprint(f"  [{store_id}] No records returned — watermark unchanged")
        return

    file_path  = f"{RAW_FILES_ROOT}/{store_id}/{file_ts}.jsonl"
    line_count = stream_jsonl_to_file(download_url, file_path, store_id)

    register_raw_file(store_id, run_ts, file_path, line_count)
    set_watermark(store_id, "orders", run_ts)
    tprint(f"  [{store_id}] Watermark -> {run_ts}")


# ── CELL 7 · Main — parallel store processing ─────────────────────────────────
# run_ts captured before bulk ops start so any order updated mid-export
# is included in the next incremental run.
run_ts  = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
file_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

print(f"\n{'=' * 60}")
print(f"  Raw landing — {len(STORES)} store(s) running in parallel")
print(f"{'=' * 60}")

errors = []
with ThreadPoolExecutor(max_workers=len(STORES)) as pool:
    futures = {
        pool.submit(process_store, store, run_ts, file_ts): store["store_id"]
        for store in STORES
    }
    for future in as_completed(futures):
        store_id = futures[future]
        try:
            future.result()
        except Exception as e:
            errors.append((store_id, e))
            tprint(f"\n  ERROR [{store_id}]: {e}")

print(f"\n{'=' * 60}")
if errors:
    print(f"  Raw landing finished with {len(errors)} error(s):")
    for store_id, e in errors:
        print(f"    {store_id}: {e}")
else:
    print("  Raw landing complete.  Run shopify_bronze_ingestion next.")
print(f"{'=' * 60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Fabric Notebook · Shopify Bronze Ingestion (single-cell) ────────────────
# Reads raw JSONL files via Spark (no driver-side OOM), parses into 39 Delta
# tables under lh_core_bronze, and writes per-table audit rows to
# wh_etl_metadata.dbo.ETL_AuditLog via pyodbc.

# ── Parameters ───────────────────────────────────────────────────────────────
REPROCESS_ALL = False
PIPELINE_RUN  = None


# ── Imports & constants ──────────────────────────────────────────────────────
import os
import time
import struct
import threading
import traceback
import pyodbc
from datetime import datetime, timezone

from pyspark.sql import functions as F, DataFrame
from pyspark.sql.types import (
    NullType, ArrayType, StructType, StructField, StringType
)
from pyspark.storagelevel import StorageLevel
from delta.tables import DeltaTable

LAKEHOUSE       = "lh_core_bronze"
RAW_FILES_TABLE = "metadata_raw_files"

WAREHOUSE_NAME      = "wh_etl_metadata"
AUDIT_TABLE         = "dbo.ETL_AuditLog"
WAREHOUSE_SQL_HOST  = "n5b2xziiw3lufm22ybkiodi4ne-agdr42h2qq2ezpv4kpi2dym26y.datawarehouse.fabric.microsoft.com"

NOTEBOOK_START_UTC = datetime.now(timezone.utc)
if PIPELINE_RUN and str(PIPELINE_RUN).strip():
    PIPELINE_RUN_RESOLVED = str(PIPELINE_RUN).strip()
else:
    PIPELINE_RUN_RESOLVED = "MANUAL_" + NOTEBOOK_START_UTC.strftime("%Y%m%dT%H%M%SZ")

print(f"PipelineRun: {PIPELINE_RUN_RESOLVED}")


# ── Raw-file queue helpers ───────────────────────────────────────────────────
def get_pending_files() -> list[dict]:
    filter_clause = "" if REPROCESS_ALL else "WHERE bronze_processed_at IS NULL"
    rows = spark.sql(f"""
        SELECT store_id, run_ts, file_path
        FROM `{RAW_FILES_TABLE}`
        {filter_clause}
        ORDER BY run_ts ASC
    """).collect()
    return [row.asDict() for row in rows]

def mark_file_processed(store_id: str, run_ts: str):
    processed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    spark.sql(f"""
        UPDATE `{RAW_FILES_TABLE}`
        SET bronze_processed_at = '{processed_at}'
        WHERE store_id = '{store_id}' AND run_ts = '{run_ts}'
    """)


# ── Audit log writer (pyodbc, INSERT per row) ────────────────────────────────
_audit_counter_lock = threading.Lock()
_audit_counter = 0

def _make_id_run() -> int:
    global _audit_counter
    with _audit_counter_lock:
        _audit_counter = (_audit_counter + 1) % 1000
        counter = _audit_counter
    epoch_ms = int(time.time() * 1000)
    return epoch_ms * 1000 + counter

def _get_warehouse_access_token() -> str:
    return notebookutils.credentials.getToken("pbi")

def _open_audit_connection() -> pyodbc.Connection:
    token = _get_warehouse_access_token()
    token_bytes = bytes(token, "UTF-16-LE")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    conn_str = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={WAREHOUSE_SQL_HOST},1433;"
        f"Database={WAREHOUSE_NAME};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )
    return pyodbc.connect(conn_str, attrs_before={1256: token_struct})

try:
    _audit_conn = _open_audit_connection()
    _audit_conn.autocommit = True
    print("Audit connection: connected.")
except Exception as e:
    _audit_conn = None
    print(f"Audit connection FAILED: {e}")
    print("Bronze ingestion will continue; audit rows will be skipped.")

_AUDIT_INSERT_SQL = f"""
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
    params = (
        _make_id_run(),
        NOTEBOOK_START_UTC,
        PIPELINE_RUN_RESOLVED,
        file_path,
        "Shopify",
        log_message,
        status,
        start_time,
        end_time,
        int(record_count),
        duration_sec,
        "metadata_raw_files",
        target_table,
    )
    try:
        cursor = _audit_conn.cursor()
        cursor.execute(_AUDIT_INSERT_SQL, params)
        cursor.close()
    except Exception as audit_err:
        print(f"    AUDIT WRITE FAILED for {target_table}: {audit_err}")


# ── Fallback schemas for empty-in-this-file array columns ────────────────────
# When an array field is [] in every row of a source file, Spark infers it as
# array<string>. The downstream struct-field selects then explode with
# [INVALID_EXTRACT_BASE_FIELD_TYPE]. We detect that case and replace the
# column with a typed null array so downstream selects produce 0 rows cleanly.

def _is_struct_array(df: DataFrame, col_name: str) -> bool:
    if col_name not in df.columns:
        return False
    dt = df.schema[col_name].dataType
    return isinstance(dt, ArrayType) and isinstance(dt.elementType, StructType)


_MONEY_SET_SCHEMA = StructType([
    StructField("presentmentMoney", StructType([
        StructField("amount", StringType()),
    ])),
])

_REFUND_SCHEMA = ArrayType(StructType([
    StructField("id", StringType()),
    StructField("legacyResourceId", StringType()),
    StructField("createdAt", StringType()),
    StructField("updatedAt", StringType()),
    StructField("note", StringType()),
    StructField("totalRefundedSet", _MONEY_SET_SCHEMA),
]))

_TRANSACTION_SCHEMA = ArrayType(StructType([
    StructField("id", StringType()),
    StructField("amount", StringType()),
    StructField("createdAt", StringType()),
    StructField("formattedGateway", StringType()),
    StructField("kind", StringType()),
    StructField("paymentId", StringType()),
    StructField("processedAt", StringType()),
    StructField("status", StringType()),
]))

_FULFILLMENT_SCHEMA = ArrayType(StructType([
    StructField("id", StringType()),
    StructField("legacyResourceId", StringType()),
    StructField("deliveredAt", StringType()),
    StructField("inTransitAt", StringType()),
]))

_TAX_LINE_SCHEMA = ArrayType(StructType([
    StructField("price", StringType()),
    StructField("rate", StringType()),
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


def _coerce_array_columns(df: DataFrame, coercions: list) -> DataFrame:
    for col_name, expected_schema in coercions:
        if not _is_struct_array(df, col_name):
            df = df.withColumn(col_name, F.lit(None).cast(expected_schema))
            print(f"    Coerced {col_name}: not array<struct> in this file, replaced with typed null")
    return df


# ── Spark-native bronze build ────────────────────────────────────────────────
def build_bronze_tables(spark_path: str, store_id: str, ingested_at: str) -> dict:
    """Read JSONL via Spark and project 39 lazy bronze DataFrames.
    All work runs as distributed Spark transformations; driver memory
    is not proportional to row count.
    """
    raw = (spark.read
                .option("multiLine", False)
                .json(spark_path)
                .withColumn("_store_id",    F.lit(store_id))
                .withColumn("_ingested_at", F.lit(ingested_at)))

    raw.persist(StorageLevel.MEMORY_AND_DISK)

    has_parent = F.col("__parentId").isNotNull()
    orders   = raw.filter(~has_parent)
    children = (raw.filter(has_parent)
                   .withColumn("_gid_type", F.element_at(F.split("id", "/"), -2)))

    line_items           = children.filter(F.col("_gid_type") == "LineItem")
    fulfillment_orders_c = children.filter(F.col("_gid_type") == "FulfillmentOrder")
    shipping_lines_c     = children.filter(F.col("_gid_type") == "ShippingLine")
    metafields_c         = children.filter(F.col("_gid_type") == "Metafield")

    # Fix mis-inferred array<string> columns (happens when an array is
    # empty in every row of the source file) before downstream selects.
    orders     = _coerce_array_columns(orders,     _ORDER_ARRAY_COERCIONS)
    line_items = _coerce_array_columns(line_items, _LINE_ITEM_ARRAY_COERCIONS)

    line_items.persist(StorageLevel.MEMORY_AND_DISK)

    META = ["_store_id", "_ingested_at"]
    buckets: dict = {}

    # Orders root
    buckets["Brz_Shopify_orders"] = orders.select(
        *META,
        "id", "legacyResourceId", "name",
        "createdAt", "updatedAt", "processedAt",
        F.concat_ws(", ", "tags").alias("tags"),
        "displayFinancialStatus", "displayFulfillmentStatus",
        "currentSubtotalLineItemsQuantity",
    )

    # Order nested objects
    buckets["Brz_Shopify_orders_billingAddress"] = (
        orders.filter(F.col("billingAddress").isNotNull())
              .select(*META,
                      F.col("id").alias("_order_gid"),
                      F.col("billingAddress.city").alias("city"),
                      F.col("billingAddress.country").alias("country"),
                      F.col("billingAddress.province").alias("province"),
                      F.col("billingAddress.provinceCode").alias("provinceCode"),
                      F.col("billingAddress.zip").alias("zip")))

    buckets["Brz_Shopify_orders_shippingAddress"] = (
        orders.filter(F.col("shippingAddress").isNotNull())
              .select(*META,
                      F.col("id").alias("_order_gid"),
                      F.col("shippingAddress.address1").alias("address1"),
                      F.col("shippingAddress.address2").alias("address2"),
                      F.col("shippingAddress.city").alias("city"),
                      F.col("shippingAddress.country").alias("country"),
                      F.col("shippingAddress.province").alias("province"),
                      F.col("shippingAddress.provinceCode").alias("provinceCode"),
                      F.col("shippingAddress.zip").alias("zip")))

    buckets["Brz_Shopify_orders_customer"] = (
        orders.filter(F.col("customer").isNotNull())
              .select(*META,
                      F.col("id").alias("_order_gid"),
                      F.col("customer.id").alias("customerId")))

    # Order-level money sets (14 tables, same shape)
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
    for table_name, field in order_money_fields:
        amt_col = f"{field}.presentmentMoney.amount"
        buckets[table_name] = (
            orders.filter(F.col(amt_col).isNotNull())
                  .select(*META,
                          F.col("id").alias("_order_gid"),
                          F.col(amt_col).alias("presentmentMoneyAmount"))
        )

    # Order tax-line arrays
    for table_name, field in [
        ("Brz_Shopify_orders_currentTaxLines", "currentTaxLines"),
        ("Brz_Shopify_orders_taxLines",        "taxLines"),
    ]:
        buckets[table_name] = (
            orders.filter(F.col(field).isNotNull())
                  .select(*META,
                          F.col("id").alias("_order_gid"),
                          F.explode(F.col(field)).alias("tl"))
                  .select(*META, "_order_gid",
                          F.col("tl.price").alias("price"),
                          F.col("tl.rate").alias("rate"),
                          F.col("tl.ratePercentage").alias("ratePercentage"))
        )

    # Order transactions array
    buckets["Brz_Shopify_orders_transactions"] = (
        orders.filter(F.col("transactions").isNotNull())
              .select(*META,
                      F.col("id").alias("_order_gid"),
                      F.explode(F.col("transactions")).alias("t"))
              .select(*META, "_order_gid",
                      F.col("t.id").alias("id"),
                      F.col("t.amount").alias("amount"),
                      F.col("t.createdAt").alias("createdAt"),
                      F.col("t.formattedGateway").alias("formattedGateway"),
                      F.col("t.kind").alias("kind"),
                      F.col("t.paymentId").alias("paymentId"),
                      F.col("t.processedAt").alias("processedAt"),
                      F.col("t.status").alias("status"))
    )

    # Order fulfillments array
    buckets["Brz_Shopify_orders_fulfillments"] = (
        orders.filter(F.col("fulfillments").isNotNull())
              .select(*META,
                      F.col("id").alias("_order_gid"),
                      F.explode(F.col("fulfillments")).alias("f"))
              .select(*META, "_order_gid",
                      F.col("f.id").alias("id"),
                      F.col("f.legacyResourceId").alias("legacyResourceId"),
                      F.col("f.deliveredAt").alias("deliveredAt"),
                      F.col("f.inTransitAt").alias("inTransitAt"))
    )

    # Order refunds (plus its money sub-table)
    refunds_exploded = (
        orders.filter(F.col("refunds").isNotNull())
              .select(*META,
                      F.col("id").alias("_order_gid"),
                      F.explode(F.col("refunds")).alias("r"))
    )

    buckets["Brz_Shopify_orders_refunds"] = refunds_exploded.select(
        *META, "_order_gid",
        F.col("r.id").alias("id"),
        F.col("r.legacyResourceId").alias("legacyResourceId"),
        F.col("r.createdAt").alias("createdAt"),
        F.col("r.updatedAt").alias("updatedAt"),
        F.col("r.note").alias("note"),
    )

    buckets["Brz_Shopify_orders_refunds_totalRefundedSet"] = (
        refunds_exploded
            .filter(F.col("r.totalRefundedSet.presentmentMoney.amount").isNotNull())
            .select(*META,
                    F.col("r.id").alias("_refund_gid"),
                    F.col("r.totalRefundedSet.presentmentMoney.amount").alias("presentmentMoneyAmount"))
    )

    # Child: fulfillmentOrders
    buckets["Brz_Shopify_orders_fulfillmentOrders"] = fulfillment_orders_c.select(
        *META,
        F.col("__parentId").alias("_order_gid"),
        "id", "fulfillAt", "status",
    )

    # Child: shippingLine (plus 2 money sub-tables)
    buckets["Brz_Shopify_orders_shippingLine"] = shipping_lines_c.select(
        *META,
        F.col("__parentId").alias("_order_gid"),
        "id", "carrierIdentifier", "deliveryCategory",
    )

    for table_name, field in [
        ("Brz_Shopify_orders_shippingLine_discountedPriceSet", "discountedPriceSet"),
        ("Brz_Shopify_orders_shippingLine_originalPriceSet",   "originalPriceSet"),
    ]:
        amt_col = f"{field}.presentmentMoney.amount"
        buckets[table_name] = (
            shipping_lines_c.filter(F.col(amt_col).isNotNull())
                            .select(*META,
                                    F.col("id").alias("_shipping_line_gid"),
                                    F.col(amt_col).alias("presentmentMoneyAmount"))
        )

    # Child: lineItems base
    buckets["Brz_Shopify_orders_lineItems"] = line_items.select(
        *META,
        F.col("__parentId").alias("_order_gid"),
        "id", "name", "title", "variantTitle", "sku",
        "quantity", "fulfillmentStatus",
    )

    # LineItem money sets
    line_item_money_fields = [
        ("Brz_Shopify_orders_lineItems_discountedTotalSet",     "discountedTotalSet"),
        ("Brz_Shopify_orders_lineItems_discountedUnitPriceSet", "discountedUnitPriceSet"),
        ("Brz_Shopify_orders_lineItems_originalTotalSet",       "originalTotalSet"),
        ("Brz_Shopify_orders_lineItems_originalUnitPriceSet",   "originalUnitPriceSet"),
        ("Brz_Shopify_orders_lineItems_totalDiscountSet",       "totalDiscountSet"),
    ]
    for table_name, field in line_item_money_fields:
        amt_col = f"{field}.presentmentMoney.amount"
        buckets[table_name] = (
            line_items.filter(F.col(amt_col).isNotNull())
                      .select(*META,
                              F.col("id").alias("_line_item_gid"),
                              F.col(amt_col).alias("presentmentMoneyAmount"))
        )

    # LineItem tax-lines array
    buckets["Brz_Shopify_orders_lineItems_taxLines"] = (
        line_items.filter(F.col("taxLines").isNotNull())
                  .select(*META,
                          F.col("id").alias("_line_item_gid"),
                          F.explode(F.col("taxLines")).alias("tl"))
                  .select(*META, "_line_item_gid",
                          F.col("tl.price").alias("price"),
                          F.col("tl.rate").alias("rate"),
                          F.col("tl.ratePercentage").alias("ratePercentage"))
    )

    # LineItem discountAllocations array
    buckets["Brz_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet"] = (
        line_items.filter(F.col("discountAllocations").isNotNull())
                  .select(*META,
                          F.col("id").alias("_line_item_gid"),
                          F.posexplode(F.col("discountAllocations")).alias("idx", "da"))
                  .select(*META, "_line_item_gid",
                          F.col("idx").cast("string").alias("discountApplicationIndex"),
                          F.col("da.allocatedAmountSet.presentmentMoney.amount").alias("presentmentMoneyAmount"))
    )

    # LineItem product & variant
    buckets["Brz_Shopify_orders_lineItems_product"] = (
        line_items.filter(F.col("product").isNotNull())
                  .select(*META,
                          F.col("id").alias("_line_item_gid"),
                          F.col("product.id").alias("productId"))
    )

    buckets["Brz_Shopify_orders_lineItems_variant"] = (
        line_items.filter(F.col("variant").isNotNull())
                  .select(*META,
                          F.col("id").alias("_line_item_gid"),
                          F.col("variant.id").alias("productVariantId"))
    )

    # Child: metafields
    buckets["Brz_Shopify_orders_metafields"] = metafields_c.select(
        *META,
        F.col("__parentId").alias("_order_gid"),
        "id", "legacyResourceId", "description", "key", "type", "value",
    )

    return buckets


# ── Primary keys & Delta upsert ──────────────────────────────────────────────
_PK = {
    "Brz_Shopify_orders":                                          ["_store_id", "id"],
    "Brz_Shopify_orders_billingAddress":                           ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_shippingAddress":                          ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_customer":                                 ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_currentCartDiscountAmountSet":             ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_currentSubtotalPriceSet":                  ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_currentTaxLines":                          ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_currentTotalDiscountsSet":                 ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_currentTotalPriceSet":                     ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_currentTotalTaxSet":                       ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_netPaymentSet":                            ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_originalTotalPriceSet":                    ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_refundDiscrepancySet":                     ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_subtotalPriceSet":                         ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_taxLines":                                 ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_totalCapturableSet":                       ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_totalDiscountsSet":                        ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_totalPriceSet":                            ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_totalRefundedShippingSet":                 ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_totalShippingPriceSet":                    ["_store_id", "_order_gid"],
    "Brz_Shopify_orders_fulfillmentOrders":                        ["_store_id", "id"],
    "Brz_Shopify_orders_fulfillments":                             ["_store_id", "id"],
    "Brz_Shopify_orders_shippingLine":                             ["_store_id", "id"],
    "Brz_Shopify_orders_shippingLine_discountedPriceSet":          ["_store_id", "_shipping_line_gid"],
    "Brz_Shopify_orders_shippingLine_originalPriceSet":            ["_store_id", "_shipping_line_gid"],
    "Brz_Shopify_orders_lineItems":                                ["_store_id", "id"],
    "Brz_Shopify_orders_lineItems_taxLines":                       ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet": ["_store_id", "_line_item_gid", "discountApplicationIndex"],
    "Brz_Shopify_orders_lineItems_discountedTotalSet":             ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_discountedUnitPriceSet":         ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_originalTotalSet":               ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_originalUnitPriceSet":           ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_totalDiscountSet":               ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_product":                        ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_lineItems_variant":                        ["_store_id", "_line_item_gid"],
    "Brz_Shopify_orders_transactions":                             ["_store_id", "id"],
    "Brz_Shopify_orders_refunds":                                  ["_store_id", "id"],
    "Brz_Shopify_orders_refunds_totalRefundedSet":                 ["_store_id", "_refund_gid"],
    "Brz_Shopify_orders_metafields":                               ["_store_id", "id"],
}


def _upcast_null_columns(df):
    for field in df.schema.fields:
        if isinstance(field.dataType, NullType):
            df = df.withColumn(field.name, F.col(field.name).cast("string"))
    return df

def _fix_target_null_columns(table_name: str):
    existing   = spark.table(table_name)
    void_names = {f.name for f in existing.schema.fields if isinstance(f.dataType, NullType)}
    if not void_names:
        return
    cols = [
        F.lit(None).cast("string").alias(f.name) if f.name in void_names else F.col(f.name)
        for f in existing.schema.fields
    ]
    (existing.select(*cols).write
             .format("delta")
             .mode("overwrite")
             .option("overwriteSchema", "true")
             .saveAsTable(table_name))
    print(f"    Recast NullType columns in {table_name}: {sorted(void_names)}")


def upsert_to_delta(df: DataFrame, table_name: str) -> int:
    """Dedupe on PK, upcast NullType columns, then create-or-merge into Delta."""
    keys = _PK[table_name]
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
        (
            DeltaTable.forName(spark, table_name)
                .alias("t")
                .merge(df.alias("s"), merge_cond)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
        )
        print(f"    Upserted {table_name}: {written_count:,} rows")
        return written_count
    finally:
        df.unpersist()


# ── Main loop ────────────────────────────────────────────────────────────────
ingested_at   = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
pending_files = get_pending_files()

if not pending_files:
    print("No pending raw files to process.  Run shopify_raw_landing first.")
else:
    print(f"Found {len(pending_files)} file(s) to process.\n")

    for file_meta in pending_files:
        store_id  = file_meta["store_id"]
        run_ts    = file_meta["run_ts"]
        file_path = file_meta["file_path"]

        print(f"\n{'=' * 60}")
        print(f"  Store    : {store_id}")
        print(f"  Run ts   : {run_ts}")
        print(f"  File     : {file_path}")
        print(f"{'=' * 60}")

        if not os.path.exists(file_path):
            print(f"  ERROR: file not found, skipping.")
            continue

        # Convert POSIX mount path to lakehouse-relative path for Spark.
        # /lakehouse/default/Files/... → Files/...
        spark_path = file_path.replace("/lakehouse/default/", "")
        print(f"  Spark path: {spark_path}")

        print("  Building bronze DataFrames from JSONL via Spark...")
        buckets = build_bronze_tables(spark_path, store_id, ingested_at)

        print("\n  Writing tables...")
        for table_name, df in buckets.items():
            t_start = datetime.now(timezone.utc)
            try:
                written = upsert_to_delta(df, table_name)
                t_end = datetime.now(timezone.utc)
                write_audit_row(
                    store_id     = store_id,
                    run_ts       = run_ts,
                    file_path    = file_path,
                    target_table = table_name,
                    record_count = written,
                    status       = "Success",
                    log_message  = f"Upserted {written:,} rows" if written else "No rows for this table in this file",
                    start_time   = t_start,
                    end_time     = t_end,
                )
            except Exception as e:
                t_end = datetime.now(timezone.utc)
                err_msg = f"{type(e).__name__}: {e}"
                print(f"    FAILED   {table_name}: {err_msg}")
                print(traceback.format_exc())
                write_audit_row(
                    store_id     = store_id,
                    run_ts       = run_ts,
                    file_path    = file_path,
                    target_table = table_name,
                    record_count = 0,
                    status       = "Failed",
                    log_message  = err_msg[:4000],
                    start_time   = t_start,
                    end_time     = t_end,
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
print("  Bronze ingestion complete.  Run shopify_silver_transformation next.")
print(f"{'=' * 60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
