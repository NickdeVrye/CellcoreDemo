# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8eb973b0-46f0-48ed-978a-84349fe4d8eb",
# META       "default_lakehouse_name": "lh_core_silver",
# META       "default_lakehouse_workspace_id": "681e8701-84fa-4c34-bebc-53d1a1e19af6",
# META       "known_lakehouses": [
# META         {
# META           "id": "8eb973b0-46f0-48ed-978a-84349fe4d8eb"
# META         },
# META         {
# META           "id": "80bc4b3c-b939-414e-91a8-7cd15be40735"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "known_warehouses": []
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

# This cell is generated from runtime parameters. Learn more: https://go.microsoft.com/fwlink/?linkid=2161015
Target_LakeHouse = "lh_core_gold"
Target_LakeHouse_Table = "Date_Table"
Target_LakeHouse_Schema = "dbo"
Source_LakeHouse_Table = ""
Source_LakeHouse_Schema = "dbo"
CopyAction = "Overwrite"
PrimaryKey = ""
Source_LakeHouse = "lh_core_silver"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Date Table

# CELL ********************

if Target_LakeHouse_Table == "Date_Table":
    from pyspark.sql.functions import (
        year, quarter, month, dayofmonth, date_format,
        weekofyear, dayofweek, concat, lit, expr, date_sub, date_add
    )

    start_date = "2017-01-01"
    end_date   = "2030-12-31"

    date_range = spark.sql(f"""
        SELECT sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day) AS Date
    """).selectExpr("explode(Date) AS Date")

    shifted = F.col("Date") - expr("INTERVAL 1 DAY")

    df_clean = (
        date_range
        .withColumn("Date",           F.col("Date").cast("date"))
        .withColumn("Year",           year("Date"))
        .withColumn("Quarter",        quarter("Date"))
        .withColumn("Month_Number",   month("Date"))
        .withColumn("Month_Name",     date_format("Date", "MMMM"))
        .withColumn("Day",            dayofmonth("Date"))
        .withColumn("Day_Name",       date_format("Date", "EEEE"))
        .withColumn("Week_Number",    weekofyear(shifted))
        .withColumn("Is_Weekend",     (dayofweek("Date") >= 6))
        .withColumn("Is_Weekday",     (dayofweek("Date") < 6))
        .withColumn("WeekStart_Sun",  date_sub("Date", dayofweek("Date") - 1))
        .withColumn("WeekEnd_Sat",    date_add(F.col("WeekStart_Sun"), 6))
        .withColumn("YearWeek_Sun",
                    (year("WeekStart_Sun") * 100 +
                     weekofyear(F.col("WeekStart_Sun") - expr("INTERVAL 1 DAY"))).cast("int"))
        .withColumn("Week_Label",
                    concat(date_format("WeekStart_Sun", "MM/dd/yyyy"),
                           lit(" - "),
                           date_format("WeekEnd_Sat", "MM/dd/yyyy")))
        .withColumn("Q_Year",         concat(lit("Q"), F.col("Quarter"), lit(" "), F.col("Year")))
        .withColumn("Month_Year",     concat(F.col("Month_Name"), lit(" "), F.col("Year")))
        .withColumn("Month_Year_Num", (F.col("Year") * 100 + F.col("Month_Number")).cast("int"))
        .withColumn("Q_Year_Sort",    (F.col("Year") * 10  + F.col("Quarter")).cast("int"))
        .withColumn("Quarter_Index",  (F.col("Year") * 4   + F.col("Quarter")).cast("int"))
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Orders

# CELL ********************

if Target_LakeHouse_Table == "Orders":
    from pyspark.sql.window import Window

    SLV = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}"

    # ── Load Silver tables ────────────────────────────────────────────────────
    orders        = spark.table(f"{SLV}.Slv_Shopify_orders")
    cust_link     = spark.table(f"{SLV}.Slv_Shopify_orders_customer")
    ship_addr     = spark.table(f"{SLV}.Slv_Shopify_orders_shippingAddress")
    line_items    = spark.table(f"{SLV}.Slv_Shopify_orders_lineItems")
    orig_price    = (spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_originalUnitPriceSet")
                         .withColumnRenamed("presentmentMoneyAmount", "originalUnitPrice"))
    disc_price    = (spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_discountedUnitPriceSet")
                         .withColumnRenamed("presentmentMoneyAmount", "discountedUnitPrice"))
    cart_disc     = (spark.table(f"{SLV}.Slv_Shopify_orders_currentCartDiscountAmountSet")
                         .withColumnRenamed("presentmentMoneyAmount", "cartDiscountAmount"))
    ship_line     = spark.table(f"{SLV}.Slv_Shopify_orders_shippingLine")
    ship_orig     = (spark.table(f"{SLV}.Slv_Shopify_orders_shippingLine_originalPriceSet")
                         .withColumnRenamed("presentmentMoneyAmount", "shippingOriginalPrice"))
    ship_disc_set = (spark.table(f"{SLV}.Slv_Shopify_orders_shippingLine_discountedPriceSet")
                         .withColumnRenamed("presentmentMoneyAmount", "shippingDiscountedPrice"))
    tax_lines     = spark.table(f"{SLV}.Slv_Shopify_orders_taxLines")
    transactions  = spark.table(f"{SLV}.Slv_Shopify_orders_transactions")
    refunds       = spark.table(f"{SLV}.Slv_Shopify_orders_refunds")
    refund_amts   = spark.table(f"{SLV}.Slv_Shopify_orders_refunds_totalRefundedSet")
    order_meta    = spark.table(f"{SLV}.Slv_Shopify_orders_metafields")
    cust_meta     = spark.table(f"{SLV}.Slv_Shopify_customers_metafields")

    # ── PatientDirectCode + CustomerTypeSource from customer metafields ──────────
    def _clean_meta_val(col_name):
        return F.when(F.length(F.trim(F.col(col_name))) > 0, F.col(col_name))

    # PDC priority:
    #   1. Order customAttributes key=patient_direct_code (new orders, most accurate)
    #   2. Customer referrer_token (historical orders — PDC used at registration)
    try:
        order_custom_attrs = spark.table(f"{SLV}.Slv_Shopify_orders_customAttributes")
        pdc_from_order = (order_custom_attrs
                          .filter(F.lower(F.col("key")) == "patient_direct_code")
                          .select("store_id", "orderId",
                                  _clean_meta_val("value").alias("pdc_order")))
    except Exception:
        pdc_from_order = None

    pdc_referrer = (cust_meta
                    .filter(F.lower(F.col("key")) == "referrer_token")
                    .select("store_id", "customerId",
                            _clean_meta_val("value").alias("pdc_referrer")))

    pdc_from_cust = (cust_link
                     .join(pdc_referrer, ["store_id", "customerId"], "left")
                     .select("store_id", "orderId", "pdc_referrer"))

    if pdc_from_order is not None:
        pdc_meta = (pdc_from_cust
                    .join(pdc_from_order, ["store_id", "orderId"], "left")
                    .withColumn("PatientDirectCode",
                                F.coalesce(F.col("pdc_order"), F.col("pdc_referrer")))
                    .select("store_id", "orderId", "PatientDirectCode"))
    else:
        pdc_meta = (pdc_from_cust
                    .withColumn("PatientDirectCode", F.col("pdc_referrer"))
                    .select("store_id", "orderId", "PatientDirectCode"))

    cts_per_cust = (cust_meta
                    .filter(F.lower(F.col("key")) == "customer_type")
                    .select("store_id", "customerId",
                            _clean_meta_val("value").alias("CustomerTypeSource")))

    cts_meta = (cust_link
                .join(cts_per_cust, ["store_id", "customerId"], "left")
                .select("store_id", "orderId", "CustomerTypeSource"))

    # ── Channel from customer metafields ─────────────────────────────────────
    channel_meta = (cust_meta
                    .filter(F.lower(F.col("key")) == "channel")
                    .select("store_id", "customerId", F.col("value").alias("Channel")))

    # ── Line item prices → GrossSales + TotalItemDiscount ────────────────────
    DIST_TYPES = ["distributor", "internationaldistributor", "international dist",
                  "international pro", "international"]

    cts_for_items = (cust_link
                     .join(cts_meta, ["store_id", "orderId"], "left")
                     .select("store_id", "orderId", "CustomerTypeSource"))

    items = (line_items
             .join(orig_price,  ["store_id", "lineItemId"], "left")
             .join(disc_price,  ["store_id", "lineItemId"], "left")
             .join(cts_for_items, ["store_id", "orderId"],  "left")
             .withColumn(
                 "unitPrice",
                 F.when(
                     F.lower(F.trim(F.col("CustomerTypeSource"))).isin(*DIST_TYPES),
                     F.coalesce(F.col("discountedUnitPrice"), F.col("originalUnitPrice"), F.lit(0).cast(T.DecimalType(18,2)))
                 ).otherwise(
                     F.coalesce(F.col("originalUnitPrice"), F.lit(0).cast(T.DecimalType(18,2)))
                 )
             )
             .withColumn("lineGrossSales",
                         F.col("unitPrice") * F.col("quantity").cast("double"))
             .withColumn(
                 "lineItemDiscount",
                 F.when(
                     F.lower(F.trim(F.col("CustomerTypeSource"))).isin(*DIST_TYPES),
                     F.lit(0.0)
                 ).otherwise(
                     (F.coalesce(F.col("originalUnitPrice"),  F.lit(0).cast(T.DecimalType(18,2))) -
                      F.coalesce(F.col("discountedUnitPrice"), F.col("originalUnitPrice"), F.lit(0).cast(T.DecimalType(18,2))))
                     * F.col("quantity").cast("double")
                 )
             ))

    order_line_agg = (items
                      .groupBy("store_id", "orderId")
                      .agg(
                          F.sum("lineGrossSales").cast(T.DecimalType(18,2)).alias("GrossSales"),
                          F.sum("lineItemDiscount").cast(T.DecimalType(18,2)).alias("TotalItemDiscount"),
                      ))

    # ── Tax ───────────────────────────────────────────────────────────────────
    tax_agg = (tax_lines
               .groupBy("store_id", "orderId")
               .agg(F.sum("price").cast(T.DecimalType(18,2)).alias("Tax")))

    # ── Shipping ──────────────────────────────────────────────────────────────
    shipping_agg = (ship_line
                    .join(ship_orig,     ["store_id", "shippingLineId"], "left")
                    .join(ship_disc_set, ["store_id", "shippingLineId"], "left")
                    .groupBy("store_id", "orderId")
                    .agg(
                        F.sum("shippingOriginalPrice").cast(T.DecimalType(18,2)).alias("ShippingCharged"),
                        F.sum(
                            F.coalesce(F.col("shippingOriginalPrice"),   F.lit(0).cast(T.DecimalType(18,2))) -
                            F.coalesce(F.col("shippingDiscountedPrice"), F.col("shippingOriginalPrice"), F.lit(0).cast(T.DecimalType(18,2)))
                        ).cast(T.DecimalType(18,2)).alias("ShippingDiscount")
                    ))

    # ── Gift Card ─────────────────────────────────────────────────────────────
    gc_win = Window.partitionBy("store_id", "orderId").orderBy(F.col("createdAt").desc())
    gift_card = (transactions
                 .filter(
                     (F.lower(F.col("formattedGateway")) == "gift card") &
                     (F.upper(F.col("kind")) == "SALE")
                 )
                 .withColumn("rn", F.row_number().over(gc_win))
                 .filter(F.col("rn") == 1)
                 .select("store_id", "orderId", F.col("amount").alias("GiftCard")))

    # ── Refunds ───────────────────────────────────────────────────────────────
    refund_agg = (refunds
                  .join(refund_amts.withColumnRenamed("presentmentMoneyAmount", "refundedAmount"),
                        ["store_id", "refundId"], "left")
                  .groupBy("store_id", "orderId")
                  .agg(
                      F.sum("refundedAmount").cast(T.DecimalType(18,2)).alias("RefundAmount"),
                      F.max("updatedAt").alias("RefundDate"),
                  ))

    # ── Assemble base ─────────────────────────────────────────────────────────
    base = (orders
            .join(cust_link,      ["store_id", "orderId"], "left")
            .join(ship_addr,      ["store_id", "orderId"], "left")
            .join(pdc_meta,       ["store_id", "orderId"], "left")
            .join(cts_meta,       ["store_id", "orderId"], "left")
            .join(order_line_agg, ["store_id", "orderId"], "left")
            .join(cart_disc,      ["store_id", "orderId"], "left")
            .join(shipping_agg,   ["store_id", "orderId"], "left")
            .join(tax_agg,        ["store_id", "orderId"], "left")
            .join(gift_card,      ["store_id", "orderId"], "left")
            .join(refund_agg,     ["store_id", "orderId"], "left")
            .join(channel_meta,   ["store_id", "customerId"], "left"))

    # ── CartDiscount = cartDiscountAmount - ShippingDiscount ──────────────────
    base = base.withColumn(
        "CartDiscount",
        (F.coalesce(F.col("cartDiscountAmount"), F.lit(0).cast(T.DecimalType(18,2))) -
         F.coalesce(F.col("ShippingDiscount"),   F.lit(0).cast(T.DecimalType(18,2))))
        .cast(T.DecimalType(18,2))
    )

    # ── TotalDiscount ─────────────────────────────────────────────────────────
    base = base.withColumn(
        "TotalDiscount",
        (F.coalesce(F.col("TotalItemDiscount"), F.lit(0).cast(T.DecimalType(18,2))) +
         F.coalesce(F.col("CartDiscount"),      F.lit(0).cast(T.DecimalType(18,2))) +
         F.coalesce(F.col("ShippingDiscount"),  F.lit(0).cast(T.DecimalType(18,2))))
        .cast(T.DecimalType(18,2))
    )

    # ── Date columns ──────────────────────────────────────────────────────────
    base = (base
            .withColumn("DateOnly",  F.to_date(F.col("createdAt")))
            .withColumn("YearMonth", F.date_format(F.col("createdAt"), "yyyy-MM")))

    # ── Source brand ──────────────────────────────────────────────────────────
    base = base.withColumn(
        "Source",
        F.when(F.col("store_id") == "cellcore", F.lit("CellCore"))
         .when(F.col("store_id") == "biocidin", F.lit("Biocidin"))
         .otherwise(F.col("store_id"))
    )

    # ── Window specs ──────────────────────────────────────────────────────────
    cust_w     = Window.partitionBy("customerId").orderBy("DateOnly")
    pdc_w      = Window.partitionBy("PatientDirectCode").orderBy("DateOnly")
    cust_all_w = Window.partitionBy("customerId")
    pdc_all_w  = Window.partitionBy("PatientDirectCode")

    base = (base
            .withColumn("OrderSequence",
                        F.row_number().over(cust_w))
            .withColumn("CustomerFirstOrder",
                        F.when(F.col("OrderSequence") == 1, True).otherwise(False))
            .withColumn("FirstOrder",
                        F.when(
                            F.col("PatientDirectCode").isNotNull(),
                            F.when(F.row_number().over(pdc_w) == 1, True).otherwise(False)
                        ).otherwise(F.lit(None).cast("boolean")))
            .withColumn("Cohort",
                        F.date_format(F.min("DateOnly").over(cust_all_w), "yyyy-MM"))
            .withColumn("_prev_cust", F.lag("DateOnly").over(cust_w))
            .withColumn("days_since_last_customer_order",
                        F.when(F.col("_prev_cust").isNotNull(),
                               F.datediff(F.col("DateOnly"), F.col("_prev_cust"))))
            .withColumn("_prev_pdc", F.lag("DateOnly").over(pdc_w))
            .withColumn("days_since_last_pdc_order",
                        F.when(
                            F.col("PatientDirectCode").isNotNull() & F.col("_prev_pdc").isNotNull(),
                            F.datediff(F.col("DateOnly"), F.col("_prev_pdc"))))
            .withColumn("avg_days_between_customer_orders",
                        F.round(F.avg("days_since_last_customer_order").over(cust_all_w), 2))
            .withColumn("avg_days_between_pdc_orders",
                        F.round(F.avg("days_since_last_pdc_order").over(pdc_all_w), 2))
            .drop("_prev_cust", "_prev_pdc")
           )

    # ── PDC_Seq ───────────────────────────────────────────────────────────────
    pdc_seq_w = Window.partitionBy("PatientDirectCode").orderBy("createdAt")
    base = base.withColumn(
        "PDC_Seq",
        F.when(
            F.col("PatientDirectCode").isNotNull() &
            F.upper(F.col("displayFinancialStatus")).isin("PAID", "PARTIALLY_PAID", "PARTIALLY_REFUNDED") &
            F.upper(F.col("displayFulfillmentStatus")).isin("FULFILLED", "PARTIALLY_FULFILLED"),
            F.row_number().over(pdc_seq_w)
        ).otherwise(F.lit(None).cast("long"))
    )

    # ── OrderClassification ───────────────────────────────────────────────────
    AMAZON_ID      = "7245546618934"
    FULLSCRIPT_IDS = ["7240320516150", "7230973411382"]
    cts            = F.lower(F.trim(F.col("CustomerTypeSource")))

    base = base.withColumn(
        "OrderClassification",
        F.when(F.col("customerId") == AMAZON_ID,            "Amazon")
         .when(F.col("customerId").isin(*FULLSCRIPT_IDS),   "FullScript")
         .when(cts.isin("consumer", "ff international"),    "Dr. Mobi")
         .when(cts.isin("professional", "international", "international pro",
                        "distributor", "internationaldistributor",
                        "international dist", "amazon"),    "B2B")
         .when(cts == "patient",                            "patient")
         .when(cts.isin("employee", "staff"),               "staff")
         .when(cts.isNull() | (cts == "null"),              "unknown")
         .otherwise("other")
    )

    # ── BusinessSegment ───────────────────────────────────────────────────────
    DOMESTIC_DIST_IDS = [
        "7220088799286","6694876610614","2802728730667","2247708377142","1169820975158",
        "2305760854059","5543088357430","6042807664694","6046127947830","1503268601910",
        "7220420247606","3105757921334","7372990119979","7221597241398","6042807435318",
        "6234706804779","6046116577334","7781622349867","6783075024950","650929668139",
    ]
    INTL_DIST_IDS = [
        "7270547685430","5542134513718","7114397057078","1401868058678","7250674942006",
        "7279921594422","5480543387691","534221258795", "7244279480374","3944914255915",
        "7258224427062","6046457004086","6036492156982","5583454109750","7265450393654",
        "5583447752758","5583451553846","7258296746038","6042807992374","7265481687094",
        "1339037941814","5542182682678","7231107956790",
    ]
    DR_MOBI_PDC = "4B8MZK2P"
    cts2        = F.lower(F.trim(F.col("CustomerTypeSource")))

    base = base.withColumn(
        "BusinessSegment",
        F.when(F.col("customerId") == AMAZON_ID,                              "Amazon")
         .when(F.col("customerId").isin(*FULLSCRIPT_IDS),                     "FullScript")
         .when(F.col("customerId").isin(*DOMESTIC_DIST_IDS),                  "Domestic Distributor")
         .when(F.col("customerId").isin(*INTL_DIST_IDS),                      "International Distributor")
         .when(cts2 == "distributor",                                          "Domestic Distributor")
         .when(cts2 == "international dist",                                   "International Distributor")
         .when(cts2 == "patient",                                              "Patient")
         .when(cts2 == "professional",                                         "Professional")
         .when(cts2 == "international pro",                                    "International Professional")
         .when(cts2.isin("staff","employee","house account","friend/family"),  "Staff")
         .when(cts2 == "pro lead samples",                                     "Samples")
         .when(cts2 == "private label",                                        "Private Label")
         .when(cts2 == "wholesale",                                            "Professional")
         .when(cts2 == "ff international",                                     "Consumer")
         .when((F.col("Source") == "CellCore") &
               (cts2 == "consumer") &
               (F.col("PatientDirectCode") == DR_MOBI_PDC),                   "Dr. Mobi")
         .when((F.col("Source") == "Biocidin") & (cts2 == "consumer"),        "Consumer")
         .when(cts2 == "consumer",                                             "Consumer")
         .when(cts2.isNull() | (cts2 == "null") | (cts2 == "other"),          "No Segment")
         .otherwise("No Segment")
    )

    # ── PricingType ───────────────────────────────────────────────────────────
    base = base.withColumn(
        "PricingType",
        F.when(F.col("OrderClassification").isin("patient", "Dr. Mobi"),      "RETAIL")
         .when(F.col("BusinessSegment").isin(
               "Domestic Distributor", "International Distributor"),           "DISTRIBUTOR")
         .when(F.col("OrderClassification").isin(
               "B2B", "Amazon", "FullScript", "staff"),                        "WHOLESALE")
         .when(F.col("BusinessSegment").isin(
               "Professional", "International Professional",
               "Samples", "Private Label", "Staff"),                           "WHOLESALE")
         .when(F.col("BusinessSegment") == "Consumer",                        "RETAIL")
         .otherwise("UNKNOWN")
    )

    # ── Net financial metrics ─────────────────────────────────────────────────
    money = T.DecimalType(38, 2)
    base = (base
            .withColumn("_gross_z",   F.coalesce(F.col("GrossSales"),        F.lit(0).cast(money)))
            .withColumn("_cart_z",    F.coalesce(F.col("CartDiscount"),      F.lit(0).cast(money)))
            .withColumn("_item_z",    F.coalesce(F.col("TotalItemDiscount"), F.lit(0).cast(money)))
            .withColumn("_refund_z",  F.coalesce(F.col("RefundAmount"),      F.lit(0).cast(money)))
            .withColumn("_gift_z",    F.coalesce(F.col("GiftCard"),          F.lit(0).cast(money)))
            .withColumn("NetSales",
                        (F.col("_gross_z") - F.col("_cart_z") - F.col("_item_z") - F.col("_refund_z"))
                        .cast(money))
            .withColumn("NetSalesAfterGiftCard",
                        (F.col("NetSales") - F.col("_gift_z")).cast(money))
            .drop("_gross_z","_cart_z","_item_z","_refund_z","_gift_z",
                  "cartDiscountAmount", "ingested_at")
           )

    # ── Final column selection ────────────────────────────────────────────────
    shopify_orders = base.select(
        "store_id",
        F.col("orderId").alias("OrderId"),
        F.col("customerId").alias("CustomerId"),
        F.col("name").alias("OrderNumber"),
        F.col("createdAt").alias("CreatedAt"),
        F.col("PatientDirectCode"),
        F.col("CustomerTypeSource"),
        F.col("displayFinancialStatus").alias("FinancialStatus"),
        F.col("displayFulfillmentStatus").alias("FulfillmentStatus"),
        F.col("DateOnly"),
        F.col("YearMonth"),
        F.col("Cohort"),
        F.col("city").alias("City"),
        F.col("country").alias("Country"),
        F.col("province").alias("Province"),
        F.col("provinceCode").alias("ProvinceCode"),
        F.col("zip").alias("ZipCode"),
        F.col("GrossSales"),
        F.col("TotalItemDiscount"),
        F.col("CartDiscount"),
        F.col("ShippingCharged").alias("ShippingPrice"),
        F.col("ShippingDiscount"),
        F.col("Tax"),
        F.col("GiftCard"),
        F.col("RefundAmount"),
        F.col("RefundDate"),
        F.col("TotalDiscount"),
        F.col("NetSales"),
        F.col("NetSalesAfterGiftCard"),
        F.col("Source"),
        F.col("Channel"),
        F.col("OrderClassification"),
        F.col("BusinessSegment"),
        F.col("PricingType"),
        F.col("CustomerFirstOrder"),
        F.col("FirstOrder"),
        F.col("OrderSequence"),
        F.col("PDC_Seq"),
        F.col("days_since_last_customer_order"),
        F.col("days_since_last_pdc_order"),
        F.col("avg_days_between_customer_orders"),
        F.col("avg_days_between_pdc_orders"),
    )

    # ── Union QB recovery orders (Biocidin historical QuickBooks data) ────────
    # Slv_Biocidin_QB_Orders is populated once from the QB Excel import notebook
    # and persists permanently. It is unioned here on every daily run so Gold
    # Orders always includes both Shopify and QB historical data.
    try:
        qb_orders = spark.table(f"{SLV}.Slv_Biocidin_QB_Orders")
        # Exclude any QB orders already covered by Shopify (anti-join on OrderNumber)
        existing_nums = shopify_orders.select("OrderNumber").dropDuplicates()
        qb_new = qb_orders.join(
            existing_nums,
            qb_orders["OrderNumber"] == existing_nums["OrderNumber"],
            "left_anti"
        )
        df_clean = shopify_orders.unionByName(qb_new, allowMissingColumns=True)
        print(f"  Shopify orders: {shopify_orders.count():,} | QB recovery orders added: {qb_new.count():,}")
    except Exception:
        df_clean = shopify_orders
        print("  Slv_Biocidin_QB_Orders not found — skipping QB recovery (run QB import notebook first)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Patients_Consumers

# CELL ********************

if Target_LakeHouse_Table == "Patients_Consumers":
    from pyspark.sql.window import Window

    SLV = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}"

    # ── Load Silver tables ────────────────────────────────────────────────────
    customers = spark.table(f"{SLV}.Slv_Shopify_customers")
    cust_meta = spark.table(f"{SLV}.Slv_Shopify_customers_metafields")

    # ── Extract customer_type and standard_code from metafields ───────────────
    # NOTE: Verify these key names match your Shopify metafield configuration.
    cust_type = (cust_meta
                 .filter(F.lower(F.col("key")) == "customer_type")
                 .select("store_id", "customerId", F.col("value").alias("customer_type")))

    std_code = (cust_meta
                .filter(F.lower(F.col("key")) == "patient_direct_code")
                .select("store_id", "customerId", F.col("value").alias("standard_code")))

    # ── Enrich customers with type and standard_code ──────────────────────────
    customers_enriched = (customers
                          .join(cust_type, ["store_id", "customerId"], "left")
                          .join(std_code,  ["store_id", "customerId"], "left"))

    # ── Biocidin side — filter to Consumer type only ──────────────────────────
    bb = (customers_enriched
          .filter(F.col("store_id") == "biocidin")
          .filter(F.lower(F.trim(F.col("customer_type"))) == "consumer")
          .withColumn("email", F.lower(F.trim(F.col("email"))))
          .select(
              F.col("customerId").alias("BB_CustomerId"),
              F.col("email"),
              F.col("createdAt").alias("BB_createdAt"),
              F.col("updatedAt").alias("BB_updatedAt"),
              F.coalesce(F.col("standard_code"), F.col("customerId")).alias("BB_standard_code"),
              F.col("displayName").alias("DisplayName"),
          ))

    # ── CellCore side — patients only (matches old PatientV2 table) ──────────────
    # PatientV2 in the old sandbox contained CellCore patients only, not consumers.
    # The table name Patients_Consumers = CellCore patients + Biocidin consumers.
    cc = (customers_enriched
          .filter(F.col("store_id") == "cellcore")
          .filter(F.lower(F.trim(F.col("customer_type"))) == "patient")
          .withColumn("email", F.lower(F.trim(F.col("email"))))
          .select(
              F.col("customerId").alias("CC_CustomerId"),
              F.col("email"),
              F.col("createdAt").alias("CC_createdAt"),
              F.col("updatedAt").alias("CC_updatedAt"),
              F.coalesce(F.col("standard_code"), F.col("customerId")).alias("CC_standard_code"),
          ))

    # ── Outer join on email ───────────────────────────────────────────────────
    merged = bb.join(cc, on="email", how="outer")

    # ── Generate global_id ────────────────────────────────────────────────────
    # Rows with email: dense_rank over email + 42000 offset (matches old sandbox)
    # Rows without email: row_number over coalesced customer_id, starting after email-ranked IDs
    email_rank_w = Window.orderBy("email")
    noemail_w    = Window.orderBy(F.coalesce(F.col("CC_CustomerId"), F.col("BB_CustomerId")))

    with_email    = merged.filter(F.col("email").isNotNull())
    without_email = merged.filter(F.col("email").isNull())

    max_email_id = (with_email
                    .withColumn("_rank", F.dense_rank().over(email_rank_w) + 42000)
                    .agg(F.max("_rank").alias("max_id"))
                    .collect()[0]["max_id"]) or 42000

    with_email_gid = with_email.withColumn(
        "global_id",
        (F.dense_rank().over(email_rank_w) + 42000).cast("long")
    )

    without_email_gid = without_email.withColumn(
        "global_id",
        (F.row_number().over(noemail_w) + max_email_id).cast("long")
    )

    combined = with_email_gid.unionByName(without_email_gid)

    # ── Deduplicate on global_id ──────────────────────────────────────────────
    deduped = combined.dropDuplicates(["global_id"])

    # ── Final column selection ────────────────────────────────────────────────
    df_clean = deduped.select(
        "email",
        "BB_CustomerId",
        "BB_createdAt",
        "BB_updatedAt",
        "BB_standard_code",
        "DisplayName",
        "CC_CustomerId",
        "CC_createdAt",
        "CC_updatedAt",
        "CC_standard_code",
        "global_id",
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Practitioners_Professionals

# CELL ********************

if Target_LakeHouse_Table == "Practitioners_Professionals":
    from pyspark.sql.window import Window

    SLV = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}"
    BRZ = f"lh_core_bronze.dbo"

    # ── Load Silver customer tables ───────────────────────────────────────────
    customers   = spark.table(f"{SLV}.Slv_Shopify_customers")
    cust_meta   = spark.table(f"{SLV}.Slv_Shopify_customers_metafields")
    slv_orders  = spark.table(f"{SLV}.Slv_Shopify_orders")
    order_meta  = spark.table(f"{SLV}.Slv_Shopify_orders_metafields")

    # ── Load Salesforce Bronze directly ──────────────────────────────────────
    try:
        sf_users = spark.table(f"{BRZ}.brz_Salesforce_User")
    except Exception:
        sf_users = None

    # ── Extract customer metafields needed for bridge + enrichment ────────────
    # NOTE: Verify these key names match your Shopify metafield configuration.
    def get_meta(key_name, val_alias):
        return (cust_meta
                .filter(F.lower(F.col("key")) == key_name)
                .select("store_id", "customerId", F.col("value").alias(val_alias)))

    bb_id_meta   = get_meta("bb_customer_id",      "BiocidinCustomerId")   # CellCore → Biocidin link
    pdc_meta     = get_meta("patient_direct_code",  "CC_Prof_Code")
    cust_type    = get_meta("customer_type",         "customer_type")
    territory    = get_meta("assigned_territory",    "Assigned_Territory2")
    industry     = get_meta("industry",              "Industry")
    category     = get_meta("category",              "Category")
    sub_category = get_meta("sub_category",          "Sub_Category")
    catalog      = get_meta("catalog",               "Catalog")
    state_code   = get_meta("state_code",            "State_Code")
    zip_code     = get_meta("zip_code",              "Zip_Code")

    # ── Build GlobalId bridge from CellCore metafields ────────────────────────
    cc_meta_pivot = (cust_meta
                     .filter(F.col("store_id") == "cellcore")
                     .filter(F.lower(F.col("key")).isin("bb_customer_id", "patient_direct_code"))
                     .groupBy("customerId")
                     .pivot("key", ["bb_customer_id", "patient_direct_code"])
                     .agg(F.first("value"))
                     .withColumnRenamed("bb_customer_id",     "BiocidinCustomerId")
                     .withColumnRenamed("patient_direct_code","CC_Prof_Code"))

    gid_w = Window.orderBy("customerId")
    cc_meta_pivot = cc_meta_pivot.withColumn(
        "GlobalId", F.dense_rank().over(gid_w).cast("long")
    )

    bridge_cc = (cc_meta_pivot
                 .select(F.col("GlobalId"),
                         F.lit("CellCore").alias("SystemSource"),
                         F.col("customerId").alias("ID"),
                         F.col("CC_Prof_Code").alias("PDC"))
                 .filter(F.col("ID").isNotNull()))

    bridge_bio = (cc_meta_pivot
                  .filter(F.col("BiocidinCustomerId").isNotNull())
                  .select(F.col("GlobalId"),
                          F.lit("Biocidin").alias("SystemSource"),
                          F.col("BiocidinCustomerId").alias("ID"),
                          F.col("BiocidinCustomerId").alias("PDC")))

    # ── Step 1: Backfill null PDCs for CellCore bridge rows from pdc_meta ───────
    # Matches old sandbox: bridge_cc_fix = bridge_cc.join(cc_roster_codes, ...).withColumn("PDC", coalesce(b.PDC, r.CC_Prof_Code))
    bridge_cc_pdc = (pdc_meta.filter(F.col("store_id") == "cellcore")
                             .select(F.col("customerId").alias("ID"),
                                     F.col("CC_Prof_Code").alias("roster_PDC")))

    bridge_cc_fixed = (bridge_cc.alias("b")
                       .join(bridge_cc_pdc.alias("r"), F.col("b.ID") == F.col("r.ID"), "left")
                       .withColumn("PDC", F.coalesce(F.col("b.PDC"), F.col("r.roster_PDC")))
                       .select(F.col("b.GlobalId"), F.col("b.SystemSource"),
                               F.col("b.ID"), F.col("PDC")))

    bridge = (bridge_cc_fixed.unionByName(bridge_bio)
              .dropDuplicates(["SystemSource", "ID"]))

    # ── Step 2: Add professionals/distributors not yet in the bridge ──────────
    # Many professionals don't have bb_customer_id/patient_direct_code metafields
    # so the pivot above misses them. Matches old sandbox backfill logic.

    PROF_TYPES_BACK = ["professional", "international", "international pro",
                       "wholesale", "distributor", "international dist",
                       "internationaldistributor"]

    cust_type_back = (cust_meta
                      .filter(F.lower(F.col("key")) == "customer_type")
                      .select("store_id", "customerId",
                              F.lower(F.trim(F.col("value"))).alias("ctype")))

    # CellCore professionals not yet in bridge — attach PDC from roster if available
    cc_all_prof = (customers
                   .filter(F.col("store_id") == "cellcore")
                   .join(cust_type_back.filter(F.col("store_id") == "cellcore"),
                         ["store_id", "customerId"], "inner")
                   .filter(F.col("ctype").isin(*PROF_TYPES_BACK))
                   .select(F.col("customerId").alias("ID"))
                   .dropDuplicates(["ID"]))

    cc_in_bridge = (bridge.filter(F.col("SystemSource") == "CellCore")
                    .select("ID").dropDuplicates())

    cc_missing = (cc_all_prof.join(cc_in_bridge, on="ID", how="left_anti")
                  .join(bridge_cc_pdc, on="ID", how="left")
                  .withColumnRenamed("roster_PDC", "PDC")
                  .dropDuplicates(["ID"]))

    max_gid  = bridge.agg(F.max("GlobalId").alias("m")).first()["m"] or 0
    w_new    = Window.orderBy(F.monotonically_increasing_id())

    cc_new_rows = (cc_missing
                   .withColumn("GlobalId",    (F.row_number().over(w_new) + max_gid).cast("long"))
                   .withColumn("SystemSource", F.lit("CellCore"))
                   .select("GlobalId", "SystemSource", "ID", "PDC"))

    # Biocidin professionals not yet in bridge — PDC = BiocidinCustomerId (matches old sandbox)
    bio_all_prof = (customers
                    .filter(F.col("store_id") == "biocidin")
                    .join(cust_type_back.filter(F.col("store_id") == "biocidin"),
                          ["store_id", "customerId"], "inner")
                    .filter(F.col("ctype").isin(*PROF_TYPES_BACK))
                    .select(F.col("customerId").alias("ID"))
                    .dropDuplicates(["ID"]))

    bio_in_bridge = (bridge.filter(F.col("SystemSource") == "Biocidin")
                     .select("ID").dropDuplicates())

    bio_missing  = bio_all_prof.join(bio_in_bridge, on="ID", how="left_anti")
    max_gid_bio  = max_gid + cc_new_rows.count()

    bio_new_rows = (bio_missing
                    .withColumn("GlobalId",    (F.row_number().over(w_new) + max_gid_bio).cast("long"))
                    .withColumn("SystemSource", F.lit("Biocidin"))
                    .withColumn("PDC",          F.col("ID"))  # Biocidin PDC = customerId
                    .select("GlobalId", "SystemSource", "ID", "PDC"))

    bridge = (bridge
              .unionByName(cc_new_rows)
              .unionByName(bio_new_rows)
              .dropDuplicates(["SystemSource", "ID"]))

    # ── ID map: GlobalId → CellcoreID, BiocidinID, PDC ───────────────────────
    cc_map = (bridge.filter(F.col("SystemSource") == "CellCore")
              .groupBy("GlobalId")
              .agg(F.first("ID",  True).alias("CellcoreID"),
                   F.first("PDC", True).alias("PatientDirectCode")))

    bio_map = (bridge.filter(F.col("SystemSource") == "Biocidin")
               .groupBy("GlobalId")
               .agg(F.first("ID", True).alias("BiocidinID")))

    id_map = cc_map.join(bio_map, on="GlobalId", how="full")

    # ── Split customers by brand and type ─────────────────────────────────────
    PROF_TYPES = ["professional", "international", "international pro", "wholesale"]
    DIST_TYPES = ["distributor", "international dist", "internationaldistributor"]
    ALL_TYPES  = PROF_TYPES + DIST_TYPES

    cust_with_type = customers.join(cust_type, ["store_id", "customerId"], "left")

    def nb(col_name):
        return F.when(F.length(F.trim(F.col(col_name))) > 0, F.col(col_name))

    cc_people = (cust_with_type
                 .filter(F.col("store_id") == "cellcore")
                 .filter(F.lower(F.trim(F.col("customer_type"))).isin(*ALL_TYPES))
                 .select(F.col("customerId").alias("CellcoreID"),
                         nb("displayName").alias("Name_cc"),
                         nb("email").alias("Email_cc"))
                 .dropDuplicates(["CellcoreID"]))

    bio_people = (cust_with_type
                  .filter(F.col("store_id") == "biocidin")
                  .filter(F.lower(F.trim(F.col("customer_type"))).isin(*ALL_TYPES))
                  .select(F.col("customerId").alias("BiocidinID"),
                          nb("displayName").alias("Name_bio"),
                          nb("email").alias("Email_bio"))
                  .dropDuplicates(["BiocidinID"]))

    cc_dist_flag = (cust_with_type
                    .filter(F.col("store_id") == "cellcore")
                    .filter(F.lower(F.trim(F.col("customer_type"))).isin(*DIST_TYPES))
                    .select(F.col("customerId").alias("CellcoreID"))
                    .withColumn("is_cc_distributor", F.lit(True))
                    .dropDuplicates(["CellcoreID"]))

    bio_dist_flag = (cust_with_type
                     .filter(F.col("store_id") == "biocidin")
                     .filter(F.lower(F.trim(F.col("customer_type"))).isin(*DIST_TYPES))
                     .select(F.col("customerId").alias("BiocidinID"))
                     .withColumn("is_bio_distributor", F.lit(True))
                     .dropDuplicates(["BiocidinID"]))

    # ── Assemble base professionals from id_map ───────────────────────────────
    professionals = (id_map
                     .join(cc_people,  on="CellcoreID",  how="left")
                     .join(bio_people, on="BiocidinID",  how="left")
                     .withColumn("Name",
                                 F.coalesce(F.col("Name_cc"),  F.col("Name_bio")))
                     .withColumn("Email",
                                 F.coalesce(F.col("Email_cc"), F.col("Email_bio")))
                     .drop("Name_cc","Name_bio","Email_cc","Email_bio"))

    # ── Add territory + attributes from CellCore metafields ───────────────────
    cc_meta_attrs = (customers
                     .filter(F.col("store_id") == "cellcore")
                     .select(F.col("customerId").alias("CellcoreID"),
                             F.col("state").alias("State_Code"),
                             F.col("displayName"))
                     .join(territory.filter(F.col("store_id") == "cellcore")
                               .select(F.col("customerId").alias("CellcoreID"),
                                       "Assigned_Territory2"), "CellcoreID", "left")
                     .join(industry.filter(F.col("store_id") == "cellcore")
                               .select(F.col("customerId").alias("CellcoreID"),
                                       "Industry"), "CellcoreID", "left")
                     .join(category.filter(F.col("store_id") == "cellcore")
                               .select(F.col("customerId").alias("CellcoreID"),
                                       "Category"), "CellcoreID", "left")
                     .join(sub_category.filter(F.col("store_id") == "cellcore")
                               .select(F.col("customerId").alias("CellcoreID"),
                                       "Sub_Category"), "CellcoreID", "left")
                     .join(catalog.filter(F.col("store_id") == "cellcore")
                               .select(F.col("customerId").alias("CellcoreID"),
                                       "Catalog"), "CellcoreID", "left")
                     .join(zip_code.filter(F.col("store_id") == "cellcore")
                               .select(F.col("customerId").alias("CellcoreID"),
                                       "Zip_Code"), "CellcoreID", "left")
                     .dropDuplicates(["CellcoreID"]))

    professionals = professionals.join(cc_meta_attrs.drop("displayName"),
                                       on="CellcoreID", how="left")

    # ── Distributor territory override ────────────────────────────────────────
    professionals = (professionals
                     .join(cc_dist_flag,  on="CellcoreID",  how="left")
                     .join(bio_dist_flag, on="BiocidinID",  how="left")
                     .withColumn("is_distributor",
                                 F.coalesce(F.col("is_cc_distributor"), F.lit(False)) |
                                 F.coalesce(F.col("is_bio_distributor"), F.lit(False)))
                     .withColumn("Assigned_Territory2",
                                 F.when(F.col("is_distributor"), F.lit("Distributor"))
                                  .otherwise(F.col("Assigned_Territory2")))
                     .drop("is_cc_distributor", "is_bio_distributor", "is_distributor"))

    # ── Hardcoded territory exceptions ────────────────────────────────────────
    professionals = (professionals
                     .withColumn("Assigned_Territory2",
                                 F.when(F.trim(F.col("CellcoreID")) == "578578153515",
                                        F.lit("Northwest"))
                                  .otherwise(F.col("Assigned_Territory2")))
                     .withColumn("Assigned_Territory2",
                                 F.when(F.col("PatientDirectCode") == "4B8MZK2P",
                                        F.lit("Dr. Mobi"))
                                  .otherwise(F.col("Assigned_Territory2"))))

    # ── Cohort dates directly from Silver orders (no Gold_Orders dependency) ──
    # Get PDC per order from order metafields
    order_pdc = (order_meta
                 .filter(F.lower(F.col("key")) == "patient_direct_code")
                 .select("store_id", "orderId",
                         F.upper(F.trim(F.col("value"))).alias("PDC_norm")))

    # Join orders + PDC, keep only fulfilled orders with a valid PDC
    fulfilled_orders = (slv_orders
                        .filter(F.upper(F.col("displayFulfillmentStatus"))
                                 .isin("FULFILLED", "PARTIALLY_FULFILLED"))
                        .select("store_id", "orderId",
                                F.to_date("createdAt").alias("DateOnly"))
                        .join(order_pdc, ["store_id", "orderId"], "inner")
                        .filter(F.col("PDC_norm").isNotNull()))

    # Map store_id to brand name
    fulfilled_orders = fulfilled_orders.withColumn(
        "Source",
        F.when(F.col("store_id") == "cellcore", F.lit("CellCore"))
         .when(F.col("store_id") == "biocidin", F.lit("Biocidin"))
         .otherwise(F.col("store_id"))
    )

    # Bridge PDC → GlobalId
    bridge_pdc = (bridge
                  .filter(F.col("PDC").isNotNull())
                  .select("GlobalId", F.upper(F.trim(F.col("PDC"))).alias("PDC_norm"))
                  .dropDuplicates(["PDC_norm"]))

    orders_gid = (fulfilled_orders
                  .join(bridge_pdc, on="PDC_norm", how="inner")
                  .select("GlobalId", "Source", "DateOnly"))

    cc_cohort = (orders_gid.filter(F.col("Source") == "CellCore")
                 .groupBy("GlobalId")
                 .agg(F.min("DateOnly").alias("Cellcore_FirstOrderDate"))
                 .withColumn("Cellcore_CohortMonth", F.month("Cellcore_FirstOrderDate"))
                 .withColumn("Cellcore_CohortYear",  F.year("Cellcore_FirstOrderDate")))

    bio_cohort = (orders_gid.filter(F.col("Source") == "Biocidin")
                  .groupBy("GlobalId")
                  .agg(F.min("DateOnly").alias("Biocidin_FirstOrderDate"))
                  .withColumn("Biocidin_CohortMonth", F.month("Biocidin_FirstOrderDate"))
                  .withColumn("Biocidin_CohortYear",  F.year("Biocidin_FirstOrderDate")))

    cohorts = (cc_cohort.join(bio_cohort, on="GlobalId", how="outer")
               .withColumn("Overall_FirstOrderDate",
                           F.least(F.col("Cellcore_FirstOrderDate"),
                                   F.col("Biocidin_FirstOrderDate")))
               .withColumn("Overall_CohortMonth", F.month("Overall_FirstOrderDate"))
               .withColumn("Overall_CohortYear",  F.year("Overall_FirstOrderDate")))

    professionals = professionals.join(cohorts, on="GlobalId", how="left")

    # ── BFCM interest flag from CellCore customer tags ────────────────────────
    cc_cust_norm = (customers
                    .filter(F.col("store_id") == "cellcore")
                    .withColumn("CellcoreID_norm", F.trim(F.col("customerId").cast("string")))
                    .withColumn("tags_norm", F.lower(F.col("tags"))))

    bfcm_ids = (cc_cust_norm
                .filter(F.col("tags_norm").contains("bfcm25-interest"))
                .select(F.col("CellcoreID_norm"))
                .withColumn("bfcm_hit", F.lit(1))
                .distinct())

    professionals = (professionals
                     .withColumn("CellcoreID_norm",
                                 F.trim(F.col("CellcoreID").cast("string")))
                     .join(bfcm_ids, on="CellcoreID_norm", how="left")
                     .withColumn("BFCMInterest",
                                 F.when(F.col("bfcm_hit").isNotNull(), F.lit("Yes"))
                                  .otherwise(F.lit("No")))
                     .withColumn("BFCMInterest_bool",
                                 F.when(F.col("bfcm_hit").isNotNull(), F.lit(True))
                                  .otherwise(F.lit(False)))
                     .drop("bfcm_hit"))

    # ── Salesforce enrichment ─────────────────────────────────────────────────
    SF_COLS = ["SF_Practice_Type","SF_Number_of_Practitioners","SF_Practitioners_in_clinic",
               "SF_of_Locations","SF_Avg_patients_month","SF_Brand_Interested",
               "SF_Interest_level","SF_Supplement_source","SF_Personal_Use",
               "SF_Runs_Labs_Assessment","SF_Muscle_Testing_Assessment",
               "SF_Fullscript","SF_Reseller","SF_Approval_Date","SF_Registration_Verified"]

    sf_pdc_col = "Sample_Discount_Code__c"  # Salesforce PDC field in Slv_Salesforce_User

    # Prefer Silver Salesforce table; fall back to Bronze if Silver not yet populated
    try:
        sf_users = spark.table(f"{Target_LakeHouse}.{Target_LakeHouse_Schema}.Slv_Salesforce_User")
    except Exception:
        try:
            sf_users = spark.table(f"lh_core_bronze.dbo.brz_Salesforce_User")
        except Exception:
            sf_users = None

    if sf_users is not None:
        def _sf_col(name, alias, as_date=False):
            if name in sf_users.columns:
                c = F.to_date(F.col(name)) if as_date else F.col(name)
                return c.alias(alias)
            return F.lit(None).cast("string").alias(alias)

        sf_needed = (sf_users
                     .withColumn("PDC_norm", F.upper(F.trim(F.col(sf_pdc_col))))
                     .filter(F.col("PDC_norm").isNotNull())
                     .select(
                         "PDC_norm",
                         _sf_col("Practice_Type__c",            "SF_Practice_Type"),
                         _sf_col("Number_of_Practitioners__c",  "SF_Number_of_Practitioners"),
                         _sf_col("Practitioners_in_clinic__c",  "SF_Practitioners_in_clinic"),
                         _sf_col("of_Locations__c",             "SF_of_Locations"),
                         _sf_col("Avg_patients_month__c",       "SF_Avg_patients_month"),
                         _sf_col("Brand_Interested__c",         "SF_Brand_Interested"),
                         _sf_col("Interest_level__c",           "SF_Interest_level"),
                         _sf_col("Supplement_source__c",        "SF_Supplement_source"),
                         _sf_col("Personal_Use__c",             "SF_Personal_Use"),
                         _sf_col("Runs_Labs_Assessment__c",     "SF_Runs_Labs_Assessment"),
                         _sf_col("Muscle_Testing_Assessment__c","SF_Muscle_Testing_Assessment"),
                         _sf_col("Fullscript__c",               "SF_Fullscript"),
                         _sf_col("Reseller__c",                 "SF_Reseller"),
                         _sf_col("Approval_Date__c",            "SF_Approval_Date", as_date=True),
                         _sf_col("Registration_Verified__c",    "SF_Registration_Verified"),
                     ))

        professionals = (professionals
                         .join(sf_needed,
                               F.upper(F.trim(F.col("PatientDirectCode"))) == F.col("PDC_norm"),
                               how="left")
                         .drop("PDC_norm"))
    else:
        for c in SF_COLS:
            professionals = professionals.withColumn(c, F.lit(None).cast("string"))

    # ── Deduplicate and final select ──────────────────────────────────────────
    df_clean = (professionals
                .dropDuplicates(["GlobalId"])
                .select(
                    F.col("CellcoreID").cast("string").alias("CellcoreID_norm"),
                    F.col("GlobalId"),
                    F.col("BiocidinID"),
                    F.col("CellcoreID"),
                    F.col("Name"),
                    F.col("PatientDirectCode"),
                    F.col("Email"),
                    F.col("Assigned_Territory2"),
                    F.col("Industry"),
                    F.col("Category"),
                    F.col("Sub_Category"),
                    F.col("State_Code"),
                    F.col("Zip_Code"),
                    F.col("Catalog"),
                    F.col("Cellcore_FirstOrderDate"),
                    F.col("Cellcore_CohortMonth"),
                    F.col("Cellcore_CohortYear"),
                    F.col("Biocidin_FirstOrderDate"),
                    F.col("Biocidin_CohortMonth"),
                    F.col("Biocidin_CohortYear"),
                    F.col("Overall_FirstOrderDate"),
                    F.col("Overall_CohortMonth"),
                    F.col("Overall_CohortYear"),
                    F.col("BFCMInterest"),
                    F.col("BFCMInterest_bool"),
                    F.col("SF_Practice_Type"),
                    F.col("SF_Number_of_Practitioners"),
                    F.col("SF_Practitioners_in_clinic"),
                    F.col("SF_of_Locations"),
                    F.col("SF_Avg_patients_month"),
                    F.col("SF_Brand_Interested"),
                    F.col("SF_Interest_level"),
                    F.col("SF_Supplement_source"),
                    F.col("SF_Personal_Use"),
                    F.col("SF_Runs_Labs_Assessment"),
                    F.col("SF_Muscle_Testing_Assessment"),
                    F.col("SF_Fullscript"),
                    F.col("SF_Reseller"),
                    F.col("SF_Approval_Date"),
                    F.col("SF_Registration_Verified"),
                ))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Unified Patients

# CELL ********************

if Target_LakeHouse_Table == "Unified_Patients":
    from pyspark.sql.window import Window

    SLV = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}"

    customers = spark.table(f"{SLV}.Slv_Shopify_customers")

    # Biocidin consumers (customer_type = 'consumer')
    cust_meta = spark.table(f"{SLV}.Slv_Shopify_customers_metafields")
    cust_type = (cust_meta
                 .filter(F.lower(F.col("key")) == "customer_type")
                 .select("store_id", "customerId", F.col("value").alias("customer_type")))

    bb = (customers
          .filter(F.col("store_id") == "biocidin")
          .join(cust_type.filter(F.col("store_id") == "biocidin"), ["store_id", "customerId"], "left")
          .filter(F.lower(F.trim(F.col("customer_type"))) == "consumer")
          .withColumn("email", F.lower(F.trim(F.col("email"))))
          .select(F.col("customerId").alias("customer_id"), F.col("email")))

    cc = (customers
          .filter(F.col("store_id") == "cellcore")
          .withColumn("email", F.lower(F.trim(F.col("email"))))
          .select(F.col("customerId").alias("customer_id"), F.col("email")))

    combined = (bb.unionByName(cc)
                  .dropDuplicates(["email", "customer_id"]))

    email_w    = Window.orderBy("email")
    noemail_w  = Window.orderBy("customer_id")

    with_email    = combined.filter(F.col("email").isNotNull())
    without_email = combined.filter(F.col("email").isNull())

    max_email_id = (with_email
                    .withColumn("_rank", F.dense_rank().over(email_w) + 42000)
                    .agg(F.max("_rank").alias("max_id"))
                    .collect()[0]["max_id"]) or 42000

    with_email_gid = with_email.withColumn(
        "global_id", (F.dense_rank().over(email_w) + 42000).cast("long"))

    without_email_gid = without_email.withColumn(
        "global_id", (F.row_number().over(noemail_w) + max_email_id).cast("long"))

    df_clean = (with_email_gid.unionByName(without_email_gid)
                .select("global_id", "email", "customer_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Unified Practitioners

# CELL ********************

if Target_LakeHouse_Table == "Unified_Practitioners":
    from pyspark.sql.window import Window

    SLV = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}"

    cust_meta = spark.table(f"{SLV}.Slv_Shopify_customers_metafields")

    # Pivot CellCore metafields: bb_customer_id + patient_direct_code per customer
    cc_pivot = (cust_meta
                .filter(F.col("store_id") == "cellcore")
                .filter(F.lower(F.col("key")).isin("bb_customer_id", "patient_direct_code"))
                .groupBy("customerId")
                .pivot("key", ["bb_customer_id", "patient_direct_code"])
                .agg(F.first("value"))
                .withColumnRenamed("bb_customer_id",     "BiocidinCustomerId")
                .withColumnRenamed("patient_direct_code","CC_Prof_Code"))

    gid_w  = Window.orderBy("customerId")
    cc_pivot = cc_pivot.withColumn("GlobalId", F.dense_rank().over(gid_w).cast("long"))

    bridge_cc = (cc_pivot
                 .select(F.col("GlobalId"),
                         F.lit("CellCore").alias("SystemSource"),
                         F.col("customerId").alias("ID"),
                         F.col("CC_Prof_Code").alias("PDC"))
                 .filter(F.col("ID").isNotNull()))

    bridge_bio = (cc_pivot
                  .filter(F.col("BiocidinCustomerId").isNotNull())
                  .select(F.col("GlobalId"),
                          F.lit("Biocidin").alias("SystemSource"),
                          F.col("BiocidinCustomerId").alias("ID"),
                          F.col("BiocidinCustomerId").alias("PDC")))

    bridge = (bridge_cc.unionByName(bridge_bio)
              .dropDuplicates(["SystemSource", "ID"]))

    # Normalise PDC — one canonical row per PDC (prefer CellCore)
    pdc_w = Window.partitionBy(F.upper(F.trim(F.col("PDC")))).orderBy(
        F.when(F.col("SystemSource") == "CellCore", F.lit(0)).otherwise(F.lit(1)),
        F.col("GlobalId").asc())

    df_clean = (bridge
                .filter(F.col("PDC").isNotNull() & (F.length(F.trim(F.col("PDC"))) > 0))
                .withColumn("PDC_norm", F.upper(F.trim(F.col("PDC"))))
                .withColumn("rn", F.row_number().over(pdc_w))
                .filter(F.col("rn") == 1)
                .select(
                    F.col("PDC_norm").alias("PDC"),
                    F.col("GlobalId"),
                    F.col("SystemSource"),
                    F.col("ID").alias("SystemCustomerId"),
                ))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Gold Unified Order Items

# CELL ********************

if Target_LakeHouse_Table == "Unified_Order_Items":

    SLV = f"{Source_LakeHouse}.{Source_LakeHouse_Schema}"

    # ── Load Silver tables ────────────────────────────────────────────────────
    line_items   = spark.table(f"{SLV}.Slv_Shopify_orders_lineItems")
    orig_price   = (spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_originalUnitPriceSet")
                        .withColumnRenamed("presentmentMoneyAmount", "orig_unit_price"))
    disc_price   = (spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_discountedUnitPriceSet")
                        .withColumnRenamed("presentmentMoneyAmount", "disc_unit_price"))
    disc_alloc   = spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet")
    li_product   = spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_product")
    li_variant   = spark.table(f"{SLV}.Slv_Shopify_orders_lineItems_variant")
    cart_disc    = spark.table(f"{SLV}.Slv_Shopify_orders_currentCartDiscountAmountSet")
    fulfillments = spark.table(f"{SLV}.Slv_Shopify_orders_fulfillments")
    orders       = spark.table(f"{SLV}.Slv_Shopify_orders")
    order_meta   = spark.table(f"{SLV}.Slv_Shopify_orders_metafields")
    products     = spark.table(f"{SLV}.Slv_Shopify_products")
    cust_meta    = spark.table(f"{SLV}.Slv_Shopify_customers_metafields")

    # ── Customer type from customer metafields (not order metafields) ────────
    orders_customer = spark.table(f"{SLV}.Slv_Shopify_orders_customer")
    cts_per_cust_oi = (cust_meta
                       .filter(F.lower(F.col("key")) == "customer_type")
                       .select("store_id", "customerId",
                               F.when(F.length(F.trim(F.col("value"))) > 0,
                                      F.upper(F.trim(F.col("value")))).alias("Customer_Type_Source")))
    cts_meta = (orders_customer
                .join(cts_per_cust_oi, ["store_id", "customerId"], "left")
                .select("store_id", "orderId", "Customer_Type_Source"))

    DIST_TYPES = ["DISTRIBUTOR", "INTERNATIONALDISTRIBUTOR", "INTERNATIONAL DIST",
                  "INTERNATIONAL PRO", "INTERNATIONAL"]

    # ── Aggregate discount allocations per line item ──────────────────────────
    disc_alloc_agg = (disc_alloc
                      .groupBy("store_id", "lineItemId")
                      .agg(F.sum("presentmentMoneyAmount")
                            .cast(T.DecimalType(18,2)).alias("ItemAlloc_Total")))

    # ── Latest fulfillment per order ──────────────────────────────────────────
    # FulfilledAt = when the order was SHIPPED (fulfillment createdAt)
    # Matches old environment which used fulfillment.createdAt joined at line item level.
    # For historical records downloaded before createdAt was added to the query,
    # fall back to deliveredAt (delivery date) as an approximation.
    # Delivered_At = when the package was actually DELIVERED (deliveredAt)
    fulfillment_agg = (fulfillments
                       .groupBy("store_id", "orderId")
                       .agg(
                           F.min(
                               F.coalesce(F.col("createdAt"), F.col("deliveredAt"))
                           ).alias("FulfilledAt"),
                           F.max("deliveredAt").alias("Delivered_At"),
                       ))

    # ── Order header fields ───────────────────────────────────────────────────
    order_hdr = (orders.select(
        "store_id", "orderId",
        F.col("name").alias("Order_Name"),
        F.to_date("createdAt").alias("Order_Date"),
        F.to_timestamp("updatedAt").alias("Updated_At")))

    # ── Assemble line items with all sub-tables ───────────────────────────────
    items = (line_items
             .join(orig_price,       ["store_id", "lineItemId"], "left")
             .join(disc_price,       ["store_id", "lineItemId"], "left")
             .join(disc_alloc_agg,   ["store_id", "lineItemId"], "left")
             .join(li_product,       ["store_id", "lineItemId"], "left")
             .join(li_variant,       ["store_id", "lineItemId"], "left")
             .join(cart_disc.withColumnRenamed("presentmentMoneyAmount", "cart_disc_order"),
                             ["store_id", "orderId"], "left")
             .join(fulfillment_agg,  ["store_id", "orderId"],    "left")
             .join(order_hdr,        ["store_id", "orderId"],    "left")
             .join(cts_meta,         ["store_id", "orderId"],    "left"))

    # ── Pricing + discount calculations ──────────────────────────────────────
    items = (items
             .withColumn("_qty",    F.coalesce(F.col("quantity"), F.lit(0)).cast("double"))
             .withColumn("_is_dist", F.upper(F.trim(F.col("Customer_Type_Source"))).isin(*DIST_TYPES))
             # unit_for_gross: distributor uses discounted, others use original
             .withColumn("unit_for_gross",
                         F.when(F.col("_is_dist"),
                                F.coalesce(F.col("disc_unit_price"), F.col("orig_unit_price")))
                          .otherwise(F.coalesce(F.col("orig_unit_price"), F.col("disc_unit_price"))))
             # Item_Gross_Sales
             .withColumn("Item_Gross_Sales",
                         F.round(F.col("unit_for_gross") * F.col("_qty"), 2)
                          .cast(T.DecimalType(18,2)))
             # Unit_Discount: 0 for distributors
             .withColumn("Unit_Discount",
                         F.when(F.col("_is_dist"), F.lit(0.0).cast(T.DecimalType(18,2)))
                          .otherwise(
                              F.greatest(
                                  F.coalesce(F.col("orig_unit_price"), F.lit(0).cast(T.DecimalType(18,2))) -
                                  F.coalesce(F.col("disc_unit_price"), F.col("orig_unit_price"),
                                             F.lit(0).cast(T.DecimalType(18,2))),
                                  F.lit(0.0).cast(T.DecimalType(18,2)))))
             # Total_Item_Discount
             .withColumn("Total_Item_Discount",
                         (F.col("Unit_Discount") * F.col("_qty")).cast(T.DecimalType(18,2)))
             # For distributor: orig_unit_price = discounted price
             .withColumn("orig_unit_price",
                         F.when(F.col("_is_dist"),
                                F.coalesce(F.col("disc_unit_price"), F.col("orig_unit_price")))
                          .otherwise(F.col("orig_unit_price")).cast(T.DecimalType(18,2)))
             # Product_Price = true original unit price
             .withColumn("Product_Price",
                         F.coalesce(F.col("orig_unit_price"), F.lit(0).cast(T.DecimalType(18,2))))
             # Product_Gross
             .withColumn("Product_Gross",
                         (F.col("Product_Price") * F.col("_qty")).cast(T.DecimalType(18,2)))
             # Cart_Discount at line level = allocation total
             .withColumn("Cart_Discount",
                         F.coalesce(F.col("ItemAlloc_Total"), F.lit(0.0).cast(T.DecimalType(18,2))))
             # Product_Discount = per-unit discount
             .withColumn("Product_Discount",
                         F.when(F.col("_qty") > 0,
                                F.when(F.col("ItemAlloc_Total").isNotNull(),
                                       (F.col("ItemAlloc_Total") / F.col("_qty")).cast(T.DecimalType(18,2)))
                                 .otherwise(F.col("Unit_Discount")))
                          .otherwise(F.lit(0.0).cast(T.DecimalType(18,2))))
             # Product_Total_Discount
             .withColumn("Product_Total_Discount",
                         F.when(F.col("ItemAlloc_Total").isNotNull(), F.col("ItemAlloc_Total"))
                          .otherwise((F.col("Unit_Discount") * F.col("_qty"))).cast(T.DecimalType(18,2)))
             # Discount_Total = Product_Total_Discount + Cart_Discount
             .withColumn("Discount_Total",
                         (F.coalesce(F.col("Product_Total_Discount"), F.lit(0).cast(T.DecimalType(18,2))) +
                          F.coalesce(F.col("Cart_Discount"),          F.lit(0).cast(T.DecimalType(18,2))))
                         .cast(T.DecimalType(18,2)))
             # Product_Net_Total
             .withColumn("Product_Net_Total",
                         (F.col("Product_Gross") - F.col("Discount_Total")).cast(T.DecimalType(18,2)))
             # Brand
             .withColumn("Brand",
                         F.when(F.col("store_id") == "cellcore", F.lit("CellCore"))
                          .when(F.col("store_id") == "biocidin", F.lit("Biocidin"))
                          .otherwise(F.col("store_id")))
             .withColumn("COGS",        F.lit(0.0).cast(T.DecimalType(18,2)))
             .withColumn("FulfillDate", F.to_date(F.col("FulfilledAt")))
             .withColumn("Static_Sku",
                         F.concat_ws("_", F.col("productId"), F.col("productVariantId")))
             .drop("_qty", "_is_dist", "unit_for_gross", "ItemAlloc_Total", "cart_disc_order"))

    # ── Join products for Product_Type + Reference_Title ─────────────────────
    products_clean = (products
                      .withColumn("Reference_Title", F.lower(F.trim(F.col("title"))))
                      .select("productId", "productType", "Reference_Title")
                      .dropDuplicates(["productId"]))

    items = items.join(products_clean, on="productId", how="left")

    # ── Final select ──────────────────────────────────────────────────────────
    df_clean = items.select(
        F.col("lineItemId").alias("Item_Id"),
        F.col("fulfillmentStatus"),
        F.col("Order_Name").alias("name"),
        F.col("orderId").alias("Unique_Order_Id"),
        F.col("quantity").alias("Quantity"),
        F.col("sku").alias("SKU"),
        F.col("title").alias("Product_Name"),
        F.col("variantTitle").alias("Variant_Name"),
        F.col("orderId").alias("order"),
        F.col("Order_Name").alias("Order_Number"),
        F.col("Updated_At"),
        F.col("productId"),
        F.col("productVariantId"),
        F.col("Static_Sku"),
        F.col("Delivered_At"),
        F.col("Brand"),
        F.col("COGS"),
        F.col("orig_unit_price"),
        F.col("disc_unit_price"),
        F.col("Customer_Type_Source"),
        F.col("Item_Gross_Sales"),
        F.col("Unit_Discount"),
        F.col("Total_Item_Discount"),
        F.col("Order_Date"),
        F.col("FulfilledAt"),
        F.col("FulfillDate"),
        F.col("Product_Price"),
        F.col("Cart_Discount"),
        F.col("Product_Gross"),
        F.col("Product_Discount"),
        F.col("Product_Total_Discount"),
        F.col("Discount_Total"),
        F.col("Product_Net_Total"),
        F.col("productType").alias("Product_Type"),
        F.col("Reference_Title"),
        F.lit(None).cast("string").alias("Product_Number"),
        F.when(
            F.regexp_extract(F.col("variantTitle"), r"^(\d+)[\s-]?[Pp]ack", 1) != "",
            F.regexp_extract(F.col("variantTitle"), r"^(\d+)[\s-]?[Pp]ack", 1).cast("int")
        ).otherwise(F.lit(1)).alias("UOM"),
        F.col("Brand").alias("Product_Brand"),
        F.lit(None).cast(T.DecimalType(18,2)).alias("Product_UnitCost"),
        F.lit(None).cast(T.DecimalType(18,2)).alias("Product_COGS"),
        F.lit("No Match").alias("Match_Level"),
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
mssparkutils.notebook.exit(str({"Table": Target_LakeHouse_Table, "Record_Count": df_count}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
