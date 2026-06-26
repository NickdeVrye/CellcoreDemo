CREATE                     PROCEDURE [dbo].[StoreP_Load_Meta_Table]
AS
BEGIN

    DROP TABLE IF EXISTS [dbo].[Meta_Table];

    CREATE TABLE [dbo].[Meta_Table] (
        [Run_ID]                    int             NOT NULL,
        [Source_LakeHouse]          varchar(max)    NULL,
        [Source_LakeHouse_Schema]   varchar(max)    NULL,
        [Source_LakeHouse_Table]    varchar(max)    NULL,
        [Target_LakeHouse]          varchar(max)    NULL,
        [Target_LakeHouse_Schema]   varchar(max)    NULL,
        [Target_LakeHouse_Table]    varchar(max)    NULL,
        [CopyAction]                varchar(max)    NULL,
        [PrimaryKey]                varchar(max)    NULL,
        [Source]                    varchar(max)    NULL,
        [Destination]               varchar(max)    NULL,
        [Systems]                   varchar(max)    NULL,
        [Frequency]                 int             NULL,
        [Active]                    bit             NULL,
        [StartTime]                 varchar(max)    NULL,
        [EndTime]                   varchar(max)    NULL,
        [RunDay]                    varchar(max)    NULL,
        [APICall]                   varchar(max)   NULL,
        [ENTITY]                    varchar(100)    NULL,
        [RAW_FILES_ROOT]            varchar(500)    NULL,
        [API_VERSION]               varchar(20)     NULL,
        [KEY_VAULT_URL]             varchar(500)    NULL,
        [STORES]                    varchar(max)   NULL,
        [WATERMARK_TABLE]           varchar(200)    NULL,
        [RAW_FILES_TABLE]           varchar(200)    NULL,
        [FORCE_FULL_LOAD]           bit             NULL
    );

    INSERT INTO [dbo].[Meta_Table]
    (
        Run_ID,
        Source_LakeHouse, Source_LakeHouse_Schema, Source_LakeHouse_Table,
        Target_LakeHouse, Target_LakeHouse_Schema, Target_LakeHouse_Table,
        CopyAction, PrimaryKey,
        Source, Destination, Systems,
        Frequency, Active,
        StartTime, EndTime, RunDay,
        APICall, ENTITY, RAW_FILES_ROOT, API_VERSION, KEY_VAULT_URL,
        STORES, WATERMARK_TABLE, RAW_FILES_TABLE, FORCE_FULL_LOAD
    )
    VALUES

    -- ── RawToBronze rows (Source = 'RawLakeHouse') ───────────────────────────
    -- Picked up by RawToBronze Pipeline → nb_shopify_raw_to_bronze notebook.
    -- Source/Target LakeHouse columns are NULL; the notebook manages all table
    -- creation internally. New columns drive the notebook behaviour.

     (100, NULL, NULL, NULL, 'lh_core_bronze', NULL, NULL, NULL, NULL,
      'ShopifyRaw', 'BronzeLakeHouse', 'Shopify', 1440, 1, '02:00', '23:00', 'All',
      'orders', 'orders', '/lakehouse/default/Files/shopify/orders', '2024-10',
      'https://kv-core-dataplatform-01.vault.azure.net/',
      '[{"store_id":"biocidin","shop":"bio-botanical-research.myshopify.com","secret_name":"shopify-graphql-biocidin-token"},{"store_id":"cellcore","shop":"cellcore-biosciences.myshopify.com","secret_name":"shopify-graphql-cellcore-token"}]',
      'metadata_watermarks', 'metadata_raw_files', 0)

    ,(101, NULL, NULL, NULL, 'lh_core_bronze', NULL, NULL, NULL, NULL,
      'ShopifyRaw', 'BronzeLakeHouse', 'Shopify', 1440, 1, '02:00', '23:00', 'All',
      'customers', 'customers', '/lakehouse/default/Files/shopify/customers', '2024-10',
      'https://kv-core-dataplatform-01.vault.azure.net/',
      '[{"store_id":"biocidin","shop":"bio-botanical-research.myshopify.com","secret_name":"shopify-graphql-biocidin-token"},{"store_id":"cellcore","shop":"cellcore-biosciences.myshopify.com","secret_name":"shopify-graphql-cellcore-token"}]',
      'metadata_watermarks', 'metadata_raw_files', 0)

    -- Full-overwrite entities (IS_OVERWRITE=True in nb_shopify_raw_to_bronze)
    -- No watermark or raw-files queue; FORCE_FULL_LOAD=1 always.

    ,(103, NULL, NULL, NULL, 'lh_core_bronze', NULL, NULL, NULL, NULL,
      'ShopifyRaw', 'BronzeLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All',
      'products', 'products', '/lakehouse/default/Files/shopify/products', '2024-10',
      'https://kv-core-dataplatform-01.vault.azure.net/',
      '[{"store_id":"biocidin","shop":"bio-botanical-research.myshopify.com","secret_name":"shopify-graphql-biocidin-token"},{"store_id":"cellcore","shop":"cellcore-biosciences.myshopify.com","secret_name":"shopify-graphql-cellcore-token"}]',
      NULL, NULL, 1)

    ,(104, NULL, NULL, NULL, 'lh_core_bronze', NULL, NULL, NULL, NULL,
      'ShopifyRaw', 'BronzeLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All',
      'fulfillmentOrders', 'fulfillmentOrders', '/lakehouse/default/Files/shopify/fulfillmentOrders', '2024-10',
      'https://kv-core-dataplatform-01.vault.azure.net/',
      '[{"store_id":"biocidin","shop":"bio-botanical-research.myshopify.com","secret_name":"shopify-graphql-biocidin-token"},{"store_id":"cellcore","shop":"cellcore-biosciences.myshopify.com","secret_name":"shopify-graphql-cellcore-token"}]',
      NULL, NULL, 1)

    -- ── BronzeToSilver rows (Source = 'BronzeLakeHouse') ────────────────────
    -- Picked up by SilverToGold Pipeline → Shopify Orders Silver notebook.
    -- New columns are NULL — not used for this layer.

    ,(1,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders',                                                    'lh_core_silver', 'dbo', 'Slv_Shopify_orders',                                                    'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(2,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_billingAddress',                                     'lh_core_silver', 'dbo', 'Slv_Shopify_orders_billingAddress',                                     'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(3,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_shippingAddress',                                    'lh_core_silver', 'dbo', 'Slv_Shopify_orders_shippingAddress',                                    'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(4,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_customer',                                           'lh_core_silver', 'dbo', 'Slv_Shopify_orders_customer',                                           'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(5,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_currentCartDiscountAmountSet',                       'lh_core_silver', 'dbo', 'Slv_Shopify_orders_currentCartDiscountAmountSet',                       'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(6,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_currentSubtotalPriceSet',                            'lh_core_silver', 'dbo', 'Slv_Shopify_orders_currentSubtotalPriceSet',                            'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(7,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_currentTotalDiscountsSet',                           'lh_core_silver', 'dbo', 'Slv_Shopify_orders_currentTotalDiscountsSet',                           'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(8,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_currentTotalPriceSet',                               'lh_core_silver', 'dbo', 'Slv_Shopify_orders_currentTotalPriceSet',                               'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(9,  'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_currentTotalTaxSet',                                 'lh_core_silver', 'dbo', 'Slv_Shopify_orders_currentTotalTaxSet',                                 'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(10, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_netPaymentSet',                                      'lh_core_silver', 'dbo', 'Slv_Shopify_orders_netPaymentSet',                                      'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(11, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_originalTotalPriceSet',                              'lh_core_silver', 'dbo', 'Slv_Shopify_orders_originalTotalPriceSet',                              'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(12, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_refundDiscrepancySet',                               'lh_core_silver', 'dbo', 'Slv_Shopify_orders_refundDiscrepancySet',                               'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(13, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_subtotalPriceSet',                                   'lh_core_silver', 'dbo', 'Slv_Shopify_orders_subtotalPriceSet',                                   'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(14, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_totalCapturableSet',                                 'lh_core_silver', 'dbo', 'Slv_Shopify_orders_totalCapturableSet',                                 'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(15, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_totalDiscountsSet',                                  'lh_core_silver', 'dbo', 'Slv_Shopify_orders_totalDiscountsSet',                                  'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(16, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_totalPriceSet',                                      'lh_core_silver', 'dbo', 'Slv_Shopify_orders_totalPriceSet',                                      'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(17, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_totalRefundedShippingSet',                           'lh_core_silver', 'dbo', 'Slv_Shopify_orders_totalRefundedShippingSet',                           'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(18, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_totalShippingPriceSet',                              'lh_core_silver', 'dbo', 'Slv_Shopify_orders_totalShippingPriceSet',                              'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(19, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_currentTaxLines',                                    'lh_core_silver', 'dbo', 'Slv_Shopify_orders_currentTaxLines',                                    'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(20, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_taxLines',                                           'lh_core_silver', 'dbo', 'Slv_Shopify_orders_taxLines',                                           'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(21, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_fulfillmentOrders',                                  'lh_core_silver', 'dbo', 'Slv_Shopify_orders_fulfillmentOrders',                                  'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(22, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_fulfillments',                                       'lh_core_silver', 'dbo', 'Slv_Shopify_orders_fulfillments',                                       'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(23, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_shippingLine',                                       'lh_core_silver', 'dbo', 'Slv_Shopify_orders_shippingLine',                                       'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(24, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_shippingLine_discountedPriceSet',                    'lh_core_silver', 'dbo', 'Slv_Shopify_orders_shippingLine_discountedPriceSet',                    'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(25, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_shippingLine_originalPriceSet',                      'lh_core_silver', 'dbo', 'Slv_Shopify_orders_shippingLine_originalPriceSet',                      'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(26, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems',                                          'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems',                                          'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(27, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_taxLines',                                 'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_taxLines',                                 'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(28, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet',   'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_discountAllocations_allocatedAmountSet',   'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(29, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_discountedTotalSet',                       'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_discountedTotalSet',                       'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(30, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_discountedUnitPriceSet',                   'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_discountedUnitPriceSet',                   'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(31, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_originalTotalSet',                         'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_originalTotalSet',                         'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(32, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_originalUnitPriceSet',                     'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_originalUnitPriceSet',                     'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(33, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_totalDiscountSet',                         'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_totalDiscountSet',                         'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(34, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_product',                                  'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_product',                                  'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(35, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_lineItems_variant',                                  'lh_core_silver', 'dbo', 'Slv_Shopify_orders_lineItems_variant',                                  'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(36, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_transactions',                                       'lh_core_silver', 'dbo', 'Slv_Shopify_orders_transactions',                                       'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(37, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_refunds',                                            'lh_core_silver', 'dbo', 'Slv_Shopify_orders_refunds',                                            'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(38, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_refunds_totalRefundedSet',                           'lh_core_silver', 'dbo', 'Slv_Shopify_orders_refunds_totalRefundedSet',                           'upsert', 'store_id,orderId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(39, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_metafields',                                         'lh_core_silver', 'dbo', 'Slv_Shopify_orders_metafields',                                         'Overwrite', '',     'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)

    -- ── BronzeToSilver customer tables ──────────────────────────────────────
    ,(40, 'lh_core_bronze', 'dbo', 'Brz_Shopify_customers',                                                  'lh_core_silver', 'dbo', 'Slv_Shopify_customers',                                                  'upsert', 'store_id,customerId',  'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(41, 'lh_core_bronze', 'dbo', 'Brz_Shopify_customers_metafields',                                       'lh_core_silver', 'dbo', 'Slv_Shopify_customers_metafields',                                       'Overwrite', '', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(43, 'lh_core_bronze', 'dbo', 'Brz_Shopify_orders_customAttributes',                                    'lh_core_silver', 'dbo', 'Slv_Shopify_orders_customAttributes',                                    'upsert', 'store_id,orderId,key', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(42, 'lh_core_bronze', 'dbo', 'Brz_Shopify_products',                                                  'lh_core_silver', 'dbo', 'Slv_Shopify_products',                                                  'Overwrite', 'store_id,productId', 'BronzeLakeHouse', 'SilverLakeHouse', 'Shopify', 1440, 1, '02:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)

    -- ── SilverToGold rows (Source = 'SilverLakeHouse') ──────────────────────
    -- Picked up by SilverToGold Pipeline → SilverToGold Notebook.
    -- Source_LakeHouse_Table is the anchor table; the notebook reads all required Silver tables.

    ,(50, 'lh_core_silver', 'dbo', '',                                                                      'lh_core_gold', 'dbo', 'Orders',                                                                    'Overwrite', '',  'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 1440, 1, '04:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(51, 'lh_core_silver', 'dbo', '',                                                                      'lh_core_gold', 'dbo', 'Patients_Consumers',                                                        'Overwrite', '',         'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 1440, 1, '04:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(52, 'lh_core_silver', 'dbo', '',                                                                      'lh_core_gold', 'dbo', 'Practitioners_Professionals',                                               'Overwrite', '',  'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 1440, 1, '05:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(53, 'lh_core_silver', 'dbo', '',                                                                      'lh_core_gold', 'dbo', 'Unified_Order_Items',                                                       'Overwrite', '', 'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 1440, 1, '05:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(54, 'lh_core_silver', 'dbo', 'Slv_Shopify_customers',                                                 'lh_core_gold', 'dbo', 'Unified_Patients',                                                          'Overwrite', '', 'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 1440, 1, '04:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(55, 'lh_core_silver', 'dbo', 'Slv_Shopify_customers_metafields',                                      'lh_core_gold', 'dbo', 'Unified_Practitioners',                                                     'Overwrite', '', 'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 1440, 1, '04:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(56, 'lh_core_silver', 'dbo', '',                                                                      'lh_core_gold', 'dbo', 'Date_Table',                                                                'Overwrite', '', 'SilverLakeHouse', 'GoldLakeHouse',   'Shopify', 10080, 1, '01:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    
    -- ── BronzeToSilver Salesforce rows (Source = 'BronzeLakeHouse') ─────────────
    ,(210, 'lh_core_bronze', 'dbo', 'brz_Salesforce_Account',        'lh_core_silver', 'dbo', 'Slv_Salesforce_Account',        'Overwrite', 'Id', 'BronzeLakeHouse', 'SilverLakeHouse', 'Salesforce', 1440, 1, '03:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(211, 'lh_core_bronze', 'dbo', 'brz_Salesforce_User',           'lh_core_silver', 'dbo', 'Slv_Salesforce_User',           'Overwrite', 'Id', 'BronzeLakeHouse', 'SilverLakeHouse', 'Salesforce', 1440, 1, '03:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(212, 'lh_core_bronze', 'dbo', 'brz_Salesforce_Task',           'lh_core_silver', 'dbo', 'Slv_Salesforce_Task',           'Overwrite', 'Id', 'BronzeLakeHouse', 'SilverLakeHouse', 'Salesforce', 1440, 1, '03:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(213, 'lh_core_bronze', 'dbo', 'brz_Salesforce_Order',          'lh_core_silver', 'dbo', 'Slv_Salesforce_Order',          'Overwrite', 'Id', 'BronzeLakeHouse', 'SilverLakeHouse', 'Salesforce', 1440, 1, '03:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(214, 'lh_core_bronze', 'dbo', 'brz_Salesforce_Campaign',       'lh_core_silver', 'dbo', 'Slv_Salesforce_Campaign',       'Overwrite', 'Id', 'BronzeLakeHouse', 'SilverLakeHouse', 'Salesforce', 1440, 1, '03:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(215, 'lh_core_bronze', 'dbo', 'brz_Salesforce_CampaignMember', 'lh_core_silver', 'dbo', 'Slv_Salesforce_CampaignMember', 'Overwrite', 'Id', 'BronzeLakeHouse', 'SilverLakeHouse', 'Salesforce', 1440, 1, '03:00', '23:55', 'All', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)

    -- ── Salesforce RawToBronze rows (Source = 'SalesforceRaw') ─────────────────
    ,(200, '', '', '','lh_core_bronze', 'dbo', 'brz_Salesforce_Account','', '', 'SalesforceRaw', 'BronzeLakeHouse', 'Salesforce', 1440, 1, '02:00', '23:55', 'All', 'Account', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(201, '', '', '','lh_core_bronze', 'dbo', 'brz_Salesforce_User','', '', 'SalesforceRaw', 'BronzeLakeHouse', 'Salesforce', 1440, 1, '02:00', '23:55', 'All', 'User', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(202, '', '', '','lh_core_bronze', 'dbo', 'brz_Salesforce_Task','', '', 'SalesforceRaw', 'BronzeLakeHouse', 'Salesforce', 1440, 1, '02:00', '23:55', 'All', 'Task', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(203, '', '', '','lh_core_bronze', 'dbo', 'brz_Salesforce_Order','', '', 'SalesforceRaw', 'BronzeLakeHouse', 'Salesforce', 1440, 1, '02:00', '23:55', 'All', 'Order', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(204, '', '', '','lh_core_bronze', 'dbo', 'brz_Salesforce_Campaign','', '', 'SalesforceRaw', 'BronzeLakeHouse', 'Salesforce', 1440, 1, '02:00', '23:55', 'All', 'Campaign', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ,(205, '', '', '','lh_core_bronze', 'dbo', 'brz_Salesforce_CampaignMember','', '', 'SalesforceRaw', 'BronzeLakeHouse', 'Salesforce', 1440, 1, '02:00', '23:55', 'All', 'CampaignMember', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
    ;

END;