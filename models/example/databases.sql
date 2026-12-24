{% set post_hook_sql %}{% raw %}
drop table if exists public.tuco_kids_sales_consolidated_intermediate;
CREATE TABLE public.tuco_kids_sales_consolidated_intermediate AS

SELECT 
    NULL::VARCHAR(256) AS customer_id,
    UPPER(SHOP_NAME) AS SHOP_NAME,
    case when UPPER(marketplace) like '%SHOPIFY%' then 'WEBSITE' ELSE upper(marketplace) end AS marketplace,
    coalesce(s.channel,UPPER(marketplace)) AS CHANNEL,
    UPPER(marketplace) AS SOURCE,
    ORDER_ID,
    reference_code,
    NULL::VARCHAR(256) AS tags,
    contact_num AS PHONE,
    customer_name AS NAME,
    email AS EMAIL,
    CAST(shipping_last_update_date AS TIMESTAMP) AS SHIPPING_LAST_UPDATE_DATE,
    regexp_replace(lower(sku::varchar), '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') as SKU,
    PRODUCT_ID,
    UPPER(PRODUCTNAME) AS PRODUCT_NAME,
    CURRENCY,
    UPPER(CITY) AS City,
    UPPER(STATE) AS State,
    UPPER(ORDER_STATUS) AS Order_Status,
    CAST(CAST(ORDER_DATE AS TIMESTAMP) AS DATE) AS Order_Date,
    CAST(ORDER_DATE AS TIMESTAMP) AS ORDER_TIME,
    SUBORDER_QUANTITY AS QUANTITY,
    COALESCE(SELLING_PRICE, 0) - COALESCE(tax, 0) + COALESCE(DISCOUNT, 0) AS GROSS_SALES_BEFORE_TAX,
    DISCOUNT,
    TAX,
    SHIPPING_PRICE,
    SELLING_PRICE,
    UPPER(ORDER_STATUS) AS OMS_Order_Status,
    UPPER(b.Shipping_status) AS SHIPPING_STATUS,
    UPPER(COALESCE(shipmap.final_shipping_status, b.shipping_status)) AS FINAL_SHIPPING_STATUS,
    Marketplace_LineItem_ID AS SALEORDERITEMCODE,
    suborder_id AS SALES_ORDER_ITEM_ID,
    AWB,
    NULL::VARCHAR(256) AS Payment_Gateway,
    payment_mode AS Payment_Mode,
    UPPER(COURIER) AS COURIER,
    CAST(MANIFEST_DATE AS TIMESTAMP) AS DISPATCH_DATE,
    CAST(DELIVERED_DATE AS TIMESTAMP) AS DELIVERED_DATE,
    CASE WHEN LOWER(COALESCE(ShipMap.shipping_status, b.shipping_status)) = 'delivered' THEN 1 ELSE 0 END AS DELIVERED_STATUS,
    IS_REFUND AS RETURN_FLAG,
    CASE WHEN is_refund = 1 THEN CAST(suborder_quantity AS BIGINT) END AS returned_quantity,
    CASE WHEN is_refund = 1 AND LOWER(order_status) NOT IN ('cancelled') THEN COALESCE(is_refund, 0) END AS returned_sales,
    CASE WHEN is_refund = 0 AND LOWER(order_status) IN ('cancelled') THEN CAST(suborder_quantity AS BIGINT) END AS cancelled_quantity,
    CAST(new_customer_flag AS VARCHAR(256)) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS ACQUISITION_PRODUCT,
    CAST(Days_in_shipment AS BIGINT) AS DAYS_IN_SHIPMENT,
    NULL::DATE AS MARKETPLACE_ACQUISITION_DATE,
    SKU AS SKU_CODE,
    UPPER(mapped_product_name) AS PRODUCT_NAME_FINAL,
    UPPER(mapped_category) AS PRODUCT_CATEGORY,
    null::varchar(256) AS PRODUCT_SUB_CATEGORY,
    COALESCE(CASE WHEN b.commonsku = '' THEN NULL ELSE regexp_replace(lower(b.commonsku::varchar), '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') END, regexp_replace(lower(b.master_sku::varchar), '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '')) AS commonsku,
    UPPER(WAREHOUSE_NAME) AS WAREHOUSE,
    pincode,
    pickup_pincode as source_pincode,
    NULL::VARCHAR(256) AS Source_name,
    NULL::VARCHAR(256) AS Mapped_Source_Name,
    NULL::VARCHAR(256) AS Order_Type,
    b.invoice_date,
    NULL::DATE AS refund_date_final,
    NULL::NUMERIC AS refund_value,
    NULL::TIMESTAMP AS cancelled_at,
    b.size,
    b.courier_aggregator_name 
FROM public.tuco_kids_EasyEcom_FACT_ITEMS b 

LEFT JOIN (
    SELECT *
    FROM (
        SELECT 
            UPPER(Shipping_status) AS shipping_status,
            UPPER(mapped_status) AS final_shipping_status,
            ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
        FROM public.shipment_status_mapping
    ) shipmap
    WHERE shipmap.rw = 1
) ShipMap ON LOWER(COALESCE(b.shipping_status, b.order_status)) = LOWER(ShipMap.shipping_status)
LEFT JOIN (
    select *
    from
    (select order_name,
           line_item_id,
           UPPER(COALESCE(GA4.CHANNEL, b.FINAL_UTM_CHANNEL)) AS CHANNEL,
           row_number() over (partition by order_name,line_item_id order by b.order_timestamp desc) as rw
    from public.tuco_kids_shopify_fact_items b
    LEFT JOIN (
        SELECT *
        FROM (
            SELECT
                transactionid,
                final_source,
                channel,
                ROW_NUMBER() OVER (PARTITION BY transactionid ORDER BY 1) AS rn
            FROM public.tuco_kids_ga_order_by_source_consolidated
        ) x
        WHERE rn = 1
    ) GA4
    ON REPLACE(CAST(b.order_name AS VARCHAR), '#', '') = REPLACE(CAST(GA4.transactionid AS VARCHAR), '#', '')
    )
    where rw=1   
) s
ON REPLACE(CAST(s.order_name AS VARCHAR), '#', '') = REPLACE(CAST(b.reference_code AS VARCHAR), '#', '')
   AND REPLACE(CAST(s.LINE_ITEM_ID AS VARCHAR), '`', '') = REPLACE(CAST(b.Marketplace_LineItem_ID AS VARCHAR), '`', '')
WHERE NOT (
    LOWER(marketplace) LIKE '%amazon%'
    OR LOWER(marketplace) LIKE '%flipkart%'
    OR LOWER(marketplace) LIKE '%blink%'
    OR LOWER(marketplace) LIKE '%swiggy%'
    OR LOWER(marketplace) LIKE '%zepto%'
    OR LOWER(marketplace) LIKE '%b2b%'
)

UNION ALL

SELECT 
    NULL::VARCHAR(256) AS customer_id,
    UPPER(afi.SHOP_NAME) AS Shop_name,
    CASE WHEN afi.shop_name like 'Amazon_FBA' THEN 'AMAZON FBA' ELSE 'AMAZON' END AS marketplace,
    'AMAZON' AS CHANNEL,
    'AMAZON' AS SOURCE,
    afi.ORDER_ID,
    afi.ORDER_ID AS reference_code,
    NULL::VARCHAR(256) AS tags,
    NULL::VARCHAR(256) AS PHONE,
    afi.NAME,
    COALESCE(EEFI.EMAIL, UFI.EMAIL, AFI.EMAIL) AS EMAIL,
    COALESCE(
        CAST(EEFI.shipping_last_update_date AS TIMESTAMP),
        CAST(UFI.shipping_last_update_date AS TIMESTAMP)
    ) AS SHIPPING_LAST_UPDATE_DATE,
    regexp_replace(lower(afi.sku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') as SKU,
    CAST(afi.PRODUCT_ID AS VARCHAR(256)) AS PRODUCT_ID,
    afi.PRODUCT_NAME,
    afi.CURRENCY,
    UPPER(afi.CITY) AS CITY,
    UPPER(afi.STATE) AS State,
    UPPER(afi.ORDER_STATUS) AS Order_Status,
    CAST(afi.ORDER_TIMESTAMP AS DATE) AS Order_Date,
    CAST(afi.ORDER_TIMESTAMP AS TIMESTAMP) AS Order_Time,
    afi.QUANTITY,
    COALESCE(TOTAL_SALES, 0) - COALESCE(afi.tax, 0) + COALESCE(DISCOUNT_BEFORE_TAX, 0) AS GROSS_SALES_BEFORE_TAX,
    DISCOUNT_BEFORE_TAX AS DISCOUNT,
    afi.TAX,
    afi.SHIPPING_PRICE,
    TOTAL_SALES AS SELLING_PRICE,
    UPPER(COALESCE(EEFI.order_status, UFI.order_status)) AS OMS_order_status,
    UPPER(COALESCE(EEFI.shipping_status, UFI.shipping_status)) AS SHIPPING_STATUS,
    UPPER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) AS FINAL_SHIPPING_STATUS,
    afi.ORDER_ID::VARCHAR || '-' || afi.PRODUCT_ID::VARCHAR AS SALEORDERITEMCODE,
    afi.ORDER_ID::VARCHAR || '-' || afi.PRODUCT_ID::VARCHAR AS SALES_ORDER_ITEM_ID,
    COALESCE(EEFI.awb, UFI.awb) AS AWB,
    NULL::VARCHAR(256) AS Payment_Gateway,
    UPPER(COALESCE(EEFI.payment_mode, UFI.payment_mode)) AS Payment_Mode,
    UPPER(COALESCE(EEFI.Courier, UFI.courier)) AS COURIER,
    CAST(COALESCE(EEFI.manifest_date, UFI.dispatch_date) AS TIMESTAMP) AS DISPATCH_DATE,
    CAST(COALESCE(EEFI.delivered_date, UFI.delivered_date) AS TIMESTAMP) AS DELIVERED_DATE,
    CASE WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status, EEFI.shipping_status)) = 'delivered' THEN 1 ELSE 0 END AS DELIVERED_STATUS,
    afi.IS_REFUND AS RETURN_FLAG,
    CASE WHEN afi.is_refund = 1 THEN CAST(afi.quantity AS BIGINT) END AS returned_quantity,
    CASE WHEN afi.is_refund = 1 THEN afi.total_sales END AS returned_sales,
    CASE WHEN afi.is_refund = 0 AND LOWER(afi.order_status) = 'cancelled' THEN CAST(afi.quantity AS BIGINT) END AS cancelled_quantity,
    NULL::VARCHAR(256) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS ACQUISITION_PRODUCT,
    CASE 
        WHEN LOWER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) IN ('delivered', 'delivered to origin') 
            THEN DATEDIFF(day, CAST(afi.ORDER_TIMESTAMP AS DATE), CURRENT_DATE)
        WHEN LOWER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) IN ('in transit', 'shipment created') 
            THEN DATEDIFF(day, CAST(afi.ORDER_TIMESTAMP AS DATE), CURRENT_DATE)
    END AS Days_in_Shipment,
    NULL::DATE AS ACQUISITION_DATE,
    COALESCE(afi.SKU, UFI.PRODUCT_ID, EEFI.SKU) AS SKU_CODE,
    UPPER(AFI.PRODUCT_NAME_FINAL) AS PRODUCT_NAME_FINAL,
    UPPER(AFI.PRODUCT_CATEGORY) AS PRODUCT_CATEGORY,
    UPPER(AFI.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY,
    regexp_replace(lower(afi.commonsku::varchar), '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS commonsku,
    REPLACE(REPLACE(REPLACE(REPLACE(UPPER(EEFI.warehouse_NAME),'AMAZON_FBA_',''),'_AUTO',''),'UNBOTTLE PRIVATE LIMITED - ',''),'_SELLERFLEX','') AS WAREHOUSE,
    CAST(eefi.pincode AS VARCHAR(20)) AS pincode,
    CAST(pickup_pincode AS VARCHAR(20)) AS pickup_pincode,
    NULL::VARCHAR(256) AS Source_name,
    NULL::VARCHAR(256) AS Mapped_Source_Name,
    afi.Order_Type,
    COALESCE(eefi.invoice_date) AS Invoice_Date,
    NULL::DATE AS refund_date_final,
    NULL::NUMERIC AS refund_value,
    NULL::TIMESTAMP AS cancelled_at,
    afi.size,
    eefi.courier_aggregator_name
FROM public.tuco_kids_amazon_fact_items AFI

LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
        FROM public.tuco_kids_EasyEcom_FACT_ITEMS
    ) z
    WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%amazon%'
) EEFI ON AFI.Order_id = EEFI.reference_code AND AFI.SKU = EEFI.sku

LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
        FROM public.tuco_kids_UNICOMMERCE_FACT_ITEMS 
        WHERE LOWER(marketplace) LIKE '%amazon%'
    ) ufi
    WHERE ufi.rw = 1
) UFI ON CAST(AFI.order_id AS VARCHAR(256)) = CAST(UFI.order_id AS VARCHAR(256)) 
    AND CAST(AFI.product_id AS VARCHAR(256)) = CAST(UFI.PRODUCT_ID AS VARCHAR(256))

LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY LOWER(facility) ORDER BY 1) AS rw 
        FROM public.facility_pincode
    ) fa
    WHERE rw = 1
) fa ON LOWER(ufi.warehouse_name) = LOWER(fa.facility)

LEFT JOIN (
    SELECT *
    FROM (
        SELECT 
            UPPER(Shipping_status) AS shipping_status,
            UPPER(mapped_status) AS final_shipping_status,
            ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
        FROM public.shipment_status_mapping
    ) shipmap
    WHERE shipmap.rw = 1
) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, afi.ORDER_STATUS)) 
    = LOWER(ShipMap.shipping_status)

UNION ALL

SELECT 
    ffi.customer_id AS customer_id,
    UPPER(ffi.shop_name) AS SHOP_NAME,
    UPPER(ffi.shop_name) as marketplace,
    'FLIPKART' AS CHANNEL,
    'FLIPKART' AS SOURCE,
    ffi."order id" AS ORDER_ID,
    ffi.order_name AS reference_code,
    ffi.tags AS tags,
    ffi.phone AS PHONE,
    ffi.name AS NAME,
    ffi.email AS EMAIL,
    COALESCE(
        CAST(ffi.order_service_completion_date AS TIMESTAMP),
        CAST(ffi.delivery_date AS TIMESTAMP),
        CAST(ffi.dispatch_date AS TIMESTAMP)
    ) AS SHIPPING_LAST_UPDATE_DATE,
    regexp_replace(lower(ffi.sku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS SKU,
    ffi.product_id AS PRODUCT_ID,
    UPPER(ffi.PRODUCT_NAME) AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    UPPER(ffi.city) AS CITY,
    UPPER(ffi.state) AS State,
    UPPER(CASE 
        WHEN ffi.cancellation_date IS NOT NULL THEN 'CANCELLED'
        WHEN ffi.return_id IS NOT NULL THEN 'RETURNED'
        WHEN ffi.delivery_date IS NOT NULL THEN 'DELIVERED'
        WHEN ffi.dispatch_date IS NOT NULL THEN 'SHIPPED'
        ELSE ffi.order_item_status
    END) AS ORDER_STATUS,
    CAST(ffi.order_date AS DATE) AS Order_Date,
    CAST(ffi.order_date AS TIMESTAMP) AS Order_Time,
    ffi.quantity AS QUANTITY,
    ffi.gross_sales_before_tax AS GROSS_SALES_BEFORE_TAX,
    ffi.discount_before_tax AS DISCOUNT,
    ffi.tax AS TAX,
    ffi.shipping_price AS SHIPPING_PRICE,
    ffi.total_sales AS SELLING_PRICE,
    UPPER(ffi.order_item_status) AS OMS_order_status,
    UPPER(CASE 
        WHEN ffi.delivery_date IS NOT NULL THEN 'DELIVERED'
        WHEN ffi.dispatch_date IS NOT NULL THEN 'IN TRANSIT'
        WHEN ffi.cancellation_date IS NOT NULL THEN 'CANCELLED'
        WHEN ffi.return_id IS NOT NULL THEN 'RETURNED'
        ELSE ffi.order_item_status
    END) AS SHIPPING_STATUS,
    UPPER(CASE 
        WHEN ffi.delivery_date IS NOT NULL THEN 'DELIVERED'
        WHEN ffi.dispatch_date IS NOT NULL THEN 'IN TRANSIT'
        WHEN ffi.cancellation_date IS NOT NULL THEN 'CANCELLED'
        WHEN ffi.return_id IS NOT NULL THEN 'RETURNED'
        ELSE ffi.order_item_status
    END) AS FINAL_SHIPPING_STATUS,
    ffi.line_item_id AS SALEORDERITEMCODE,
    ffi.line_item_id AS SALES_ORDER_ITEM_ID,
    coalesce(ffi.AWB,eefi.awb) as awb,
    NULL::VARCHAR(256) AS PAYMENT_GATEWAY,
    UPPER(coalesce(ffi.payment_mode,eefi.payment_mode)) AS payment_mode,
    coalesce(ffi.courier,eefi.courier) AS COURIER,
    coalesce(CAST(ffi.dispatch_date AS TIMESTAMP),cast(eefi.manifest_date as timestamp)) AS DISPATCH_DATE,
    coalesce(CAST(ffi.delivery_date AS TIMESTAMP),cast(eefi.manifest_date as timestamp)) AS DELIVERED_DATE,
    CASE WHEN coalesce(ffi.delivery_date,eefi.delivered_date) IS NOT NULL THEN 1 ELSE 0 END AS DELIVERED_STATUS,
    coalesce(ffi.is_refund,eefi.is_refund) AS RETURN_FLAG,
    CASE WHEN coalesce(ffi.is_refund,eefi.is_refund) = 1 THEN CAST(ffi.quantity AS BIGINT) END AS returned_quantity,
    CASE WHEN coalesce(ffi.is_refund,eefi.is_refund) = 1 THEN ffi.total_sales END AS returned_sales,
    CASE WHEN ffi.cancellation_date IS NOT NULL THEN CAST(ffi.quantity AS BIGINT) END AS cancelled_quantity,
    NULL::VARCHAR(256) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS acquisition_product,
    CAST(CASE 
        WHEN coalesce(ffi.delivery_date,eefi.delivered_date) IS NOT NULL 
            THEN DATEDIFF(day, CAST(ffi.order_date AS DATE), coalesce(ffi.delivery_date,eefi.delivered_date))
        WHEN coalesce(CAST(ffi.dispatch_date AS TIMESTAMP),cast(eefi.manifest_date as timestamp)) IS NOT NULL 
            THEN DATEDIFF(day, CAST(ffi.order_date AS DATE), CURRENT_DATE)
    END AS BIGINT) AS Days_in_Shipment,
    NULL::DATE AS MARKETPLACE_ACQUISITION_DATE,
    ffi.SKU AS SKU_CODE,
    UPPER(COALESCE(sm.Product_name, ffi.PRODUCT_NAME)) AS PRODUCT_NAME_FINAL,
    UPPER(COALESCE(sm.category, ffi.category)) AS PRODUCT_CATEGORY,
    UPPER(sm.sub_category) AS PRODUCT_SUB_CATEGORY,
    coalesce(regexp_replace(lower(ffi.commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', ''),regexp_replace(lower(sm.commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '')) AS commonsku,
    case when UPPER(coalesce(nullif(ffi."Warehouse ID",'NA'),eefi.warehouse_name)) = 'FLIPKART_ADVANTAGE_SANPKA 01 FLIPKART' then 'gur_san_wh_nl_01nl'
     when UPPER(coalesce(nullif(ffi."Warehouse ID",'NA'),eefi.warehouse_name)) = 'FLIPKART_ADVANTAGE_FLIPKART - LUCKNOW WAREHOUSE' then 'luc_has_wh_nl_02nl'
     when UPPER(coalesce(nullif(ffi."Warehouse ID",'NA'),eefi.warehouse_name)) = 'FLIPKART_ADVANTAGE_UNBOTTLE PRIVATE LIMITED - FLIPKART GUWAHATI FC' then 'guw_kam_wh_nl_02nl'
     when UPPER(coalesce(nullif(ffi."Warehouse ID",'NA'),eefi.warehouse_name)) = 'FLIPKART_ADVANTAGE_FLIPKART - HYDERABAD MEDCHAL WAREHOUSE' then 'hyderabad_medchal_01'
    else UPPER(coalesce(nullif(ffi."Warehouse ID",'NA'),eefi.warehouse_name)) end as Warehouse,
    ffi.pincode AS pincode,
    NULL::VARCHAR(20) AS source_pincode,
    NULL::VARCHAR(256) AS Source_name,
    NULL::VARCHAR(256) AS Mapped_Source_Name,
    'B2C' AS Order_Type,
    NULL::DATE AS invoice_date,
    CAST(ffi.return_approval_date AS DATE) AS refund_date_final,
    CASE WHEN ffi.is_refund = 1 THEN ffi.total_sales END AS refund_value,
    ffi.cancellation_date AS cancelled_at,
    ffi.size,
    eefi.courier_aggregator_name as courier_aggregator_name  
FROM public.tuco_kids_flipkart_fact_items ffi  
LEFT JOIN (
    SELECT * 
    FROM (
        SELECT 
            commonsku as sku,
            commonsku,
            category,
            sub_category,
            Product_name,
            ROW_NUMBER() OVER (PARTITION BY SKU ORDER BY 1) AS rw 
        FROM public.tuco_kids_SKU_Master
    )
    WHERE rw = 1
) sm ON ffi.SKU = sm.SKU

LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY reference_code, marketplace_lineitem_id ORDER BY last_update_date DESC) AS rw
        FROM public.tuco_kids_EasyEcom_FACT_ITEMS 
       
    ) z
    WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%flipkart%'
) EEFI ON FFI."order id" = EEFI.reference_code AND FFI.line_item_id = EEFI.marketplace_lineitem_id

UNION ALL


SELECT 
    null::varchar AS customer_id,
    'BLINKIT' AS SHOP_NAME,
    'BLINKIT' marketplace,
    'BLINKIT' AS CHANNEL,
    'BLINKIT' AS SOURCE,
    bi.order_id AS ORDER_ID,
    bi.order_id AS reference_code,
    null::varchar  AS tags,
    null::varchar  AS PHONE,
    null::varchar  AS NAME,
    null::varchar  AS EMAIL,
    bi.order_date AS SHIPPING_LAST_UPDATE_DATE,
    regexp_replace(lower(bi.commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS SKU,
    bi.product_id AS PRODUCT_ID,
    UPPER(bi.PRODUCT_NAME) AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    UPPER(bi.city) AS CITY,
    null::varchar AS State,
    'DELIVERED' AS ORDER_STATUS,
    CAST(bi.order_date AS DATE) AS Order_Date,
    CAST(bi.order_date AS TIMESTAMP) AS Order_Time,
    bi.quantity AS QUANTITY,
    bi.Selling_Price_final AS GROSS_SALES_BEFORE_TAX,
    null::DOUBLE PRECISION AS DISCOUNT,
    null::DOUBLE PRECISION AS TAX,
    null::DOUBLE PRECISION AS SHIPPING_PRICE,
    bi.Selling_Price_final AS SELLING_PRICE,
    'DELIVERED' AS OMS_order_status,
    'DELIVERED' AS SHIPPING_STATUS,
    'DELIVERED' AS FINAL_SHIPPING_STATUS,
    bi.order_id AS SALEORDERITEMCODE,
    bi.order_id AS SALES_ORDER_ITEM_ID,
    null::varchar AWB,
    NULL::VARCHAR(256) AS PAYMENT_GATEWAY,
    null::varchar AS payment_mode,
    'BLINKIT' AS COURIER,
    CAST(bi.order_date AS TIMESTAMP) AS DISPATCH_DATE,
    CAST(bi.order_date AS TIMESTAMP) AS DELIVERED_DATE,
    1 AS DELIVERED_STATUS,
    0 AS RETURN_FLAG,
    0 AS returned_quantity,
    0 AS returned_sales,
    0 AS cancelled_quantity,
    NULL::VARCHAR(256) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS acquisition_product,
    0 AS Days_in_Shipment,
    NULL::DATE AS MARKETPLACE_ACQUISITION_DATE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS SKU_CODE,
    upper(PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL,
    UPPER(bi.product_category) AS PRODUCT_CATEGORY,
    UPPER(product_type) AS PRODUCT_TYPE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS commonsku,
    UPPER(bi.city) || '-' ||'BLINKIT' AS WAREHOUSE,
    NULL::VARCHAR(20) AS pincode,
    NULL::VARCHAR(20) AS source_pincode,
    NULL::VARCHAR(256) AS Source_name,
    NULL::VARCHAR(256) AS Mapped_Source_Name,
    'B2C' AS Order_Type,
    ORDER_DATE AS invoice_date,
    CAST(null AS DATE) AS refund_date_final,
    0 AS refund_value,
    null::date AS cancelled_at,
    bi.size,
    null as courier_aggregator_name
FROM public.Tuco_Kids_Blinkit_sales_Fact_items bi

UNION ALL

SELECT 
    null::varchar AS customer_id,
    'SWIGGY-INSTAMART' AS SHOP_NAME,
    'SWIGGY-INSTAMART' marketplace,
    'SWIGGY-INSTAMART' AS CHANNEL,
    'SWIGGY-INSTAMART' AS SOURCE,
    si.order_id AS ORDER_ID,
    si.order_id AS reference_code,
    null::varchar  AS tags,
    null::varchar  AS PHONE,
    null::varchar  AS NAME,
    null::varchar  AS EMAIL,
    si.order_date AS SHIPPING_LAST_UPDATE_DATE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '')AS SKU,
    si.ITEM_CODE AS PRODUCT_ID,
    UPPER(si.PRODUCT_NAME) AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    UPPER(si.city) AS CITY,
    null::varchar AS State,
    'DELIVERED' AS ORDER_STATUS,
    CAST(si.order_date AS DATE) AS Order_Date,
    CAST(si.order_date AS TIMESTAMP) AS Order_Time,
    si.quantity AS QUANTITY,
    si.Selling_Price_final AS GROSS_SALES_BEFORE_TAX,
    null::DOUBLE PRECISION AS DISCOUNT,
    null::DOUBLE PRECISION AS TAX,
    null::DOUBLE PRECISION AS SHIPPING_PRICE,
    si.Selling_Price_final AS SELLING_PRICE,
    'DELIVERED' AS OMS_order_status,
    'DELIVERED' AS SHIPPING_STATUS,
    'DELIVERED' AS FINAL_SHIPPING_STATUS,
    si.order_id AS SALEORDERITEMCODE,
    si.order_id AS SALES_ORDER_ITEM_ID,
    null::varchar AWB,
    NULL::VARCHAR(256) AS PAYMENT_GATEWAY,
    null::varchar AS payment_mode,
    'SWIGGY-INSTAMART' AS COURIER,
    CAST(si.order_date AS TIMESTAMP) AS DISPATCH_DATE,
    CAST(si.order_date AS TIMESTAMP) AS DELIVERED_DATE,
    1 AS DELIVERED_STATUS,
    0 AS RETURN_FLAG,
    0 AS returned_quantity,
    0 AS returned_sales,
    0 AS cancelled_quantity,
    NULL::VARCHAR(256) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS acquisition_product,
    0 AS Days_in_Shipment,
    NULL::DATE AS MARKETPLACE_ACQUISITION_DATE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS SKU_CODE,
    upper(PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL,
    UPPER(si.product_category) AS PRODUCT_CATEGORY,
    UPPER(product_type) AS PRODUCT_TYPE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS commonsku,
    UPPER(si.city) || '-' ||'SWIGGY' AS WAREHOUSE,
    NULL::VARCHAR(20) AS pincode,
    NULL::VARCHAR(20) AS source_pincode,
    NULL::VARCHAR(256) AS Source_name,
    NULL::VARCHAR(256) AS Mapped_Source_Name,
    'B2C' AS Order_Type,
    ORDER_DATE AS invoice_date,
    CAST(null AS DATE) AS refund_date_final,
    0 AS refund_value,
    null::date AS cancelled_at,
    si.size,
    null as courier_aggregator_name
FROM public.Tuco_Kids_SWIGGY_SALES_FACT_ITEMS si

union ALL


SELECT 
    null::varchar AS customer_id,
    'ZEPTO' AS SHOP_NAME,
    'ZEPTO' marketplace,
    'ZEPTO' AS CHANNEL,
    'ZEPTO' AS SOURCE,
    zi.order_item AS ORDER_ID,
    zi.order_item AS reference_code,
    null::varchar  AS tags,
    null::varchar  AS PHONE,
    null::varchar  AS NAME,
    null::varchar  AS EMAIL,
    zi.order_date AS SHIPPING_LAST_UPDATE_DATE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS SKU,
    zi.sku_number AS PRODUCT_ID,
    UPPER(zi.PRODUCT_NAME) AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    UPPER(zi.city) AS CITY,
    null::varchar AS State,
    'DELIVERED' AS ORDER_STATUS,
    CAST(zi.order_date AS DATE) AS Order_Date,
    CAST(zi.order_date AS TIMESTAMP) AS Order_Time,
    zi.quantity AS QUANTITY,
    zi.Selling_Price AS GROSS_SALES_BEFORE_TAX,
    null::DOUBLE PRECISION AS DISCOUNT,
    null::DOUBLE PRECISION AS TAX,
    null::DOUBLE PRECISION AS SHIPPING_PRICE,
    zi.Selling_Price AS SELLING_PRICE,
    'DELIVERED' AS OMS_order_status,
    'DELIVERED' AS SHIPPING_STATUS,
    'DELIVERED' AS FINAL_SHIPPING_STATUS,
    zi.order_item AS SALEORDERITEMCODE,
    zi.order_item AS SALES_ORDER_ITEM_ID,
    null::varchar AWB,
    NULL::VARCHAR(256) AS PAYMENT_GATEWAY,
    null::varchar AS payment_mode,
    'ZEPTO' AS COURIER,
    CAST(zi.order_date AS TIMESTAMP) AS DISPATCH_DATE,
    CAST(zi.order_date AS TIMESTAMP) AS DELIVERED_DATE,
    1 AS DELIVERED_STATUS,
    0 AS RETURN_FLAG,
    0 AS returned_quantity,
    0 AS returned_sales,
    0 AS cancelled_quantity,
    NULL::VARCHAR(256) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS acquisition_product,
    0 AS Days_in_Shipment,
    NULL::DATE AS MARKETPLACE_ACQUISITION_DATE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS SKU_CODE,
    upper(PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL,
    UPPER(zi.product_category) AS PRODUCT_CATEGORY,
    UPPER(product_type) AS PRODUCT_TYPE,
    regexp_replace(lower(commonsku)::varchar, '"|_5@129|_7@99|_clm|_dsk|_mfn|_fba|-fba', '') AS commonsku,
    UPPER(zi.city) || '-' ||'ZEPTO' AS WAREHOUSE,
    NULL::VARCHAR(20) AS pincode,
    NULL::VARCHAR(20) AS source_pincode,
    NULL::VARCHAR(256) AS Source_name,
    NULL::VARCHAR(256) AS Mapped_Source_Name,
    'B2C' AS Order_Type,
    ORDER_DATE AS invoice_date,
    CAST(null AS DATE) AS refund_date_final,
    0 AS refund_value,
    null::date AS cancelled_at,
    zi.size,
    null as courier_aggregator_name
FROM public.tuco_kids_zepto_sales_fact_items zi

union ALL

select *
from public.tuco_kids_nykaa_sales_join
;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select database, schema, "table" from SVV_TABLE_INFO limit 1
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            