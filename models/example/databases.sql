{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE msr_db.maplemonk.msr_wh_EasyEcom_FACT_ITEMS AS

WITH
orders AS (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY order_id, invoice_id ORDER BY last_update_date DESC) AS rw
        FROM msr_db.maplemonk.EasyEcom_msr_trader_easyecom_CUSTOMER_ORDERS c
    ) a
    WHERE rw = 1
),

first_order AS (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY contact_num ORDER BY order_date ASC) AS rw
        FROM msr_db.maplemonk.EasyEcom_msr_trader_easyecom_CUSTOMER_ORDERS c
    ) a
    WHERE rw = 1
),

pick_up_dates AS (
    SELECT *
    FROM (
        SELECT
            A.value:suborder_id::VARCHAR AS suborder_id,
            COALESCE(TRY_TO_TIMESTAMP(B.value:time::VARCHAR, 'DD Mon YYYY, HH24:MI'),
                     TRY_TO_TIMESTAMP(B.value:time::VARCHAR)) AS picked_up_time,
            ROW_NUMBER() OVER (
                PARTITION BY A.value:suborder_id::VARCHAR
                ORDER BY COALESCE(TRY_TO_TIMESTAMP(B.value:time::VARCHAR, 'DD Mon YYYY, HH24:MI'),
                                  TRY_TO_TIMESTAMP(B.value:time::VARCHAR))
            ) AS rw
        FROM orders o,
             LATERAL FLATTEN(INPUT => o.suborders) A,
             LATERAL FLATTEN(INPUT => PARSE_JSON(o.shipping_history)) B
        WHERE LOWER(B.value:status::VARCHAR) LIKE ANY ('picked up', 'pickupdone')
    )
    WHERE rw = 1
),

intransit_dates AS (
    SELECT *
    FROM (
        SELECT
            A.value:suborder_id::VARCHAR AS suborder_id,
            COALESCE(TRY_TO_TIMESTAMP(B.value:time::VARCHAR, 'DD Mon YYYY, HH24:MI'),
                     TRY_TO_TIMESTAMP(B.value:time::VARCHAR)) AS intransit_time,
            ROW_NUMBER() OVER (
                PARTITION BY A.value:suborder_id::VARCHAR
                ORDER BY COALESCE(TRY_TO_TIMESTAMP(B.value:time::VARCHAR, 'DD Mon YYYY, HH24:MI'),
                                  TRY_TO_TIMESTAMP(B.value:time::VARCHAR))
            ) AS rw
        FROM orders o,
             LATERAL FLATTEN(INPUT => o.suborders) A,
             LATERAL FLATTEN(INPUT => PARSE_JSON(o.shipping_history)) B
        WHERE LOWER(B.value:status::VARCHAR) LIKE ANY ('in transit', '%arrivedat%')
    )
    WHERE rw = 1
),

delivery_dates AS (
    SELECT *
    FROM (
        SELECT
            A.value:suborder_id::VARCHAR AS suborder_id,
            COALESCE(TRY_TO_TIMESTAMP(B.value:time::VARCHAR, 'DD Mon YYYY, HH24:MI'),
                     TRY_TO_TIMESTAMP(B.value:time::VARCHAR)) AS delivered_time,
            ROW_NUMBER() OVER (
                PARTITION BY A.value:suborder_id::VARCHAR
                ORDER BY COALESCE(TRY_TO_TIMESTAMP(B.value:time::VARCHAR, 'DD Mon YYYY, HH24:MI'),
                                  TRY_TO_TIMESTAMP(B.value:time::VARCHAR))
            ) AS rw
        FROM orders o,
             LATERAL FLATTEN(INPUT => o.suborders) A,
             LATERAL FLATTEN(INPUT => PARSE_JSON(o.shipping_history)) B
        WHERE LOWER(B.value:status::VARCHAR) = 'delivered'
    )
    WHERE rw = 1
),

lines AS (
    SELECT
        o.PIN_CODE AS pincode,
        o.carrier_id,
        o.courier,
        o.customer_name,
        o.email,
        o.contact_num,
        o.MARKETPLACE,
        o.MARKETPLACE_ID,
        o.ORDER_ID,
        A.value:suborder_id::VARCHAR AS suborder_id,
        o.invoice_id,
        o.reference_code,
        o.manifest_date,
        o.shipping_last_update_date,
        o.shipping_status,
        o.awb_number AS awb,
        A.value:marketplace_sku::VARCHAR AS sku,
        A.value:sku::VARCHAR AS master_sku,
        A.value:sku_type::VARCHAR AS sku_type,
        A.value:product_id::VARCHAR AS product_id,
        A.value:suborder_num::VARCHAR AS marketplace_lineitem_id,
        A.value:productName::VARCHAR AS productname,
        CASE WHEN o.pickup_country = 'India' THEN 'INR' END AS CURRENCY,
        UPPER(o.CITY::VARCHAR) AS City,
        UPPER(o.STATE::VARCHAR) AS State,
        o.order_status,
        o.ORDER_Date,
        IFNULL(TRY_TO_DOUBLE(REPLACE(A.value:total_shipping_charge::VARCHAR, ',', '')), 0) AS shipping_price,
        TRY_TO_NUMBER(A.value:item_quantity::VARCHAR) AS number_of_products_in_combo,
        TRY_TO_NUMBER(A.value:suborder_quantity::VARCHAR) AS suborder_quantity,
        TRY_TO_NUMBER(A.value:shipped_quantity::VARCHAR) AS shipped_quantity,
        TRY_TO_NUMBER(A.value:returned_quantity::VARCHAR) AS returned_quantity,
        TRY_TO_NUMBER(A.value:cancelled_quantity::VARCHAR) AS cancelled_quantity,
        TRY_TO_DOUBLE(REPLACE(A.value:selling_price::VARCHAR, ',', '')) AS selling_price,
        TRY_TO_DOUBLE(REPLACE(A.value:mrp::VARCHAR, ',', '')) AS suborder_mrp,
        IFNULL(TRY_TO_DOUBLE(A.value:tax::VARCHAR), 0) AS Tax,
        A.value:category::VARCHAR AS category,
        TRY_TO_DOUBLE(o.total_discount::VARCHAR) AS total_discount,
        CASE WHEN fo.order_id = o.order_id THEN 'New' ELSE 'Repeat' END AS new_customer_flag,
        CASE WHEN DATE_TRUNC('month', TRY_TO_DATE(LEFT(fo.order_date::VARCHAR, 10)))
                = DATE_TRUNC('month', TRY_TO_DATE(LEFT(o.order_date::VARCHAR, 10)))
             THEN 'New' ELSE 'Repeat' END AS new_customer_flag_month,
        o.company_name AS Warehouse_Name,
        CASE
            WHEN o.shipping_STATUS IN ('In Transit', 'Shipment Created')
                THEN DATEDIFF(day, TRY_TO_DATE(LEFT(o.ORDER_Date::VARCHAR, 10)), CURRENT_DATE())
            WHEN o.shipping_STATUS IN ('Delivered', 'Delivered To Origin')
                THEN DATEDIFF(day, TRY_TO_DATE(LEFT(o.ORDER_Date::VARCHAR, 10)),
                                   TRY_TO_DATE(LEFT(o.shipping_last_update_date::VARCHAR, 10)))
        END::INT AS Days_in_Shipment,
        o.marketplace AS Channel,
        o.payment_mode,
        o.import_date,
        o.last_update_date,
        o.pickup_pin_code AS pickup_pincode,
        ROW_NUMBER() OVER (PARTITION BY A.value:suborder_id::VARCHAR ORDER BY o.last_update_date DESC) AS rw
    FROM orders o
    LEFT JOIN first_order fo
        ON fo.contact_num = o.contact_num
    , LATERAL FLATTEN(INPUT => o.suborders, OUTER => TRUE) A
),

s AS (
    SELECT l.*,
           CASE WHEN l.returned_quantity > 0
                THEN COALESCE(l.selling_price, l.suborder_mrp) * l.returned_quantity
                     / NULLIF(l.number_of_products_in_combo, 0)
           END AS return_sales,
           CASE WHEN l.cancelled_quantity > 0
                THEN COALESCE(l.selling_price, l.suborder_mrp)
           END AS cancel_sales,
           CASE WHEN l.returned_quantity > 0 THEN 1 ELSE 0 END AS IS_REFUND,
           -1 * COALESCE(
                l.total_discount
                * (CASE WHEN COALESCE(l.selling_price, l.suborder_mrp) = 0 THEN 1
                        ELSE COALESCE(l.selling_price, l.suborder_mrp) END
                   / CASE WHEN SUM(COALESCE(l.selling_price, l.suborder_mrp)) OVER (PARTITION BY l.order_id) = 0 THEN 1
                          ELSE SUM(COALESCE(l.selling_price, l.suborder_mrp)) OVER (PARTITION BY l.order_id) END),
                0) AS discount
    FROM lines l
)

SELECT
    s.pincode,
    UPPER(s.Marketplace) AS SHOP_NAME,
    s.carrier_id,
    UPPER(s.courier) AS courier,
    UPPER(s.customer_name) AS customer_name,
    s.email,
    s.contact_num,
    UPPER(s.MARKETPLACE) AS marketplace,
    s.MARKETPLACE_ID,
    s.ORDER_ID,
    s.suborder_id,
    s.invoice_id,
    s.reference_code,
    s.Marketplace_LineItem_ID,
    TRY_TO_TIMESTAMP(s.manifest_date::VARCHAR) AS manifest_date,
    TRY_TO_TIMESTAMP(s.shipping_last_update_date::VARCHAR) AS shipping_last_update_date,
    CASE WHEN LOWER(s.shipping_status) = 'delivered'
         THEN TRY_TO_TIMESTAMP(s.shipping_last_update_date::VARCHAR) END AS Delivered_Date,
    UPPER(s.shipping_status) AS shipping_status,
    s.awb,
    s.SKU,
    s.master_sku,
    UPPER(s.sku_type) AS sku_type,
    s.PRODUCT_ID,
    UPPER(s.PRODUCTNAME) AS PRODUCTNAME,
    s.CURRENCY,
    s.IS_REFUND,
    UPPER(s.City) AS City,
    UPPER(s.State) AS State,
    UPPER(s.order_status) AS order_Status,
    s.ORDER_Date,
    s.SHIPPING_PRICE,
    s.number_of_products_in_combo,
    s.suborder_quantity,
    s.shipped_quantity,
    s.returned_quantity,
    s.cancelled_quantity,
    s.return_sales,
    s.cancel_sales,
    s.Tax,
    s.suborder_mrp,
    UPPER(s.category) AS category,
    s.discount,
    s.selling_price,
    COALESCE(s.suborder_mrp, 0) * s.suborder_quantity AS mrp_sales,
    CASE WHEN (COALESCE(s.suborder_mrp, 0) * s.suborder_quantity) IS NULL
              OR (COALESCE(s.suborder_mrp, 0) * s.suborder_quantity) < s.selling_price
         THEN s.discount
         ELSE (COALESCE(s.suborder_mrp, 0) * s.suborder_quantity) - s.selling_price
    END AS Discount_MRP,
    s.new_customer_flag,
    s.new_customer_flag_month,
    UPPER(s.Warehouse_Name) AS Warehouse_name,
    s.Days_in_Shipment,
    UPPER(s.Channel) AS Channel,
    UPPER(s.payment_mode) AS Payment_mode,
    s.import_date,
    s.last_update_date,
    s.pickup_pincode,
    pd.picked_up_time,
    id.intransit_time,
    dd.delivered_time,
    NULL::VARCHAR AS mapped_product_name,
    NULL::VARCHAR AS mapped_Category,
    NULL::VARCHAR AS size,
    NULL::VARCHAR AS color,
    NULL::NUMBER  AS mrp,
    NULL::NUMBER  AS cogs,
    NULL::NUMBER  AS sku_tax_rate,
    NULL::VARCHAR AS product_image_url,
    NULL::VARCHAR AS product_type,
    s.SKU AS commonsku
FROM s
LEFT JOIN pick_up_dates pd ON pd.suborder_id = s.suborder_id
LEFT JOIN intransit_dates id ON id.suborder_id = s.suborder_id
LEFT JOIN delivery_dates dd ON dd.suborder_id = s.suborder_id
WHERE s.rw = 1;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from MSR_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            