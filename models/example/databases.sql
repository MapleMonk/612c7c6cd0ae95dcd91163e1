{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE XYXX_DB.MAPLEMONK.xyxx_purchase_order_fact_items AS
SELECT
    po_number,
    po_created_date,
    DATE(po_created_date) AS po_date,
    item_price,
    po_id,
    sku,
    product_description,
    cp_id,
    po_detail_id,
    original_quantity,
    pending_quantity,
    size,
    po_status,
    po_created_warehouse,
    po_created_location_key,
    po_created_warehouse_c_id,
    vendor_name,
    vendor_code,
    expected_delivery_date,
    po_ref_num
FROM (
    SELECT
        CAST(po_number AS BIGINT) AS po_number,
        CAST(po_created_date AS DATETIME) AS po_created_date,
        item_price,
        sku,
        product_description,
        cp_id,
        CAST(po_id AS BIGINT) AS po_id,
        po_detail_id,
        original_quantity,
        pending_quantity,
        SPLIT(
            REPLACE(UPPER(TRIM(parts[ARRAY_SIZE(parts) - 1]::STRING)), '_', ''),
            '/Z'
        )[0]::STRING AS size,
        po_created_warehouse,
        po_created_location_key,
        po_created_warehouse_c_id,
        vendor_name,
        CASE CAST(CAST(po_status_id AS FLOAT) AS BIGINT)
            WHEN 1 THEN 'Open'
            WHEN 2 THEN 'Waiting for Approval'
            WHEN 3 THEN 'Approved'
            WHEN 4 THEN 'Rejected'
            WHEN 5 THEN 'Completed'
            WHEN 6 THEN 'Pending on Supplier'
            WHEN 7 THEN 'cancelled'
            WHEN 8 THEN 'Payment Pending'
            WHEN 9 THEN 'Payment Done'
            WHEN 11 THEN 'Shipped to FF'
            WHEN 12 THEN 'Pending Dispatch on FF'
            WHEN 13 THEN 'Shipped'
            WHEN 14 THEN 'Shipped by FF'
            WHEN 15 THEN 'Received by FF'
            WHEN 16 THEN 'Invoice done by Vendor'
            ELSE 'Unknown Status'
        END AS po_status,
        expected_delivery_date,
        vendor_code,
        po_ref_num,
        ROW_NUMBER() OVER (
            PARTITION BY CAST(po_number AS BIGINT), CAST(po_created_date AS DATETIME), sku
            ORDER BY CAST(po_created_date AS DATETIME) DESC, po_detail_id DESC
        ) AS rw
    FROM (
        SELECT
            t.*,
            po_json:item_price::FLOAT AS item_price,
            po_json:sku::STRING AS sku,
            po_json:product_description::STRING AS product_description,
            po_json:cp_id::STRING AS cp_id,
            po_json:purchase_order_detail_id::STRING AS po_detail_id,
            po_json:original_quantity::FLOAT AS original_quantity,
            po_json:pending_quantity::FLOAT AS pending_quantity,
            ARRAY_REMOVE(
                SPLIT(REPLACE(po_json:sku::STRING, '_', '-'), '-'),
                ''::VARIANT
            ) AS parts
        FROM xyxx_db.MAPLEMONK.easycom_xyxx_purchase_orders t
        LEFT JOIN LATERAL FLATTEN(input => t.po_items, outer => TRUE) po
        , LATERAL (SELECT TRY_PARSE_JSON(po.value::STRING) AS po_json)
    )
)
WHERE rw = 1;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from XYXX_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            