{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE Maplemonk.Hyuman_Myntra_Orders_Fact_Items AS 

  SELECT *  
  FROM 
 
  ( 
    SELECT 
        'MYNTRA PPMP' AS shop_name,
        'MYNTRA PPMP' AS marketplace,
        'MYNTRA PPMP' AS CHANNEL,
        'MYNTRA PPMP' AS SOURCE,
      CAST(order_id_fk AS STRING) AS order_id_fk,
      CAST(seller_order_id AS STRING) AS Order_id,
      CAST(store_order_id AS STRING) AS store_order_id,
      CAST(order_line_id AS INT64) AS order_line_id,
      CAST(order_tracking_number AS STRING) AS order_tracking_number,
      CAST(sku_id AS STRING) AS sku_id,
      CAST(myntra_sku_code AS STRING) AS myntra_sku_code,
      CAST(seller_sku_code AS STRING) AS seller_sku_code,
      CAST(style_id AS INT64) AS style_id,    
      CAST(vendor_article_number AS STRING) AS SKU,
      REGEXP_REPLACE(seller_sku_code, r'([0-9])([a-zA-Z]+)$', r'\1_\2') as commonsku,
      CAST(state AS STRING) AS STATE,
      CAST(city AS STRING) AS CITY,
      CAST(zipcode AS STRING) AS zipcode,
      CAST(warehouse_id AS INT64) AS warehouse_id,
      CAST(seller_warehouse_id AS INT64) AS seller_warehouse_id,
      CAST(courier_code AS STRING) AS courier_code,
      CASE 
      WHEN created_on = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR (created_on, 1, 19))) END AS created_date,

      CASE WHEN packed_on = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(packed_on, 1, 19))) END AS packed_date,
      CASE WHEN inscanned_on = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(inscanned_on, 1, 19))) END AS inscanned_date,
      CASE WHEN shipped_on = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(shipped_on, 1, 19))) END AS shipped_date,
      CASE WHEN delivered_on = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(delivered_on, 1, 19))) END AS delivered_date,
      CASE WHEN cancelled_on = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(cancelled_on, 1, 19))) END AS cancelled_date,
      CASE WHEN rto_creation_date = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(rto_creation_date, 1, 19))) END AS rto_creation_date,
      CASE WHEN return_creation_date = '' THEN NULL ELSE DATE(PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', SUBSTR(return_creation_date, 1, 19))) END AS return_creation_date,
      CAST(total_mrp AS FLOAT64) AS total_mrp,
      CAST(seller_price AS FLOAT64) AS seller_price,
      CAST(final_amount AS FLOAT64) AS selling_price,
      CAST(1 AS INT64) AS QUANTITY,
      CAST(discount AS FLOAT64) AS discount,
      CAST(coupon_discount AS FLOAT64) AS coupon_discount,
      CAST(tax_recovery AS FLOAT64) AS tax_recovery,
      CAST(shipping_charge AS FLOAT64) AS shipping_charge,
      CAST(gift_charge AS FLOAT64) AS gift_charge,
      CAST(NULLIF( REPLACE(TRIM(gt_charges), 'NA', ''), '') AS FLOAT64) AS gt_charges,
      CAST(cancellation_reason AS STRING) AS cancellation_reason,
      CASE 
        WHEN UPPER(ORDER_STATUS) = 'C'  THEN 'DELIVERED'
        WHEN UPPER(ORDER_STATUS) = 'F'  THEN 'CANCELLED'
        WHEN UPPER(ORDER_STATUS) = 'L'  THEN 'LOST'
        WHEN UPPER(ORDER_STATUS) = 'PK' THEN 'PACKED'
        WHEN UPPER(ORDER_STATUS) = 'SH' THEN 'SHIPPED'
        WHEN UPPER(ORDER_STATUS) = 'RTO' THEN 'RTO'
        WHEN UPPER(ORDER_STATUS) = 'WP' THEN 'OTHERS'
      END AS  order_status,
      CAST(order_release_id AS STRING) AS order_release_id,
      ROW_NUMBER() OVER (PARTITION BY order_id_fk, seller_order_id, ordeR_line_id ORDER BY created_on DESC) AS rw

  FROM `MAPLEMONK.Myntra_Hyuman_get_seller_orders_report` sor 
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

                select * from maplemonk.INFORMATION_SCHEMA.TABLES
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            