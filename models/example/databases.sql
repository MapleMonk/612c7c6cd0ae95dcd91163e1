{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE DANIEL_KLEIN_DB.MAPLEMONK.DANIEL_KLEIN_DB_amazon_fact_items_intermediate AS

SELECT case when "fulfillment-channel" = 'Merchant' then 'AMAZON' else 'AMAZON FBA' end AS shop_name,
    "amazon-order-id" AS order_id,
    "amazon-order-id" AS order_name,
    NULL AS customer_id,
    NULL AS phone,
    NULL AS tags,
    NULL AS line_item_id,
    sku,
    ASIN AS product_id,
    currency,
    case when "order-status" in ('Shipped - Returned to Seller', 'Shipped - Returning to Seller','Shipped - Rejected by Buyer','Shipped - Damaged') then 1 else 0 end AS is_refund,
    upper("ship-city") AS city,
    upper("ship-state") AS state,
    "ship-postal-code" AS pincode,
    "product-name" AS product_name,
    NULL AS category,
    "order-status" AS order_status,
    "Purchase-datetime-PDT" AS order_timestamp,
    ifnull(TRY_CAST("item-price" AS FLOAT),0) AS line_item_sales,
    ifnull(TRY_CAST("shipping-price" AS FLOAT),0) AS shipping_price,
    ifnull(TRY_CAST(QUANTITY AS FLOAT),0) AS quantity,
    ifnull(TRY_CAST("item-tax" AS FLOAT),0) AS tax,
    div0(ifnull(TRY_CAST("item-tax" AS FLOAT),0),ifnull(TRY_CAST("item-tax" AS FLOAT),0)+ifnull(TRY_CAST("item-price" AS FLOAT),0)) as tax_rate,
    ifnull(TRY_CAST("item-promotion-discount" AS FLOAT),0) AS discount,
    div0(ifnull(TRY_CAST("item-promotion-discount" AS FLOAT),0),(1-tax_rate)) AS discount_before_tax,
    NULL AS gross_sales_after_tax,
    line_item_sales - discount_before_tax AS gross_sales_before_tax,
    NULL AS net_sales_before_tax,
    ifnull(TRY_CAST("item-price" AS FLOAT),0) - ifnull(TRY_CAST("item-promotion-discount" AS FLOAT),0) AS total_sales,
    'Amazon' AS source,
    NULL AS landing_utm_medium,
    NULL AS landing_utm_source,
    NULL AS landing_utm_campaign,
    NULL AS referring_utm_medium,
    NULL AS referring_utm_source,
    NULL AS landing_utm_channel,
    NULL AS referring_utm_channel,
    NULL AS final_utm_channel,
    NULL AS new_customer_flag,
    NULL AS acquisition_channel,
    NULL AS acquisition_product,
    ifnull(TRY_CAST("shipping-tax" AS FLOAT),0) AS shipping_tax,
    ifnull(TRY_CAST("ship-promotion-discount" AS FLOAT),0) AS ship_promotion_discount,
    ifnull(TRY_CAST("gift-wrap-price" AS FLOAT),0) AS gift_wrap_price,
    ifnull(TRY_CAST("gift-wrap-tax" AS FLOAT),0) AS gift_wrap_tax
FROM 
  (SELECT *,
         CONVERT_TIMEZONE('UTC','Asia/Kolkata', "purchase-date":: DATETIME) as "Purchase-datetime-PDT"
  FROM DANIEL_KLEIN_DB.MAPLEMONK.Amazon_DK_GET_FLAT_FILE_ALL_ORDERS_DATA_BY_LAST_UPDATE_GENERAL )X 
  
 ; 

 




CREATE OR REPLACE TABLE DANIEL_KLEIN_DB.MAPLEMONK.DANIEL_KLEIN_DB_amazon_fact_items as 
      select fi.*,
             gs.dk_sku as commonsku,
             gs.product_category,
             gs.product_sub_category,
             gs.mrp,
             gs.catalog_name,
             gs.bucket_1,
             gs.bucket_2
      from DANIEL_KLEIN_DB.MAPLEMONK.DANIEL_KLEIN_DB_amazon_fact_items_intermediate fi
      
       LEFT JOIN (SELECT * FROM DANIEL_KLEIN_DB.MAPLEMONK.Google_Sheet_SKU_MASTER 
                  QUALIFY ROW_NUMBER() OVER (PARTITION BY master_sku ORDER BY master_sku desc) = 1
                 ) gs
    ON TRIM(UPPER(fi.sku)) = TRIM(UPPER(gs.master_sku))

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

                select * from DANIEL_KLEIN_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            