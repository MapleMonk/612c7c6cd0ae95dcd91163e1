{% set post_hook_sql %}{% raw %}
CREATE TABLE IF NOT EXISTS neon-poetry-482906-j7.Maplemonk.sku_master (
    skucode STRING,
    name STRING,
    category STRING,
    sub_category STRING
);


CREATE OR REPLACE TABLE neon-poetry-482906-j7.Maplemonk.neon_poetry_482906_j7_AMAZON_FACT_ITEMS_INTERMEDIATE AS
SELECT 
    case when fulfillment_channel = 'Amazon' then 'AmazonFBAIN' else 'Custom_Amazon_Seller_Partner_ASP_SG' end AS shop_name,
    cast(amazon_order_id as string) order_id,
    cast(amazon_order_id AS string) order_name,
    NULL AS customer_id,
    NULL AS phone,
    NULL AS tags,
    NULL AS line_item_id,
    cast(Sku as string ) sku,
    ASIN AS product_id,
    cast(Currency as string) Currency,
    CASE 
        WHEN order_status IN ('Shipped - Returned to Seller', 'Shipped - Returning to Seller', 'Shipped - Rejected by Buyer', 'Shipped - Damaged') THEN 1 
        ELSE 0 
    END AS is_refund,
    cast(UPPER(ship_city) as string) AS city,
    cast(UPPER(ship_state) as string) AS state,
    cast(ship_postal_code as string) AS pincode,
    upper(cast(product_name as string)) AS product_name,
    NULL AS category,
    cast(order_status as string )order_status,
    CAST(FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%S%Ez', purchase_date)) AS DATETIME) AS order_timestamp,
    CAST(FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S',
    PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%S%Ez', purchase_date),'Asia/Kolkata')AS DATETIME) AS order_date_ist,
    IFNULL(SAFE_CAST(item_price AS FLOAT64), 0) AS line_item_sales,
    IFNULL(SAFE_CAST(shipping_price AS FLOAT64), 0) AS shipping_price,
    IFNULL(SAFE_CAST(quantity AS FLOAT64), 0) AS quantity,
    IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0) AS tax,
    SAFE_DIVIDE(IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0), IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0) + IFNULL(SAFE_CAST(item_price AS FLOAT64), 0)) AS tax_rate,
    IFNULL(safe_CAST(item_promotion_discount AS FLOAT64), 0) AS discount,
    SAFE_DIVIDE(IFNULL(SAFE_CAST(item_promotion_discount AS FLOAT64), 0),
       (1 - (SAFE_DIVIDE(IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0), IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0) + IFNULL(SAFE_CAST(item_price AS FLOAT64), 0))) )) AS discount_before_tax,
    NULL AS gross_sales_after_tax,
    IFNULL(SAFE_CAST(item_price AS FLOAT64), 0) - (SAFE_DIVIDE(IFNULL(SAFE_CAST(item_promotion_discount AS FLOAT64), 0),
       (1 - (SAFE_DIVIDE(IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0), IFNULL(SAFE_CAST(item_tax AS FLOAT64), 0) + IFNULL(SAFE_CAST(item_price AS FLOAT64), 0))) ))) AS gross_sales_before_tax,
    NULL AS net_sales_before_tax,
    IFNULL(SAFE_CAST(item_price AS FLOAT64), 0) AS total_sales,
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
    IFNULL(SAFE_CAST(shipping_tax AS FLOAT64), 0) AS shipping_tax,
    IFNULL(SAFE_CAST(ship_promotion_discount AS FLOAT64), 0) AS ship_promotion_discount,
    IFNULL(SAFE_CAST(gift_wrap_price AS FLOAT64), 0) AS gift_wrap_price,
    IFNULL(SAFE_CAST(gift_wrap_tax AS FLOAT64), 0) AS gift_wrap_tax,
    cast(null as string) AS Email,
    cast(null as string) AS Name,
    cast(null as string) as Recipient_Name,
    case when coalesce(b2b.payment_method, b2c.payment_method) = 'COD' then 'COD' else 'PREPAID' end as payment_mode
FROM (
 SELECT 
  *, 
   purchase_date AS Purchase_datetime_PDT
FROM 
  neon-poetry-482906-j7.Maplemonk.Custom_Amazon_Seller_Partner_Atovio_Amazon_Seller_Central_GET_FLAT_FILE_ALL_ORDERS_DATA_BY_LAST_UPDATE_GENERAL

) X

left join
(
select distinct ordeR_id,  payment_method from neon-poetry-482906-j7.Maplemonk.atovio_mtr_b2b_sales_fact_items
qualify row_number() over (partition by ordeR_id order by payment_method desc) = 1
) b2b
on cast(x.amazon_order_id as string) = b2b.order_id

left join
(
select distinct ordeR_id,  payment_method from neon-poetry-482906-j7.Maplemonk.atovio_mtr_b2c_sales_fact_items
qualify row_number() over (partition by ordeR_id order by payment_method desc) = 1
) b2c
on cast(x.amazon_order_id as string) = b2c.order_id
;

CREATE OR REPLACE TABLE neon-poetry-482906-j7.Maplemonk.neon_poetry_482906_j7_AMAZON_FACT_ITEMS AS
SELECT 
    fi.*
    ,p.name AS product_name_final
    ,UPPER(cast(p.CATEGORY as string)) AS product_category
    ,p.sub_category product_sub_category
    ,p.style
    ,commonsku
    ,round(total_sales * (gs_tax/100),2) as gs_tax_amount
    ,cast(p.GS_Tax as float64) GS_Tax
    ,cast(mrp.mrp as float64)*fi.quantity mrp_sales
    ,cast(mrp.msp as float64)*fi.quantity msp_sales
    ,cast(mrp.cogs as float64)*fi.quantity total_cogs
    ,cast(mrp.mrp as float64)*fi.quantity - ifnull(total_sales,0) discount_mrp
   
FROM neon-poetry-482906-j7.Maplemonk.neon_poetry_482906_j7_AMAZON_FACT_ITEMS_INTERMEDIATE fi

left join (select * 
                        from (select  
                                      upper(trim(product_title)) as name, 
                                      upper(trim(category)) category, 
                                      upper(trim(sub_category)) sub_category,
                                      upper(trim(style)) style ,
                                      upper(trim(primarykey)) as commonsku,
                                      trim(upper(asin)) as asin,
                                      cast(tax as int64) as GS_Tax,
                                      row_number()over (partition by asin order by length(ifnull(asin,'')) desc) rw 
                              from Maplemonk.Atovio_new_db_sku_master)
                        where rw = 1
                )    p 
  on lower(replace(fi.product_id,' ','')) = lower(p.asin)

  left join (select * from maplemonk.mapping_sku_mrp_cogs qualify row_number() over (partition by sku_code order by 1) = 1) mrp
  on p.commonsku = mrp.sku_code

;


create or replace table maplemonk.atovio_amazon_returns_fact_items as

select r.ASIN,
       return_type,
       order_id,
       tracking_id as awb,
       merchant_SKU,
       p.commonsku,
       coalesce(p.name,r.item_name) as returned_product_name,
       invoice_number,
       case when trim(order_Date) = '' then null else format_date('%Y-%m-%d', parse_date('%d-%b-%Y', trim(order_Date))) end as order_date,
       safe_cast(order_amount as float64) as selling_price,
       return_reason,
       case when trim(return_request_date) = '' then null else format_date('%Y-%m-%d', parse_date('%d-%b-%Y',nullif(trim(return_request_date), ''))) end as return_requested_at,
       return_request_status as return_approval_status,
       cast(return_quantity as int64) as return_quantity,
       safe_cast(refunded_amount as float64) as refunded_amount,
       case when trim(return_delivery_date) = '' then null else format_date('%Y-%m-%d', parse_date('%d-%b-%Y', return_delivery_date)) end as return_delivery_date,
       return_carrier as shipping_courier,
       resolution,
       case when (lower(resolution) like '%exchange%' or lower(resolution) like '%replacement%') then 'exchange' 
       when (lower(return_type) like '%rejected%' or lower(return_type) like '%undelivered%') then 'RTO'
       else 'return' end as return_request_type
      
FROM `MAPLEMONK.AMAZON_GET_FLAT_FILE_RETURNS_DATA_BY_RETURN_DATE` r
left join (select * 
                        from (select  
                                      upper(trim(product_title)) as name, 
                                      upper(trim(category)) category, 
                                      upper(trim(style)) style ,
                                      upper(trim(primarykey)) as commonsku,
                                      trim(upper(asin)) as asin,
                                      row_number()over (partition by asin order by length(ifnull(asin,'')) desc) rw 
                              from neon-poetry-482906-j7.Maplemonk.atovio_New_db_sku_master)
                        where rw = 1
                )    p 
  on lower(replace(r.asin,' ','')) = lower(p.asin)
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

                select * from maplemonk.INFORMATION_SCHEMA.TABLES
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            