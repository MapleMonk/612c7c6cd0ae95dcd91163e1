{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE JLT_DB.MAPLEMONK.JLT_DB_AMAZON_VENDOR_PARTNER_SALES AS

SELECT
    'AMAZON VC' AS MARKETPLACE,
    'AMAZON VC' AS CHANNEL,
    'AMAZON VC' AS SOURCE,
    CONCAT(
        ASIN,
        TO_DATE(STARTDATE),
        ORDEREDUNITS,
        TRY_TO_DOUBLE(ORDEREDREVENUE:amount::STRING),
        TO_DATE(ENDDATE)
    ) AS ORDER_ID,

    CONCAT(
        ASIN,
        TO_DATE(STARTDATE),
        ORDEREDUNITS,
        TRY_TO_DOUBLE(ORDEREDREVENUE:amount::STRING),
        TO_DATE(ENDDATE)
    ) AS REFERENCE_CODE,

    CONCAT(
        ASIN,
        TO_DATE(STARTDATE),
        ORDEREDUNITS,
        TRY_TO_DOUBLE(ORDEREDREVENUE:amount::STRING),
        TO_DATE(ENDDATE)
    ) AS SALEORDERITEMCODE,

    CONCAT(
        ASIN,
        TO_DATE(STARTDATE),
        ORDEREDUNITS,
        TRY_TO_DOUBLE(ORDEREDREVENUE:amount::STRING),
        TO_DATE(ENDDATE)
    ) AS SALES_ORDER_ITEM_ID,

    ASIN::STRING AS ASIN,
    STARTDATE::TIMESTAMP AS STARTTIME,
    ENDDATE::TIMESTAMP AS ENDTIME,
    ORDEREDUNITS::NUMBER AS ORDERED_UNITS,
    TRY_TO_DOUBLE(ORDEREDREVENUE:amount::STRING) AS ORDERED_REVENUE,
    TRY_TO_DOUBLE(SHIPPEDREVENUE:amount::STRING) AS SHIPPED_REVENUE,
    SHIPPEDUNITS::NUMBER AS SHIPPEDUNITS,
    CUSTOMERRETURNS::NUMBER AS CUSTOMERRETURNS,

    TRY_TO_DOUBLE(ORDEREDREVENUE:amount::STRING)
        / NULLIF(ORDEREDUNITS::NUMBER, 0)
        * CUSTOMERRETURNS::NUMBER AS RETURNED_REVENUE,

    NULL AS AMAZON_VC_SKU,
    NULL AS MASTER_SKU,
    NULL AS PRODUCT_NAME,
    NULL AS CATEGORY,
    NULL AS BRAND,
    NULL AS PRODUCT,
    NULL AS PACK_TYPE,
    sm.product_name as mapped_product_name, 
    sm.category as mapped_category,  
    NULL as mapped_sub_category, 
    sm.commonsku, 
    sm.color, 
    sm.size, 
    sm.cost,
    sm.tax_rate,
    (sm.mrp * ORDEREDUNITS::NUMBER) as sku_mrp 

FROM JLT_DB.MAPLEMONK.JLT_Amazon_VC_GET_VENDOR_SALES_REPORT FI
left join (select * from jlt_db.maplemonk.jlt_db_sku_master
           where upper(marketplace) like '%AMAZON%'
           qualify row_number() over (partition by upper(product_id) order by 1 desc) = 1
           ) sm
    on sm.product_id = fi.asin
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

                select * from JLT_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            