{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE philips_db.maplemonk.BIGBASKET_NEW_SALE_ORDERS_REPORT AS

SELECT
    (_airbyte_data:date_range)::VARCHAR AS date_range,
    (_airbyte_data:source_city_name)::VARCHAR AS source_city_name,
    (_airbyte_data:business_type)::VARCHAR AS business_type,
    (_airbyte_data:brand_slug)::VARCHAR AS brand_slug,
    (_airbyte_data:top_slug)::VARCHAR AS top_slug,
    (_airbyte_data:brand_name)::VARCHAR AS brand_name,
    (_airbyte_data:mid_slug)::VARCHAR AS mid_slug,
    (_airbyte_data:leaf_slug)::VARCHAR AS leaf_slug,
    (_airbyte_data:source_sku_id)::VARCHAR AS source_sku_id,
    (_airbyte_data:sku_description)::VARCHAR AS sku_description,
    (_airbyte_data:sku_weight)::VARCHAR AS sku_weight,
    TRY_TO_DOUBLE(GET(_airbyte_data, 'Total_quantity')::VARCHAR) AS total_quantity,
    TRY_TO_DOUBLE(GET(_airbyte_data, 'Total_mrp')::VARCHAR) AS total_mrp,
    TRY_TO_DOUBLE(GET(_airbyte_data, 'Total_sales')::VARCHAR) AS total_sales,
    (_airbyte_data:date_range_end)::DATE AS date_range_end
FROM (
    SELECT
        _airbyte_data,
        _airbyte_emitted_at,
        _airbyte_ab_id,
        ROW_NUMBER() OVER (
            PARTITION BY
                (_airbyte_data:date_range_end)::DATE,
                (_airbyte_data:date_range)::VARCHAR,
                (_airbyte_data:source_city_name)::VARCHAR,
                (_airbyte_data:business_type)::VARCHAR,
                (_airbyte_data:source_sku_id)::VARCHAR
            ORDER BY _airbyte_emitted_at DESC
        ) AS rn
    FROM PHILIPS_DB.MAPLEMONK._airbyte_raw_PHILIPS_BB_ANALYTICS_MANUFACTURER_SALES_GAMMA
) src
WHERE rn = 1;


CREATE OR REPLACE TABLE philips_db.maplemonk.BIGBASKET_SALES_FACT_ITEMS AS

SELECT
    CAST(date_range_end AS DATE) AS order_date,
    CAST(total_mrp AS DOUBLE) AS total_mrp,
    brand_slug::VARCHAR AS brand,
    sku_weight AS size,
    CAST(total_sales AS DOUBLE) AS total_sales,
    source_sku_id AS product_id,
    UPPER(primarykey) AS commonsku,
    CAST(total_quantity AS DOUBLE) AS quantity,
    UPPER(source_city_name::VARCHAR) AS city,
    NULL AS state,
    COALESCE(b.product_name::VARCHAR, bb.sku_description::VARCHAR) AS product_name,
    b.category AS category,
    b.sub_category AS product_sub_category,
    ROW_NUMBER() OVER (
        PARTITION BY
            CAST(date_range_end AS DATE),
            business_type::VARCHAR,
            source_sku_id::VARCHAR,
            source_city_name::VARCHAR
        ORDER BY CAST(date_range_end AS DATE) DESC
    ) AS rw
FROM philips_db.maplemonk.BIGBASKET_NEW_SALE_ORDERS_REPORT bb

LEFT JOIN (
    SELECT DISTINCT
        "BIGBASKET ID",
        primarykey,
        category,
        sub_category,
        "PRODUCT TITLE" AS product_name
    FROM PHILIPS_DB.MAPLEMONK.PHILIPS_GS_NEW_SKU_MASTER
) b
    ON UPPER(TRIM(bb.source_sku_id)) = UPPER(TRIM(b."BIGBASKET ID"))

LEFT JOIN (
    SELECT *
    FROM PHILIPS_DB.MAPLEMONK.PHILIPS_GS_NEW_SKU_MRP_COGS
    WHERE LOWER(marketplace) = 'big basket'
) c
    ON UPPER(TRIM(b.primarykey)) = UPPER(TRIM(c.sku_code))
    AND CAST(bb.date_range_end AS DATE) BETWEEN c.start_date AND c.end_date

WHERE CAST(date_range_end AS DATE) > (
    SELECT MAX(DATE)
    FROM PHILIPS_DB.MAPLEMONK.QUICK_COMMERCE_HISTORICAL_SALES
)
AND LOWER(COALESCE(b.product_name::VARCHAR, bb.sku_description::VARCHAR)) NOT LIKE '%mixer grinder%'
AND LOWER(COALESCE(b.product_name::VARCHAR, bb.sku_description::VARCHAR)) NOT LIKE '%blender%'
AND LOWER(COALESCE(b.product_name::VARCHAR, bb.sku_description::VARCHAR)) NOT LIKE '%speaker%'
AND LOWER(COALESCE(b.product_name::VARCHAR, bb.sku_description::VARCHAR)) NOT LIKE '%maaza%'
AND LOWER(COALESCE(b.product_name::VARCHAR, bb.sku_description::VARCHAR)) NOT LIKE '%lighting%'

QUALIFY rw = 1

UNION ALL

SELECT
    order_date,
    TRY_TO_DOUBLE(REPLACE(TRIM(mcsi), ',', '')) AS total_mrp,
    NULL AS brand,
    NULL AS size,
    TRY_TO_DOUBLE(REPLACE(TRIM(value), ',', '')) AS total_sales,
    sku_item_id AS product_id,
    UPPER(ctn) AS commonsku,
    TRY_TO_DOUBLE(TRIM(qty)) AS quantity,
    NULL AS city,
    NULL AS state,
    item_description AS product_name,
    bu AS category,
    sag AS product_sub_category,
    ROW_NUMBER() OVER (
        PARTITION BY order_date, sku_item_id
        ORDER BY _airbyte_emitted_at DESC
    ) AS rw
FROM (
    SELECT
        TRY_TO_DATE(
            GET(GET(_airbyte_data, '_ab_additional_properties'), 'Date')::VARCHAR,
            'MM/DD/YYYY'
        ) AS order_date,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'MCSI')::VARCHAR AS mcsi,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'Value')::VARCHAR AS value,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'SKU/Item ID')::VARCHAR AS sku_item_id,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'CTN')::VARCHAR AS ctn,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'Qty')::VARCHAR AS qty,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'Item Description')::VARCHAR AS item_description,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'BU')::VARCHAR AS bu,
        GET(GET(_airbyte_data, '_ab_additional_properties'), 'SAG')::VARCHAR AS sag,
        _airbyte_emitted_at
    FROM PHILIPS_DB.MAPLEMONK._airbyte_raw_PHILIPS_S3_SALES_HISTORICAL_BB
) hist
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

                select * from PHILIPS_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            