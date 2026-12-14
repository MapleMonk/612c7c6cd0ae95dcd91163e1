{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE philips_db.maplemonk.BIGBASKET_NEW_SALE_ORDERS_REPORT AS SELECT (_airbyte_data:date_range)::VARCHAR AS date_range, (_airbyte_data:source_city_name)::VARCHAR AS source_city_name, (_airbyte_data:business_type)::VARCHAR AS business_type, (_airbyte_data:brand_slug)::VARCHAR AS brand_slug, (_airbyte_data:top_slug)::VARCHAR AS top_slug, (_airbyte_data:brand_name)::VARCHAR AS brand_name, (_airbyte_data:mid_slug)::VARCHAR AS mid_slug, (_airbyte_data:leaf_slug)::VARCHAR AS leaf_slug, (_airbyte_data:source_sku_id)::VARCHAR AS source_sku_id, (_airbyte_data:sku_description)::VARCHAR AS sku_description, (_airbyte_data:sku_weight)::VARCHAR AS sku_weight, TRY_TO_DOUBLE(GET(_airbyte_data, \'Total_quantity\')::VARCHAR) AS total_quantity, TRY_TO_DOUBLE(GET(_airbyte_data, \'Total_mrp\')::VARCHAR) AS total_mrp, TRY_TO_DOUBLE(GET(_airbyte_data, \'Total_sales\')::VARCHAR) AS total_sales, (_airbyte_data:date_range_end)::DATE AS date_range_end FROM ( SELECT _airbyte_data, _airbyte_emitted_at, _airbyte_ab_id, ROW_NUMBER() OVER ( PARTITION BY (_airbyte_data:date_range_end)::DATE, (_airbyte_data:date_range)::VARCHAR, (_airbyte_data:source_city_name)::VARCHAR, (_airbyte_data:business_type)::VARCHAR, (_airbyte_data:source_sku_id)::VARCHAR ORDER BY _airbyte_emitted_at DESC ) AS rn select * FROM PHILIPS_DB.MAPLEMONK._airbyte_raw_PHILIPS_BB_ANALYTICS_MANUFACTURER_SALES_GAMMA ) src WHERE rn = 1; CREATE OR REPLACE TABLE philips_db.maplemonk.BIGBASKET_SALES_FACT_ITEMS AS SELECT CAST(date_range_end AS DATE) AS order_date, CAST(total_mrp AS DOUBLE) AS total_mrp, brand_slug::VARCHAR AS brand, sku_weight AS size, CAST(total_sales AS DOUBLE) AS total_sales, source_sku_id AS product_id, upper(primarykey) as commonsku, CAST(total_quantity AS DOUBLE) AS quantity, UPPER(source_city_name::VARCHAR) AS city, null AS state, sku_description::VARCHAR AS product_name, b.category as category, b.sub_category as product_sub_category, ROW_NUMBER() OVER ( PARTITION BY CAST(date_range_end AS DATE), business_type::VARCHAR, source_sku_id::VARCHAR, source_city_name::VARCHAR ORDER BY CAST(date_range_end AS DATE) DESC ) AS rw FROM philips_db.maplemonk.BIGBASKET_NEW_SALE_ORDERS_REPORT bb left join (select distinct \"BIGBASKET ID\", primarykey, category, sub_category, \"PRODUCT TITLE\" product_name from PHILIPS_DB.MAPLEMONK.PHILIPS_GS_NEW_SKU_MASTER) b on upper(trim(bb.source_sku_id)) = upper(trim(b.\"BIGBASKET ID\")) left join (select * from PHILIPS_DB.MAPLEMONK.PHILIPS_GS_NEW_SKU_MRP_COGS where lower(marketplace) = \'big basket\') c on upper(trim(b.primarykey)) = upper(trim(c.sku_code)) AND CAST(bb.date_range_end AS DATE) BETWEEN c.start_date AND c.end_date;",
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
            