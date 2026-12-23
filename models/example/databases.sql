{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE JLT_DB.MAPLEMONK.JLT_SWIGGY_ethnicfashionista_SALES_FACT_ITEMS_INTERMEDIATE AS

SELECT DISTINCT
    CONCAT(Store_id, '-', fi.item_code, Area_name, '-', UPPER(city), '-', variant, '-',
           TRY_TO_DOUBLE(UNITS_SOLD::VARCHAR), GMV, ordered_date) AS order_id,
    product_name,
    TRY_TO_DOUBLE(GMV::VARCHAR) AS selling_price,
    TO_DATE(TRY_TO_TIMESTAMP(ordered_date::VARCHAR)) AS order_date,
    UPPER(fi.city) AS CITY,
    VARIANT,
    TRY_TO_DOUBLE(base_mrp::VARCHAR) * TRY_TO_DOUBLE(UNITS_SOLD::VARCHAR) AS MRP,
    STORE_ID,
    AREA_NAME,
    fi.ITEM_CODE,
    TRY_TO_DOUBLE(UNITS_SOLD::VARCHAR) AS quantity,
    UPPER(fi.L2_category::VARCHAR) AS product_category,
    UPPER(fi.L2_category::VARCHAR) AS product_sub_category
FROM JLT_DB.MAPLEMONK.JLT_Swiggy_ethnicfashionista_sales fi;


CREATE OR REPLACE TABLE JLT_DB.MAPLEMONK.JLT_SWIGGY_ethnicfashionista_SALES_FACT_ITEMS AS
SELECT
    fi.order_id,
    fi.selling_price,
    fi.order_date,
    UPPER(fi.city) AS city,
    NULL AS state_name,
    fi.variant,
    fi.mrp,
    fi.store_id,
    fi.area_name,
    fi.item_code,
    fi.quantity,
    UPPER(fi.product_category::VARCHAR) AS product_category,
    UPPER(fi.product_sub_category::VARCHAR) AS product_sub_category,
    NULL::VARCHAR AS commonsku,
    UPPER(fi.PRODUCT_NAME) AS PRODUCT_NAME
    
FROM JLT_DB.MAPLEMONK.JLT_SWIGGY_ethnicfashionista_SALES_FACT_ITEMS_INTERMEDIATE fi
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
            