{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE snitch_db.maplemonk.innerwear_nu_ru_sales AS WITH innerwear_skus AS ( SELECT DISTINCT UPPER(TRIM(SKU_GROUP)) AS SKU_GROUP FROM snitch_db.maplemonk.horizontal_sales_categories WHERE SKU_GROUP IS NOT NULL AND LOWER(TRIM(CATEGORY)) LIKE \'%innerwear%\' ), items AS ( SELECT CAST(f.ORDER_TIMESTAMP AS DATE) AS ORDER_DATE, \'D2C\' AS CHANNEL, \'+91\' || RIGHT(REGEXP_REPLACE(f.PHONE, \'[^0-9]\', \'\'), 10) AS PHONE_NO, f.COMBINED_ORDER_NAME AS ORDER_ID, COALESCE(f.GROSS_SALES, 0) AS SALES, COALESCE(f.QUANTITY, 0) AS UNITS FROM snitch_db.maplemonk.fact_items_snitch f JOIN innerwear_skus s ON UPPER(TRIM(f.SKU_GROUP)) = s.SKU_GROUP WHERE f.ORDER_TIMESTAMP IS NOT NULL UNION ALL SELECT CAST(o.ORDER_DATE AS DATE), \'Offline\', \'+91\' || RIGHT(REGEXP_REPLACE(o.PHONE, \'[^0-9]\', \'\'), 10), o.ORDER_NAME, COALESCE(o.SELLING_PRICE, 0), COALESCE(o.SUBORDER_QUANTITY, 0) FROM snitch_db.maplemonk.store_fact_items_offline o JOIN innerwear_skus s ON UPPER(TRIM(o.SKU_GROUP)) = s.SKU_GROUP WHERE o.ORDER_DATE IS NOT NULL AND COALESCE(LOWER(TRIM(o.MARKETPLACE_MAPPED)), \'\') NOT LIKE \'%wh%\' ), tagged AS ( SELECT *, IFF( LENGTH(PHONE_NO) = 13 AND PHONE_NO NOT IN ( \'+911234567890\',\'+911234567891\',\'+910123456789\',\'+911111111111\',\'+912727272727\', \'+918888888888\',\'+919999999999\',\'+910000000000\',\'+912424242424\',\'+919909090909\' ), PHONE_NO, NULL ) AS VALID_PHONE FROM items ), classified AS ( SELECT *, MIN(ORDER_DATE) OVER (PARTITION BY VALID_PHONE) AS FIRST_ORDER_DATE FROM tagged ) SELECT ORDER_DATE, DATE_TRUNC(\'month\', ORDER_DATE) AS ORDER_MONTH, CHANNEL, CASE WHEN VALID_PHONE IS NULL THEN \'Unidentified\' WHEN ORDER_DATE = FIRST_ORDER_DATE THEN \'NU\' ELSE \'RU\' END AS USER_TYPE, COUNT(DISTINCT ORDER_ID) AS ORDERS, COUNT(DISTINCT VALID_PHONE) AS CUSTOMERS, SUM(UNITS) AS UNITS, SUM(SALES) AS SALES FROM classified GROUP BY 1, 2, 3, 4;",
                    "transaction": true
                }
            ) }}
            with sample_data as (

                select * from SNITCH_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            