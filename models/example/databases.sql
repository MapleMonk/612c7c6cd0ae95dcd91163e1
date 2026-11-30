{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE snitch_db.maplemonk.innerwear_nu_ru_sales AS WITH items AS ( SELECT CAST(ORDER_TIMESTAMP AS DATE) AS ORDER_DATE, \'D2C\' AS CHANNEL, \'+91\' || RIGHT(REGEXP_REPLACE(PHONE, \'[^0-9]\', \'\'), 10) AS PHONE_NO, COMBINED_ORDER_NAME AS ORDER_ID, COALESCE(GROSS_SALES, 0) AS SALES, COALESCE(QUANTITY, 0) AS UNITS FROM snitch_db.maplemonk.fact_items_snitch WHERE ORDER_TIMESTAMP IS NOT NULL AND UPPER(TRIM(SKU_GROUP)) LIKE \'4TRU%\' UNION ALL SELECT CAST(ORDER_DATE AS DATE), \'Offline\', \'+91\' || RIGHT(REGEXP_REPLACE(PHONE, \'[^0-9]\', \'\'), 10), ORDER_NAME, COALESCE(SELLING_PRICE, 0), COALESCE(SUBORDER_QUANTITY, 0) FROM snitch_db.maplemonk.store_fact_items_offline WHERE ORDER_DATE IS NOT NULL AND UPPER(TRIM(SKU_GROUP)) LIKE \'4TRU%\' AND COALESCE(LOWER(TRIM(MARKETPLACE_MAPPED)), \'\') NOT LIKE \'%wh%\' ), tagged AS ( SELECT *, IFF( LENGTH(PHONE_NO) = 13 AND PHONE_NO NOT IN ( \'+911234567890\',\'+911234567891\',\'+910123456789\',\'+911111111111\',\'+912727272727\', \'+918888888888\',\'+919999999999\',\'+910000000000\',\'+912424242424\',\'+919909090909\' ), PHONE_NO, NULL ) AS VALID_PHONE FROM items ), classified AS ( SELECT *, MIN(ORDER_DATE) OVER (PARTITION BY VALID_PHONE) AS FIRST_ORDER_DATE FROM tagged ) SELECT ORDER_DATE, DATE_TRUNC(\'month\', ORDER_DATE) AS ORDER_MONTH, CHANNEL, CASE WHEN VALID_PHONE IS NULL THEN \'Unidentified\' WHEN ORDER_DATE = FIRST_ORDER_DATE THEN \'NU\' ELSE \'RU\' END AS USER_TYPE, COUNT(DISTINCT ORDER_ID) AS ORDERS, COUNT(DISTINCT VALID_PHONE) AS CUSTOMERS, SUM(UNITS) AS UNITS, SUM(SALES) AS SALES FROM classified GROUP BY 1, 2, 3, 4;",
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
            