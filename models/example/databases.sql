{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE `zouk-wh.MapleMonk.Myntra_Final_Inventory` AS
WITH mapping AS (
    SELECT
        Myntra,
        Category,
        Marketplace_Sku AS WMS_SKU
    FROM Maplemonk.SKU_Mapping
    WHERE Marketplace_Sku IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY Marketplace_Sku ORDER BY Myntra) = 1
),
inv AS (
    SELECT
        SAFE.PARSE_DATE('%d-%m-%Y', REPLACE(TRIM(Date), '/', '-')) AS DATA_FETCH_DATE,
        style_id,
        SUM(SAFE_CAST(inv_units_q1 AS INT64)) AS inv_units_q1
    FROM (
        SELECT DISTINCT Date, style_id, warehouse_name, inward_age_bucket,
                        item_status, po_type, style_status, season_code, inv_units_q1
        FROM MapleMonk.ZOUK_MYNTRA_INVENTORY
    )
    GROUP BY 1, 2
)
SELECT * FROM (

    SELECT
        i.DATA_FETCH_DATE,
        CAST(i.style_id AS STRING)     AS Style_Id,
        CAST(m.Myntra AS STRING)       AS Myntra,
        CAST(m.WMS_SKU AS STRING)      AS COMMONSKU,
        (SELECT ANY_VALUE(NAME) FROM Maplemonk.FINAL_SKU_MASTER WHERE COMMONSKU = m.WMS_SKU) AS COMMONSKU_NAME,
        CAST(m.Category AS STRING)     AS Category,
        CAST(i.inv_units_q1 AS INT64)  AS inv_units_q1,
        CAST(SUM(COALESCE(s.Quantity, 0)) AS INT64)        AS SOLD_QTY_30D,
        CAST(SUM(COALESCE(s.SELLING_PRICE, 0)) AS FLOAT64) AS REVENUE_30D,
        CAST(NULL AS DATE)             AS Order_Date,
        CAST(NULL AS INT64)            AS Quantity,
        CAST(NULL AS FLOAT64)          AS SELLING_PRICE,
        CAST('INVENTORY' AS STRING)    AS RECORD_TYPE
    FROM inv AS i
    LEFT JOIN mapping AS m
        ON i.style_id = m.Myntra
    LEFT JOIN MapleMonk.zouk_Secondary_sales_consolidated AS s
        ON s.CommonSKU = m.WMS_SKU
       AND s.Marketplace LIKE 'MYNTRA%'
       AND DATE_DIFF(i.DATA_FETCH_DATE, s.Order_Date, DAY) BETWEEN 1 AND 30
    WHERE i.DATA_FETCH_DATE IS NOT NULL
    GROUP BY
        i.DATA_FETCH_DATE, i.style_id, m.Myntra, m.WMS_SKU, m.Category, i.inv_units_q1

    UNION ALL

    SELECT
        CAST(NULL AS DATE)             AS DATA_FETCH_DATE,
        CAST(NULL AS STRING)           AS Style_Id,
        CAST(NULL AS STRING)           AS Myntra,
        CAST(m.WMS_SKU AS STRING)      AS COMMONSKU,
        (SELECT ANY_VALUE(NAME) FROM Maplemonk.FINAL_SKU_MASTER WHERE COMMONSKU = m.WMS_SKU) AS COMMONSKU_NAME,
        CAST(NULL AS STRING)           AS Category,
        CAST(NULL AS INT64)            AS inv_units_q1,
        CAST(NULL AS INT64)            AS SOLD_QTY_30D,
        CAST(NULL AS FLOAT64)          AS REVENUE_30D,
        s.Order_Date                   AS Order_Date,
        CAST(s.Quantity AS INT64)      AS Quantity,
        CAST(s.SELLING_PRICE AS FLOAT64) AS SELLING_PRICE,
        CAST('SALES' AS STRING)        AS RECORD_TYPE
    FROM MapleMonk.zouk_Secondary_sales_consolidated AS s
    LEFT JOIN mapping AS m
        ON s.CommonSKU = m.WMS_SKU
    WHERE s.Marketplace LIKE 'MYNTRA%'

)
ORDER BY DATA_FETCH_DATE DESC, Order_Date DESC;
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
            