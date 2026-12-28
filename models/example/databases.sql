{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE XYXX_DB.MAPLEMONK.XYXX_inventory_fact_items AS

WITH
daily_sku_sales AS (
  SELECT
    order_date::DATE AS date_day,
    UPPER(commonsku) AS sku,
    SUM(quantity) AS daily_quantity
  FROM XYXX_DB.MAPLEMONK.XYXX_DB_SALES_CONSOLIDATED s
  WHERE commonsku IS NOT NULL
  GROUP BY 1, 2
),

daily_inventory_snapshot AS (
  SELECT
    DATEADD(hour, 3, TRY_TO_TIMESTAMP(i."Report Generated Date", 'YYYY-MM-DD HH24:MI:SS'))::DATE AS date_day,
    REPLACE(i.sku, '`', '') AS sku,
    SUM(TRY_TO_NUMBER(i."Available Quantity"::VARCHAR)) AS inventory_that_day,
    CASE WHEN IFNULL(SUM(TRY_TO_NUMBER(i."Available Quantity"::VARCHAR)), 0) > 0 THEN 1 ELSE 0 END AS has_inventory,
    CASE WHEN IFNULL(SUM(TRY_TO_NUMBER(i."Available Quantity"::VARCHAR)), 0) < 4 THEN 1 ELSE 0 END AS is_oos
  FROM XYXX_DB.MAPLEMONK.xyxx_easyecom_inventory_snapshot i
  GROUP BY 1, 2
),

all_sku_dates AS (
  SELECT DISTINCT
    c.date_day,
    d.sku
  FROM daily_inventory_snapshot AS d
  CROSS JOIN (
    SELECT date_day
    FROM (
      SELECT DATEADD(day, ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1, DATE '2026-01-01') AS date_day
      FROM TABLE(GENERATOR(ROWCOUNT => 5000))
    )
    WHERE date_day <= CURRENT_DATE()
  ) AS c
),

sales_metrics AS (
  SELECT
    a.date_day,
    a.sku,
    COALESCE(s.daily_quantity, 0) AS daily_quantity,
    COALESCE(i.has_inventory, 0) AS has_inventory_today,
    i.inventory_that_day,
    IFNULL(i.is_oos, 1) AS is_oos_today,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS L7_day_sales,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS L14_day_sales,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS L30_day_sales,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 44 PRECEDING AND CURRENT ROW) AS L45_day_sales,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS inventory_days_7,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS inventory_days_14,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS inventory_days_30,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 44 PRECEDING AND CURRENT ROW) AS inventory_days_45,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS oos_days_7,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS oos_days_14,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS oos_days_30,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.sku ORDER BY a.date_day ROWS BETWEEN 44 PRECEDING AND CURRENT ROW) AS oos_days_45
  FROM all_sku_dates AS a
  LEFT JOIN daily_sku_sales AS s
    ON a.date_day = s.date_day AND a.sku = s.sku
  LEFT JOIN daily_inventory_snapshot AS i
    ON a.date_day = i.date_day AND a.sku = i.sku
)

SELECT
  s.date_day AS data_fetch_date,
  s.sku,
  p.product_name,
  p.category,
  p.size,
  p.color,
  p.product_image_url,
  p.image,
  p.product_type,
  s.daily_quantity,
  s.has_inventory_today,
  s.inventory_that_day AS available_inventory,
  s.L7_day_sales  AS sold_quantity_7_days,
  s.L14_day_sales AS sold_quantity_14_days,
  s.L30_day_sales AS sold_quantity_30_days,
  s.L45_day_sales AS sold_quantity_45_days,
  s.inventory_days_7,
  s.inventory_days_14,
  s.inventory_days_30,
  s.inventory_days_45,
  s.oos_days_7,
  s.oos_days_14,
  s.oos_days_30,
  s.oos_days_45
FROM sales_metrics s
LEFT JOIN (
  SELECT *
  FROM (
    SELECT product_name,
           category,
           size,
           color,
           mrp,
           cost AS cogs,
           tax_rate,
           product_image_url,
           image,
           product_type,
           commonsku,
           ROW_NUMBER() OVER (PARTITION BY commonsku ORDER BY LENGTH(IFNULL(commonsku, '')) DESC) AS rw
    FROM XYXX_DB.MAPLEMONK.XYXX_db_sku_master
  )
  WHERE rw = 1
) p
  ON UPPER(p.commonsku) = UPPER(s.sku);
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from XYXX_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            