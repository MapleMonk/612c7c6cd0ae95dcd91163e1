{% set post_hook_sql %}{% raw %}
create or replace table deebaco_db.MAPLEMONK.deebaco_inventory_fact_items as
WITH 

daily_sku_sales AS (
  SELECT
    CAST(order_date AS DATE) AS date_day,
    upper(Warehouse) as Warehouse,
    upper(product_name_final) as product_name_final,
    SUM(s.quantity) AS daily_quantity 
 FROM deebaco_db.MAPLEMONK.DEEBACO_DB_sales_consolidated s 
  WHERE 
  upper(product_name_final) is not null
         and not(order_status = 'CANCELLED' or FINAL_SHIPPING_STATUS = 'CANCELLED') 
        
        and datediff('day',date(order_date),current_date()) <= 45
  GROUP BY 1,2,3
),



daily_inventory_snapshot AS (
  (SELECT
    DATE(timestamp) date_day,
    upper(name) as product_name,
    upper(replace(facility,'_',' ')) as Warehouse,
    sum(cast(inventory as INT)) as inventory_that_day,
    CASE WHEN ifnull(sum(cast(inventory as INT)),0) > 0 THEN 1 ELSE 0 END AS has_inventory,
    CASE WHEN ifnull(sum(cast(inventory as INT)),0) < 4 THEN 1 ELSE 0 END AS is_oos 
  FROM deebaco_db.MAPLEMONK.deebaco_unicommerce_get_inventory_snapshot i
  GROUP BY 1,2,3
  ORDER BY 1 DESC
  )
 
),



all_sku_dates AS (
SELECT DISTINCT
    c.date_day,
    d.product_name,
    d.warehouse
FROM daily_inventory_snapshot AS d
CROSS JOIN (
    SELECT DATEADD(day, SEQ4(), '2026-10-01'::DATE) AS date_day
    FROM TABLE(GENERATOR(ROWCOUNT => 10000)) 
    WHERE DATEADD(day, SEQ4(), '2026-10-01'::DATE) <= CURRENT_DATE()
) AS c
),



sales_metrics AS ( 
  SELECT
    a.date_day,
    a.product_name,
    a.warehouse,
    COALESCE(s.daily_quantity, 0) AS daily_quantity,
    COALESCE(i.has_inventory, 0) AS has_inventory_today,
    inventory_that_day,
    ifnull(i.is_oos, 1) AS is_oos_today,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS L7_day_sales,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS L14_day_sales,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS L30_day_sales,
    SUM(COALESCE(s.daily_quantity, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 44 PRECEDING AND CURRENT ROW) AS L45_day_sales,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS inventory_days_7,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS inventory_days_14,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS inventory_days_30,
    SUM(COALESCE(i.has_inventory, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 44 PRECEDING AND CURRENT ROW) AS inventory_days_45,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS oos_days_7,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) AS oos_days_14,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 29 PRECEDING AND CURRENT ROW) AS oos_days_30,
    SUM(IFNULL(i.is_oos, 0)) OVER (PARTITION BY a.product_name,a.warehouse ORDER BY a.date_day ROWS BETWEEN 44 PRECEDING AND CURRENT ROW) AS oos_days_45
  FROM all_sku_dates AS a
  LEFT JOIN daily_sku_sales AS s
    ON a.date_day = s.date_day AND a.product_name = s.product_name_final and lower(a.warehouse) = lower(s.warehouse)
  LEFT JOIN daily_inventory_snapshot AS i
    ON a.date_day = i.date_day AND a.product_name = i.product_name and lower(a.warehouse) = lower(i.warehouse)
  order by 1 desc
)



SELECT
  date_day as data_fetch_date,
  warehouse,
  s.product_name,
  NULL as product_category,
  NULL AS image_url,
  s.daily_quantity,    
  s.has_inventory_today,
  s.inventory_that_day as available_inventory,
  L7_day_sales sold_quantity_7_days,
  L14_day_sales sold_quantity_14_days,
  L30_day_sales sold_quantity_30_days,
  L45_day_sales sold_quantity_45_days,
  inventory_days_7,
  inventory_days_14,
  inventory_days_30,
  inventory_days_45,
  oos_days_7,
  oos_days_14,
  oos_days_30,
  oos_days_45



FROM sales_metrics s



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

                select * from DEEBACO_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            