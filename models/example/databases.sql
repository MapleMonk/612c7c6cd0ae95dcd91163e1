{% set post_hook_sql %}{% raw %}
create or replace table maplemonk.raw_sku_demand_projection_fact_items as
with sku_drr as 
(
      with daily_sales as
      (
        SELECT
          sku,
          date(order_date) AS order_date,
          sum(units_sold) AS daily_units_sold 
        FROM hyuman-wh.maplemonk.hyuman_drr_sales_consolidated_intermediate
        WHERE
          order_date >= date_sub(current_date()-1,interval 28 DAY)
          AND order_date < current_date() - 1
        GROUP BY
          1,
          2
      ), sku_averages AS (
        SELECT
          sku,
          round(
            SAFE_DIVIDE(
              sum(daily_units_sold),
              count(DISTINCT CASE WHEN daily_units_sold <> 0 THEN order_date END)
            ) / 2,
            2
          ) AS average
        FROM daily_sales
        GROUP BY
          1
      ), dynamic_drr AS (
        SELECT
          ds.sku,
          sa.average,
          round(
            SAFE_DIVIDE(
              sum(
                CASE
                  WHEN ds.order_date >= date_sub(current_date()-1,interval 7 DAY)
                  AND ds.order_date < current_date()-1
                  AND ds.daily_units_sold >= sa.average
                  THEN ds.daily_units_sold
                  ELSE 0
                END
              ),
              count(
                DISTINCT CASE
                  WHEN ds.order_date >= date_sub(current_date()-1,interval 7 DAY)
                  AND ds.order_date < current_date()-1
                  AND ds.daily_units_sold <> 0
                  AND ds.daily_units_sold >= sa.average
                  THEN ds.order_date
                END
              )
            ),
            2
          ) AS drr_7,
          round(
            SAFE_DIVIDE(
              sum(
                CASE
                  WHEN ds.order_date >= date_sub(current_date()-1,interval 14 DAY)
                  AND ds.order_date < current_date()-1
                  AND ds.daily_units_sold >= sa.average
                  THEN ds.daily_units_sold
                  ELSE 0
                END
              ),
              count(
                DISTINCT CASE
                  WHEN ds.order_date >= date_sub(current_date()-1,interval 14 DAY)
                  AND ds.order_date < current_date()-1
                  AND ds.daily_units_sold <> 0
                  AND ds.daily_units_sold >= sa.average
                  THEN ds.order_date
                END
              )
            ),
            2
          ) AS drr_14,
          round(
            SAFE_DIVIDE(
              sum(
                CASE
                  WHEN ds.order_date >= date_sub(current_date()-1,interval 28 DAY)
                  AND ds.order_date < current_date()-1
                  AND ds.daily_units_sold >= sa.average
                  THEN ds.daily_units_sold
                  ELSE 0
                END
              ),
              count(
                DISTINCT CASE
                  WHEN ds.order_date >= date_sub(current_date()-1,interval 28 DAY)
                  AND ds.order_date < current_date()-1
                  AND ds.daily_units_sold <> 0
                  AND ds.daily_units_sold >= sa.average
                  THEN ds.order_date
                END
              )
            ),
            2
          ) AS drr_28
        FROM daily_sales AS ds
        JOIN sku_averages AS sa
          ON ds.sku = sa.sku
        GROUP BY
          1,
          2
      )
      SELECT
        sku,
        average,
        coalesce(drr_7, 0) AS drr_7,
        coalesce(drr_14, 0) AS drr_14,
        coalesce(drr_28, 0) AS drr_28,
        greatest(coalesce(drr_7, 0), coalesce(drr_14, 0), coalesce(drr_28, 0)) AS max_drr,
        (
          coalesce(drr_7, 0) * 0.3 + coalesce(drr_14, 0) * 0.3 + coalesce(drr_28, 0) * 0.4
        ) AS weighted_avg_drr,
        CASE
          WHEN coalesce(drr_7, 0) = 0 OR coalesce(drr_14, 0) = 0
          THEN greatest(coalesce(drr_7, 0), coalesce(drr_14, 0), coalesce(drr_28, 0))
          ELSE (
            coalesce(drr_7, 0) * 0.3 + coalesce(drr_14, 0) * 0.3 + coalesce(drr_28, 0) * 0.4
          )
        END AS final_drr
      FROM dynamic_drr

),

offline_drr as (
  select upper(sku) as sku,
       sum(ifnull(quantity,0)) as quantity,
       round(sum(ifnull(quantity,0))/60,2) as offline_drr
  from maplemonk.hyuman_sales_consolidated
  where order_date is not null 
  and (upper(order_status) not in ('RETURNED','CANCELLED','RETURN REQUESTED','UNDELIVERED') or order_status is null)
  and (upper(oms_order_status) not in ('CANCELLED','RETURN ON THE WAY','RETURN IN PROCESSING','RETURN DELIVERED','QUARANTINED') or oms_order_status is null)
  and (upper(shipping_status) not in ('CANCELLED','RETURN_EXPECTED','RETURNED','RETURN_ACKNOWLEDGED','REFUNDED') or shipping_status is null)
  and data_source = 'UNIWARE B2B'
  and date(order_date) >= date_sub(date(current_date()), interval 59 day)
      and date(order_date) < current_date()
  group by 1
),

combined_sku_drr as (
  select
    coalesce(upper(s.sku), upper(o.sku)) as sku,
    ifnull(s.final_drr, 0) as online_drr,
    ifnull(o.offline_drr, 0) as offline_drr,
    (ifnull(s.final_drr, 0) + ifnull(o.offline_drr, 0)) as total_sku_drr
  from sku_drr s
  full outer join offline_drr o
    on upper(s.sku) = upper(o.sku)
),

latest_raw_sku_inventory as(
select upper(skuCode) as raw_sku,
       ifnull(cast(inventory as int64),0) as raw_inventory,
from maplemonk.unicommerce_get_inventory_snapshot
where facility = 'myhyuman' and upper(skuCode) like 'RAW%'
qualify row_number() over (partition by facility,skuCode order by DATETIME(TIMESTAMP(timestamp), 'Asia/Kolkata') desc) = 1
),

sku_child_mapping as (
select trim(upper(sku_code)) as sku_code,
       trim(upper(raw_sku)) as raw_sku,
       trim(upper(raw_sku_name)) as raw_sku_name,
       cast(Raw_SKU_Quantity as int64) as raw_sku_qty
from `MapleMonk.GS_Child_SKU_to_raw_material`
qualify row_number() over (partition by trim(upper(sku_code)),trim(upper(raw_sku)) order by 1 desc)=1
),

in_transit_by_wh as(
  select trim(upper(c.raw_SKU)) as raw_sku,
         sum(cast(trim(stock_in_transit) as int64) * c.raw_sku_qty) as pending_quantity
  from `MapleMonk.GS_In_Transit_WH__Summary_` wh
  left join sku_child_mapping c
    on trim(upper(c.sku_code)) = upper(wh.sku)
  group by 1
),

in_transit_raw as (
  select upper(trim(sku)) as raw_sku,
         cast(trim(stock_in_transit) as int64) as in_transit_stock
  from `MapleMonk.GS_In_Transit_by_Vendor_Hyuman`
  qualify row_number() over (partition by upper(trim(sku)) order by 1 desc)=1
),

latest_inventory as (
select *
from maplemonk.unicommerce_get_inventory_snapshot
where upper(facility) not in ('HYUMAN_HYD','HYUMAN_BLR','HYUMAN_MUM','HYUMAN_GGN','HYUMAN_HYD')
qualify row_number() over (partition by facility,skuCode order by DATETIME(TIMESTAMP(timestamp), 'Asia/Kolkata') desc) = 1
),

child_inv as (
  select c.raw_sku,
         sum(ifnull(cast(inventory as int64),0) * c.raw_sku_qty) as current_inventory,
	from latest_inventory   i
  left join sku_child_mapping c
    on trim(upper(c.sku_code)) = upper(i.skucode)
  group by c.raw_sku
),

child_drr as (
select c.raw_sku_name,
         c.raw_sku,
         round(sum(c.raw_sku_qty * round(d.total_sku_drr,2)),2) as child_drr
  from combined_sku_drr d
  left join sku_child_mapping c
    on trim(upper(c.sku_code)) = upper(d.sku)
  group by 1,2
)

select cast(null as date) as date, split(c.raw_sku,'RAW')[offset(1)] as raw_sku,
       c.raw_sku_name,
       c.child_drr as raw_sku_drr,
       (i.current_inventory + ifnull(ri.raw_inventory,0)) + ifnull(iw.pending_quantity,0) as current_inventory,
       i.current_inventory as parent_sku_raw_inventory,
       ri.raw_inventory,
       cast(round(safe_divide(((i.current_inventory + ifnull(ri.raw_inventory,0)) ) ,child_drr)) as int64) as current_doh,
       0 as time_to_t1,
       iw.pending_quantity as in_transit_warehouse,
       it.in_transit_stock as in_transit_vendor,
       ifnull(cast(round(safe_divide(((i.current_inventory + ifnull(ri.raw_inventory,0)) ) ,child_drr)) as int64),0) + ifnull(safe_divide(it.in_transit_stock,child_drr),0) as t1_doc,
       cast(l.lead_time as int64) as time_to_t2,
       case when (ifnull(cast(round(safe_divide(((i.current_inventory + ifnull(ri.raw_inventory,0)) ) ,child_drr)) as int64),0) + ifnull(safe_divide(it.in_transit_stock,child_drr),0)
                 - cast(l.lead_time as int64)) > 0
            then (ifnull(cast(round(safe_divide(((i.current_inventory + ifnull(ri.raw_inventory,0)) ) ,child_drr)) as int64),0) + ifnull(safe_divide(it.in_transit_stock,child_drr),0)
                 - cast(l.lead_time as int64))
            else 0
       end as t2_doc
       
from child_drr c
left join child_inv i
  on upper(i.raw_sku) = upper(c.raw_sku)
left join latest_raw_sku_inventory ri
  on upper(ri.raw_sku) = upper(c.raw_sku)
left join in_transit_raw it
  on upper(it.raw_sku) = upper(c.raw_sku)
left join in_transit_by_wh iw
  on upper(iw.raw_sku) = upper(c.raw_sku)
left join maplemonk.gs_raw_material_lead_time l
  on upper(trim(l.raw_sku)) = upper(c.raw_sku)

;

CREATE OR REPLACE TABLE `maplemonk.hyuman_raw_sku_channel_drr_trend`
PARTITION BY date
CLUSTER BY channel, raw_sku AS

WITH
date_spine AS (
  SELECT report_date
  FROM UNNEST(
    GENERATE_DATE_ARRAY(DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY), CURRENT_DATE())
  ) AS report_date
),

daily_sales_base AS (
  SELECT
    Case when upper(marketplace) like '%MYNTRA%' then 'MYNTRA'
     when upper(marketplace) like '%MEESHO%' then 'MEESHO'
     when upper(marketplace) like '%SMYTTEN%' then 'SMYTTEN'
     when upper(marketplace) like '%FIRSTCRY%' then 'FIRSTCRY'
     when upper(marketplace) like '%FLIPKART%' then 'FLIPKART'
     when upper(marketplace) like '%AMAZON%' then 'AMAZON'
     else upper(marketplace)
    end AS channel,
    TRIM(UPPER(sku)) AS sku,
    DATE(order_date) AS order_date,
    SUM(units_sold) AS daily_units_sold
  FROM `hyuman-wh.maplemonk.hyuman_drr_sales_consolidated_intermediate`
  WHERE DATE(order_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 120 DAY)
    AND DATE(order_date) < DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
  GROUP BY 1, 2, 3
),

rolling_daily_sales AS (
  SELECT
    d.report_date,
    s.channel,
    s.sku,
    s.order_date,
    s.daily_units_sold
  FROM date_spine d
  JOIN daily_sales_base s
    ON s.order_date >= DATE_SUB(DATE_SUB(d.report_date, INTERVAL 1 DAY), INTERVAL 28 DAY)
   AND s.order_date <  DATE_SUB(d.report_date, INTERVAL 1 DAY)
),


sku_averages AS (
  SELECT
    report_date,
    channel,
    sku,
    ROUND(
      SAFE_DIVIDE(
        SUM(daily_units_sold),
        COUNT(DISTINCT CASE WHEN daily_units_sold <> 0 THEN order_date END)
      ) / 2,
      2
    ) AS average
  FROM rolling_daily_sales
  GROUP BY 1, 2, 3
),

dynamic_drr AS (
  SELECT
    ds.report_date,
    ds.channel,
    ds.sku,
    sa.average,
    ROUND(
      SAFE_DIVIDE(
        SUM(
          CASE
            WHEN ds.order_date >= DATE_SUB(DATE_SUB(ds.report_date, INTERVAL 1 DAY), INTERVAL 7 DAY)
             AND ds.order_date <  DATE_SUB(ds.report_date, INTERVAL 1 DAY)
             AND ds.daily_units_sold >= sa.average
            THEN ds.daily_units_sold
            ELSE 0
          END
        ),
        COUNT(
          DISTINCT CASE
            WHEN ds.order_date >= DATE_SUB(DATE_SUB(ds.report_date, INTERVAL 1 DAY), INTERVAL 7 DAY)
             AND ds.order_date <  DATE_SUB(ds.report_date, INTERVAL 1 DAY)
             AND ds.daily_units_sold <> 0
             AND ds.daily_units_sold >= sa.average
            THEN ds.order_date
          END
        )
      ),
      2
    ) AS drr_7,
    ROUND(
      SAFE_DIVIDE(
        SUM(
          CASE
            WHEN ds.order_date >= DATE_SUB(DATE_SUB(ds.report_date, INTERVAL 1 DAY), INTERVAL 14 DAY)
             AND ds.order_date <  DATE_SUB(ds.report_date, INTERVAL 1 DAY)
             AND ds.daily_units_sold >= sa.average
            THEN ds.daily_units_sold
            ELSE 0
          END
        ),
        COUNT(
          DISTINCT CASE
            WHEN ds.order_date >= DATE_SUB(DATE_SUB(ds.report_date, INTERVAL 1 DAY), INTERVAL 14 DAY)
             AND ds.order_date <  DATE_SUB(ds.report_date, INTERVAL 1 DAY)
             AND ds.daily_units_sold <> 0
             AND ds.daily_units_sold >= sa.average
            THEN ds.order_date
          END
        )
      ),
      2
    ) AS drr_14,
    ROUND(
      SAFE_DIVIDE(
        SUM(
          CASE
            WHEN ds.order_date >= DATE_SUB(DATE_SUB(ds.report_date, INTERVAL 1 DAY), INTERVAL 28 DAY)
             AND ds.order_date <  DATE_SUB(ds.report_date, INTERVAL 1 DAY)
             AND ds.daily_units_sold >= sa.average
            THEN ds.daily_units_sold
            ELSE 0
          END
        ),
        COUNT(
          DISTINCT CASE
            WHEN ds.order_date >= DATE_SUB(DATE_SUB(ds.report_date, INTERVAL 1 DAY), INTERVAL 28 DAY)
             AND ds.order_date <  DATE_SUB(ds.report_date, INTERVAL 1 DAY)
             AND ds.daily_units_sold <> 0
             AND ds.daily_units_sold >= sa.average
            THEN ds.order_date
          END
        )
      ),
      2
    ) AS drr_28
  FROM rolling_daily_sales AS ds
  JOIN sku_averages AS sa
    ON ds.report_date = sa.report_date
   AND ds.channel = sa.channel
   AND ds.sku = sa.sku
  GROUP BY 1, 2, 3, 4
),

sku_drr AS (
  SELECT
    report_date,
    channel,
    sku,
    average,
    COALESCE(drr_7, 0) AS drr_7,
    COALESCE(drr_14, 0) AS drr_14,
    COALESCE(drr_28, 0) AS drr_28,
    GREATEST(COALESCE(drr_7, 0), COALESCE(drr_14, 0), COALESCE(drr_28, 0)) AS max_drr,
    (
      COALESCE(drr_7, 0) * 0.3 + COALESCE(drr_14, 0) * 0.3 + COALESCE(drr_28, 0) * 0.4
    ) AS weighted_avg_drr,
    CASE
      WHEN COALESCE(drr_7, 0) = 0 OR COALESCE(drr_14, 0) = 0
      THEN GREATEST(COALESCE(drr_7, 0), COALESCE(drr_14, 0), COALESCE(drr_28, 0))
      ELSE (
        COALESCE(drr_7, 0) * 0.3 + COALESCE(drr_14, 0) * 0.3 + COALESCE(drr_28, 0) * 0.4
      )
    END AS final_drr
  FROM dynamic_drr
),

offline_daily_sales AS (
  SELECT
    TRIM(data_source) AS channel,
    TRIM(UPPER(sku)) AS sku,
    DATE(order_date) AS order_date,
    SUM(IFNULL(quantity, 0)) AS daily_quantity
  FROM `maplemonk.hyuman_sales_consolidated`
  WHERE order_date IS NOT NULL
    AND (UPPER(order_status) NOT IN ('RETURNED', 'CANCELLED', 'RETURN REQUESTED', 'UNDELIVERED') OR order_status IS NULL)
    AND (UPPER(oms_order_status) NOT IN ('CANCELLED', 'RETURN ON THE WAY', 'RETURN IN PROCESSING', 'RETURN DELIVERED', 'QUARANTINED') OR oms_order_status IS NULL)
    AND (UPPER(shipping_status) NOT IN ('CANCELLED', 'RETURN_EXPECTED', 'RETURNED', 'RETURN_ACKNOWLEDGED', 'REFUNDED') OR shipping_status IS NULL)
    AND data_source = 'UNIWARE B2B'
    AND DATE(order_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 150 DAY)
    AND DATE(order_date) < CURRENT_DATE()
  GROUP BY 1, 2, 3
),

offline_drr AS (
  SELECT
    d.report_date,
    o.channel,
    o.sku,
    SUM(o.daily_quantity) AS quantity,
    ROUND(SUM(o.daily_quantity) / 60, 2) AS offline_drr
  FROM date_spine d
  JOIN offline_daily_sales o
    ON o.order_date >= DATE_SUB(d.report_date, INTERVAL 59 DAY)
   AND o.order_date <  d.report_date
  GROUP BY 1, 2, 3
),

combined_sku_drr AS (
  SELECT
    COALESCE(s.report_date, o.report_date) AS report_date,
    COALESCE(s.channel, o.channel) AS channel,
    COALESCE(s.sku, o.sku) AS sku,
    IFNULL(s.final_drr, 0) AS online_drr,
    IFNULL(o.offline_drr, 0) AS offline_drr,
    (IFNULL(s.final_drr, 0) + IFNULL(o.offline_drr, 0)) AS total_sku_drr
  FROM sku_drr s
  FULL OUTER JOIN offline_drr o
    ON s.report_date = o.report_date
   AND UPPER(s.channel) = UPPER(o.channel)
   AND s.sku = o.sku
),

sku_child_mapping AS (
  SELECT
    TRIM(UPPER(sku_code)) AS sku_code,
    TRIM(UPPER(raw_sku)) AS raw_sku,
    TRIM(UPPER(raw_sku_name)) AS raw_sku_name,
    CAST(Raw_SKU_Quantity AS INT64) AS raw_sku_qty
  FROM `MapleMonk.GS_Child_SKU_to_raw_material`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(UPPER(sku_code)), TRIM(UPPER(raw_sku))
    ORDER BY 1 DESC
  ) = 1
)

SELECT
  d.report_date AS date,
  d.channel,
  COALESCE(SPLIT(c.raw_sku, 'RAW')[SAFE_OFFSET(1)], c.raw_sku) AS raw_sku,
  c.raw_sku_name,
  ROUND(SUM(c.raw_sku_qty * ROUND(d.total_sku_drr, 2)), 2) AS raw_sku_drr
FROM combined_sku_drr d
INNER JOIN sku_child_mapping c
  ON c.sku_code = d.sku
GROUP BY 1, 2, 3, 4;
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
            