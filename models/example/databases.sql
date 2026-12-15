{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE `MapleMonk.Zouk_DTC_Net_Sales` AS

WITH DTC_PandL AS (
  SELECT
    Date,
    Final_Marketplace,
    MARKETPLACE,
    CASE WHEN lower(marketplace) like any ('shopify','shopify web') then 'WEBSITE'
        WHEN lower(MARKETPLACE) like any ('shopify android app', 'shopify app') THEN 'ANDROID'
        WHEN Lower(MARKETPLACE) like 'shopify ios app' THEN 'IOS'
    END AS Channel,
    reference_code,
    quantity,
    new_customer_flag,
    customer_id_final,
    SKU,
    Collection,
    PRODUCT_CATEGORY,
    PRODUCT_TYPE,
    SALES,
    Shipping_Type,
    UTM_Source,
    UTM_Campaign,
    Campaign,
    UTM_Medium,
    Journey_Time,
    SUM(IFNULL(BAU_MRP_SALES, 0)) 
    - SUM(IFNULL(return_mrp_sales, 0)) 
    - SUM(IFNULL(BAU_DISCOUNT, 0)) 
    - SUM(IFNULL(TRADE_MARGIN, 0)) 
    + SUM(IFNULL(return_trade_margin, 0)) 
    - SUM(IFNULL(Returns, 0)) 
    - SUM(IFNULL(gst, 0)) 
    + SUM(IFNULL(Return_GST, 0)) AS Net_Revenue,
    sum(ifnull(BAU_MRP_SALES, 0)) 
    - sum(ifnull(return_mrp_sales, 0)) 
    - sum(ifnull(BAU_DISCOUNT, 0)) 
    - sum(ifnull(TRADE_MARGIN, 0)) 
    + sum(ifnull(return_trade_margin, 0)) 
    - sum(ifnull(Returns, 0)) 
    - sum(ifnull(gst, 0)) 
    + sum(ifnull(return_gst, 0)) 
    - sum(ifnull(CHANNEL_MARGIN, 0)) 
    - sum(ifnull(cogs, 0)) 
    + sum(ifnull(return_cogs, 0)) 
    - sum(ifnull(offline_store_cost, 0)) 
    - sum(ifnull(LOGISTICS_COST, 0)) 
    + sum(ifnull(return_logistics_cost,0))
    - sum(ifnull(spend, 0)) 
    - sum(ifnull(other_performance_spend, 0)) 
    + sum(ifnull(brand_spend, 0)) AS CM_2,
    sum(ifnull(brand_spend,0)) AS Brand_Spend,
    sum(ifnull(spend,0)) AS Spend,
    sum(ifnull(other_performance_spend,0)) AS Other_Perf_Spend,
    sum(ifnull(BAU_MRP_SALES,0)) 
    - sum(ifnull(return_mrp_sales,0)) 
    - sum(ifnull(BAU_DISCOUNT,0)) 
    - sum(ifnull(TRADE_MARGIN,0)) 
    + sum(ifnull(return_trade_margin,0)) 
    - sum(ifnull(Returns,0)) 
    - sum(ifnull(gst,0)) 
    + sum(ifnull(Return_GST,0)) 
    - sum(ifnull(cogs,0))
    + sum(ifnull(return_cogs,0)) AS GM,
    sum(ifnull(BAU_MRP_SALES, 0)) 
    - sum(ifnull(return_mrp_sales, 0)) 
    - sum(ifnull(BAU_DISCOUNT, 0)) 
    - sum(ifnull(TRADE_MARGIN, 0)) 
    + sum(ifnull(return_trade_margin, 0)) 
    - sum(ifnull(Returns, 0)) 
    - sum(ifnull(gst, 0)) 
    + sum(ifnull(return_gst, 0)) 
    - sum(ifnull(CHANNEL_MARGIN, 0)) 
    - sum(ifnull(cogs, 0)) 
    + sum(ifnull(return_cogs, 0)) 
    - sum(ifnull(offline_store_cost, 0)) 
    - sum(ifnull(LOGISTICS_COST, 0))
    + sum(ifnull(return_logistics_cost,0)) AS NM


  FROM `MapleMonk.zouk_pandl_DTC`
  GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19
),

Sales AS (
  SELECT *
  FROM (
    SELECT *,
           ROW_NUMBER() OVER (
             PARTITION BY Order_Date, reference_code, SKU
           ) AS rn
    FROM `MapleMonk.zouk_sales_consolidated`
  )
  WHERE rn = 1
)
,Combined AS (
  SELECT
    COALESCE(p.Date, s.Order_Date) AS Date,
    p.SKU,
    p.Final_Marketplace,
    p.Marketplace,
    p.Channel,
    p.reference_code,
    p.customer_id_final,
    p.quantity,
    p.new_customer_flag,
    p.UTM_Source,
    CASE when lower(p.utm_source) like any ('%bitespeed%','%kwik%','%nector%','%judgeme%','%moengage%') then 'Owned' ELSE 'Unowned' END AS Source,
    p.UTM_Campaign,
    p.Campaign,
    p.UTM_Medium,
    p.Journey_Time,
    p.Collection,
    p.Product_Category,
    p.Product_Type,
    fsm.Name as Product_Name,
    s.Payment_Mode,
    s.discount_codes,
    p.Shipping_Type,
    p.Sales,
    p.Net_Revenue,
    p.CM_2,
    p.GM,
    p.NM,
    p.Brand_Spend,
    p.Spend,
    p.Other_Perf_Spend,
    ss.Sessions AS Web_Daily_Session,
    a4.Session AS App_Daily_Session,
    a5.Total_Users,
    ROW_NUMBER() OVER (
        PARTITION BY COALESCE(p.Date, s.Order_Date),p.Channel 
        ORDER BY p.reference_code, p.SKU
    ) AS Daily_Global_Rank
   
  FROM DTC_PandL p
  LEFT JOIN Sales s
    ON p.Date = s.Order_Date
   AND p.reference_code = s.reference_code
   AND p.SKU = s.SKU
  LEFT JOIN (
  SELECT *
  FROM `MapleMonk.FINAL_SKU_MASTER`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY LOWER(commonsku_master) ORDER BY 1) = 1
) fsm
  ON LOWER(p.sku) = LOWER(fsm.commonsku)
LEFT JOIN (Select SAFE.PARSE_DATE('%Y-%m-%d',Date) AS Date, 'WEBSITE' AS Final_Marketplace,
            SAFE_CAST(Sessions AS FLOAT64) AS Sessions 

  FROM `MapleMonk.Zouk_Daily_Sessions`) ss
  ON p.Date = ss.Date
  AND lower(p.Channel) = lower(ss.Final_Marketplace)
LEFT JOIN (
      SELECT
        SAFE.PARSE_DATE('%Y-%m-%d',Date) AS Date,
        UPPER(Channel) AS Channel, SAFE_CAST(REPLACE(Value,',','') AS FLOAT64) AS Session    
      FROM `MapleMonk.Zouk_d2c_App_Session` ) a4
  ON p.Date = a4.Date
 AND LOWER(p.Channel) = LOWER(a4.Channel)
LEFT JOIN (
      SELECT
        SAFE.PARSE_DATE('%Y-%m-%d',Date) AS Date,
        UPPER(Channel) AS Channel, SAFE_CAST(REPLACE(Value,',','') AS FLOAT64) AS Total_Users    
      FROM `MapleMonk.Zouk_D2C_Total_Users` ) a5
  ON p.Date = a5.Date
 AND LOWER(p.Channel) = LOWER(a5.Channel)
)

select c.*, IF(Daily_Global_Rank = 1, IFNULL(Web_Daily_Session,0), 0) AS Web_Sessions,
            IF(Daily_Global_Rank = 1, IFNULL(App_Daily_Session,0), 0) AS App_Sessions,
            IF(Daily_Global_Rank = 1, IFNULL(c.Total_Users,0), 0) AS Online_Store_Visitors
 from Combined c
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
            