{% set post_hook_sql %}{% raw %}
create or replace table maplemonk.Bananaclub_dod_factitems as

WITH SHOPIFY AS (
    SELECT
        DATE(ORDER_TIMESTAMP) AS Order_Date,
        ROUND(SUM(Total_sales), 2) AS Total_Revenue,
        COUNT(DISTINCT order_name) AS Orders,
        ROUND(SAFE_DIVIDE(SUM(Total_sales), COUNT(DISTINCT order_name)),2) AS AOV
    FROM `MAPLEMONK.bananaclub_SHOPIFY_FACT_ITEMS`
    GROUP BY 1
),

MARKETING AS (
    SELECT
        DATE AS Order_Date,
        ROUND(SUM(SPEND), 2) AS Total_Spend,
        ROUND(SUM(CASE WHEN UPPER(CHANNEL) = 'FACEBOOK' THEN SPEND ELSE 0 END), 2) AS Facebook_Spend,
        ROUND(SUM(CASE WHEN UPPER(CHANNEL) = 'GOOGLE' THEN SPEND ELSE 0 END), 2) AS Google_Spend,
        ROUND(SAFE_DIVIDE(
                SUM(CASE WHEN UPPER(CHANNEL) = 'FACEBOOK' THEN CLICKS ELSE 0 END),
                SUM(CASE WHEN UPPER(CHANNEL) = 'FACEBOOK' THEN IMPRESSIONS ELSE 0 END)
            ) * 100, 2) AS Facebook_CTR,
        ROUND(SAFE_DIVIDE(
                SUM(CASE WHEN UPPER(CHANNEL) = 'GOOGLE' THEN CLICKS ELSE 0 END),
                SUM(CASE WHEN UPPER(CHANNEL) = 'GOOGLE' THEN IMPRESSIONS ELSE 0 END)
            ) * 100, 2) AS Google_CTR
    FROM `MAPLEMONK.BananaClub_MARKETING_CONSOLIDATED`
    WHERE CHANNEL IS NOT NULL
    GROUP BY 1
),

GA4 AS (
    SELECT
        PARSE_DATE('%Y%m%d', CAST(`date` AS STRING)) AS Order_Date,
        SUM(sessions) AS Organic_Sessions,
        ROUND(SUM(bounceRate * 100), 2) AS Bounce_Rate
    FROM `MAPLEMONK.Bananaclub_Ga4_sessions__primary_channel`
    WHERE sessionPrimaryChannelGroup IN ('Organic Search', 'Direct')
    GROUP BY 1
)

SELECT
    COALESCE(S.Order_Date, M.Order_Date, G.Order_Date) AS Order_Date,
    S.Total_Revenue,
    S.Orders,
    S.AOV,
    ROUND(SAFE_DIVIDE(S.Total_Revenue, M.Total_Spend),2) AS ROAS,
    M.Total_Spend,
    M.Facebook_Spend,
    M.Google_Spend,
    M.Facebook_CTR,
    M.Google_CTR,
    G.Organic_Sessions,
    G.Bounce_Rate

FROM SHOPIFY S
FULL OUTER JOIN MARKETING M
    ON date(S.Order_Date) = Date(M.Order_Date)
FULL OUTER JOIN GA4 G
    ON date(COALESCE(S.Order_Date, M.Order_Date)) = DAte(G.Order_Date)

ORDER BY Order_Date DESC;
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
            