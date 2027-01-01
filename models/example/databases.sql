{% set post_hook_sql %}{% raw %}
delete FROM datalake_db.beardo._airbyte_raw_facebook_beardo_customhourly_metrics_by_date
WHERE _airbyte_data:date_start::STRING::DATE < CONVERT_TIMEZONE('Asia/Kolkata', CURRENT_TIMESTAMP())::DATE - 2
;

delete FROM datalake_db.beardo._airbyte_raw_facebook_beardo_customhourly_metrics_by_date
WHERE _airbyte_data:date_start::STRING::DATE < CONVERT_TIMEZONE('Asia/Kolkata', CURRENT_TIMESTAMP())::DATE - 2
;

CREATE OR REPLACE TABLE prd_db.beardo.Custom_Facebook_Marketing_Beardo_hourly_customcampaigns_data_hourly_refresh AS
SELECT
    _airbyte_data:account_id::STRING AS account_id,
    _airbyte_data:account_name::STRING AS account_name,
    
    TRY_CAST(_airbyte_data:date_start::STRING AS DATE) AS date_start,
    TRY_CAST(_airbyte_data:date_stop::STRING AS DATE) AS date_stop,
    _airbyte_data:hourly_stats_aggregated_by_advertiser_time_zone::STRING AS hour,
    
    TRY_CAST(_airbyte_data:reach::STRING AS FLOAT) AS reach,
    TRY_CAST(_airbyte_data:spend::STRING AS FLOAT) AS spend,
    TRY_CAST(_airbyte_data:clicks::STRING AS INTEGER) AS clicks,
    TRY_CAST(_airbyte_data:impressions::STRING AS INTEGER) AS impressions,
    TRY_CAST(_airbyte_data:frequency::STRING AS FLOAT) AS frequency,
    TRY_CAST(_airbyte_data:inline_link_clicks::STRING AS INTEGER) AS inline_link_clicks,
    
    _airbyte_data:conversions AS conversions,
    _airbyte_data:conversion_values AS conversion_values,
FROM (
    SELECT 
        *,
        ROW_NUMBER() OVER (
            PARTITION BY 
                _airbyte_data:ad_id::STRING,
                TRY_CAST(_airbyte_data:date_start::STRING AS DATE),
                _airbyte_data:hourly_stats_aggregated_by_advertiser_time_zone::STRING
            ORDER BY _airbyte_emitted_at DESC
        ) AS rw 
    FROM datalake_db.beardo._airbyte_raw_facebook_beardo_customhourly_metrics_by_date
) 
WHERE rw = 1;


CREATE OR REPLACE TABLE prd_db.beardo.dwh_FACEBOOK_CONSOLIDATED_hourly_refresh AS
select Account_Name
		,Account_ID
		,Fb.date_start::date Date 
        ,Fb.hour
        ,sum(ifnull(inline_link_clicks,0)) Link_Clicks
        ,SUM(CLICKS) Clicks
		,SUM(SPEND) Spend
		,SUM(IMPRESSIONS) Impressions
        ,'Facebook' Channel
        ,'Facebook India'  Account 
from prd_db.beardo.Custom_Facebook_Marketing_Beardo_hourly_customcampaigns_data_hourly_refresh FB 
		group by Account_Name, Account_ID, Fb.date_start, fb.hour
;


create or replace table prd_db.beardo.dwh_FACEBOOK_CONSOLIDATED_hourly_summary as
(
    select * from prd_db.beardo.dwh_FACEBOOK_CONSOLIDATED_daily_refresh
    where date < current_date
)
union all
(
select * from prd_db.beardo.dwh_FACEBOOK_CONSOLIDATED_hourly_refresh
where date >= current_date
)
;



create or replace table prd_db.beardo.beardo_shopify_hourly_funnel_data as
(
    select 
        try_to_date(day, 'YYYY-MM-DD') as report_day,
        "Hour (IST)" as hour_ist,
        try_to_timestamp_ntz(day || ' ' || split_part("Hour (IST)", '-', 1), 'YYYY-MM-DD HH24:MI') as hour_start_ist,
        dateadd('hour', 1, try_to_timestamp_ntz(day || ' ' || split_part("Hour (IST)", '-', 1), 'YYYY-MM-DD HH24:MI')) as hour_end_ist,
        try_to_number(orders) as orders,
        try_to_number(sessions) as sessions,
        try_to_double(replace("Net sales", ' INR', '')) as net_sales,
        coalesce(
            try_to_double(replace(aov, ' INR', '')),
            round(div0(try_to_double(replace("Net sales", ' INR', '')), try_to_number(orders)), 2)
        ) as aov,
        div0(try_to_double(replace("Added to cart rate", '%', '')), 100) as atc_pct 
    from datalake_db.beardo.hourly_funnel_data_read_html_table_from_mail 
    qualify row_number() over (partition by day, "Hour (IST)" order by _airbyte_emitted_at desc, _airbyte_normalized_at desc) = 1
)

union all

(
    select 
        try_to_date(day, 'YYYY-MM-DD') as report_day,
        "Hour (IST)" as hour_ist,
        try_to_timestamp_ntz(day || ' ' || split_part("Hour (IST)", '-', 1), 'YYYY-MM-DD HH24:MI') as hour_start_ist,
        dateadd('hour', 1, try_to_timestamp_ntz(day || ' ' || split_part("Hour (IST)", '-', 1), 'YYYY-MM-DD HH24:MI')) as hour_end_ist,
        try_to_number(orders) as orders,
        try_to_number(sessions) as sessions,
        try_to_double(replace("Net sales", ' INR', '')) as net_sales,
        coalesce(
            try_to_double(replace(aov, ' INR', '')),
            round(div0(try_to_double(replace("Net sales", ' INR', '')), try_to_number(orders)), 2)
        ) as aov,
        div0(try_to_double(replace("Added to cart rate", '%', '')), 100) as atc_pct
    from datalake_db.beardo.funnel_test_read_html_table_from_mail
    where try_to_date(day, 'YYYY-MM-DD') < '2026-12-22'
    qualify row_number() over (partition by day, "Hour (IST)" order by _airbyte_emitted_at desc, _airbyte_normalized_at desc) = 1
);


create or replace table prd_db.beardo.beardo_shopify_hourly_spends_and_sales_summary as
with meta_spends as
(
    select date,
           LPAD(TRY_TO_NUMBER(TRIM(SPLIT_PART(hour, ':', 1)))::VARCHAR, 2, '0') || ':00-' || 
    LPAD(((TRY_TO_NUMBER(TRIM(SPLIT_PART(hour, ':', 1))) + 1) % 24)::VARCHAR, 2, '0') || ':00' AS hour_ist,
           sum(impressions) as impressions,
           sum(clicks) as clicks,
           sum(link_clicks) as link_clicks,
           sum(spend) as spend
           
    from prd_db.beardo.dwh_FACEBOOK_CONSOLIDATED_hourly_summary 
    group by 1,2
),
shopify_data as
(
    select report_day,
           hour_ist,
           orders,
           sessions,
           net_sales,
           aov,
           orders * aov as gmv,
           cast(round(sessions * atc_pct) as int) as atc,
           atc_pct
    from prd_db.beardo.beardo_shopify_hourly_funnel_data
)

select coalesce(m.date,s.report_day) as date,
       coalesce(m.hour_ist,s.hour_ist) as hour_ist,
       m.impressions,
       m.clicks,
       m.link_clicks,
       m.spend,
       s.orders,
       s.sessions,
       s.aov,
       s.gmv,
       s.net_sales,
       s.atc,
       s.atc_pct
from meta_spends m
full outer join shopify_data s
    on m.date = s.report_day and m.hour_ist = s.hour_ist
;

CREATE OR REPLACE TABLE beardo.dwh_cohort_analysis_beardo AS

WITH customer_base AS (
    SELECT
        customer_id_final,
        DATE_TRUNC('MONTH', COALESCE(acquisition_date, MIN(order_date) OVER (PARTITION BY customer_id_final)))::DATE AS order_month,
        DATE_TRUNC('MONTH', order_date)::DATE AS date1,
        MAX(email) OVER (PARTITION BY customer_id_final) AS email,
        MAX(phone) OVER (PARTITION BY customer_id_final) AS phone,
        selling_price
    FROM prd_db.beardo.dwh_sales_consolidated
    WHERE customer_id_final IS NOT NULL
      AND order_date IS NOT NULL
      AND order_status NOT IN ('CANCELLED')
),

monthly_customer_sales AS (
    SELECT
        date1,
        order_month,
        customer_id_final,
        email,
        DATEDIFF('MONTH', order_month, date1) AS next_month,
        phone,
        SUM(COALESCE(selling_price, 0)) AS sales
    FROM customer_base
    WHERE date1 >= order_month
    GROUP BY
        date1,
        order_month,
        customer_id_final,
        email,
        phone
),

monthly_marketing_spend AS (
    SELECT
        DATE_TRUNC('MONTH', date)::DATE AS spend_month,
        SUM(COALESCE(spend, 0)) AS spend
    FROM prd_db.beardo.dwh_marketing_consolidated
    WHERE date IS NOT NULL
    GROUP BY 1
)

SELECT
    s.date1 AS "DATE1",
    s.order_month AS "ORDER_MONTH",
    s.customer_id_final AS "CUSTOMER_ID_FINAL",
    s.email AS "EMAIL",
    s.next_month AS "NEXT_MONTH",
    s.phone AS "PHONE",
    s.sales AS "SALES",
    COALESCE(m.spend, 0) AS "SPEND"
FROM monthly_customer_sales s
LEFT JOIN monthly_marketing_spend m
    ON s.order_month = m.spend_month;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from PRD_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            