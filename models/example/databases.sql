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
select to_date(day, 'YYYY-MM-DD') as report_day,
       "Hour (IST)" as hour_ist,
       TO_TIMESTAMP_NTZ(DAY || ' ' || SPLIT_PART("Hour (IST)", '-', 1),'YYYY-MM-DD HH24:MI') AS hour_start_ist,
       DATEADD('hour',1,TO_TIMESTAMP_NTZ(DAY || ' ' || SPLIT_PART("Hour (IST)", '-', 1),'YYYY-MM-DD HH24:MI')) AS hour_end_ist,
       cast(ORDERS as int) as orders,
       cast(SESSIONS as int) AS sessions,
       cast(replace("Net sales", ' INR', '') as float) as net_sales,
       coalesce(cast(REPLACE(AOV, ' INR', '') as float),round(div0(cast(REPLACE("Net sales", ' INR', '') as float), ORDERS), 2)) AS aov,
       div0(cast(REPLACE("Added to cart rate", '%', '') as float),100) AS atc_pct
from datalake_db.beardo.hourly_funnel_data_read_html_table_from_mail
where report_day > '2026-12-21'
qualify row_number() over (partition by day, "Hour (IST)" order by _airbyte_emitted_at desc, _airbyte_normalized_at desc) = 1

union all

select to_date(day, 'YYYY-MM-DD') as report_day,
       "Hour (IST)" as hour_ist,
       TO_TIMESTAMP_NTZ(DAY || ' ' || SPLIT_PART("Hour (IST)", '-', 1),'YYYY-MM-DD HH24:MI') AS hour_start_ist,
       DATEADD('hour',1,TO_TIMESTAMP_NTZ(DAY || ' ' || SPLIT_PART("Hour (IST)", '-', 1),'YYYY-MM-DD HH24:MI')) AS hour_end_ist,
       cast(ORDERS as int) as orders,
       cast(SESSIONS as int) AS sessions,
       cast(replace("Net sales", ' INR', '') as float) as net_sales,
       coalesce(cast(REPLACE(AOV, ' INR', '') as float),round(div0(cast(REPLACE("Net sales", ' INR', '') as float), ORDERS), 2)) AS aov,
       div0(cast(REPLACE("Added to cart rate", '%', '') as float),100) AS atc_pct
from datalake_db.beardo.FUNNEL_TEST_READ_HTML_TABLE_FROM_MAIL'
where report_day < '2026-12-22'
qualify row_number() over (partition by day, "Hour (IST)" order by _airbyte_emitted_at desc, _airbyte_normalized_at desc) = 1
;


create or replace table prd_db.beardo.beardo_shopify_hourly_spends_and_sales_summary as
with meta_spends as
(
    select date,
           LPAD(TRY_TO_NUMBER(TRIM(SPLIT_PART(HOUR, ':', 1)))::VARCHAR, 2, '0') || ':00-' || LPAD((TRY_TO_NUMBER(TRIM(SPLIT_PART(HOUR, ':', 1))) + 1)::VARCHAR, 2, '0')|| ':00' AS hour_ist,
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
            