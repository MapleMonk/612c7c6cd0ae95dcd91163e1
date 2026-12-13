{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE prd_db.beardo.Custom_Facebook_Marketing_Beardo_hourly_customcampaigns_data_daily_refresh AS SELECT _airbyte_data:account_id::STRING AS account_id, _airbyte_data:account_name::STRING AS account_name, TRY_CAST(_airbyte_data:date_start::STRING AS DATE) AS date_start, TRY_CAST(_airbyte_data:date_stop::STRING AS DATE) AS date_stop, _airbyte_data:hourly_stats_aggregated_by_advertiser_time_zone::STRING AS hour, TRY_CAST(_airbyte_data:reach::STRING AS FLOAT) AS reach, TRY_CAST(_airbyte_data:spend::STRING AS FLOAT) AS spend, TRY_CAST(_airbyte_data:clicks::STRING AS INTEGER) AS clicks, TRY_CAST(_airbyte_data:impressions::STRING AS INTEGER) AS impressions, TRY_CAST(_airbyte_data:frequency::STRING AS FLOAT) AS frequency, TRY_CAST(_airbyte_data:inline_link_clicks::STRING AS INTEGER) AS inline_link_clicks, _airbyte_data:conversions AS conversions, _airbyte_data:conversion_values AS conversion_values, FROM ( SELECT *, ROW_NUMBER() OVER ( PARTITION BY _airbyte_data:ad_id::STRING, TRY_CAST(_airbyte_data:date_start::STRING AS DATE), _airbyte_data:hourly_stats_aggregated_by_advertiser_time_zone::STRING ORDER BY _airbyte_emitted_at DESC ) AS rw FROM datalake_db.beardo._airbyte_raw_facebook_beardo_daily_customhourly_metrics_by_date ) WHERE rw = 1; CREATE OR REPLACE TABLE prd_db.beardo.dwh_FACEBOOK_CONSOLIDATED_daily_refresh AS select Account_Name ,Account_ID ,Fb.date_start::date Date ,Fb.hour ,sum(ifnull(inline_link_clicks,0)) Link_Clicks ,SUM(CLICKS) Clicks ,SUM(SPEND) Spend ,SUM(IMPRESSIONS) Impressions ,\'Facebook\' Channel ,\'Facebook India\' Account from prd_db.beardo.Custom_Facebook_Marketing_Beardo_daily_customcampaigns_data_hourly_refresh FB group by Account_Name, Account_ID, Fb.date_start, fb.hour ;",
                    "transaction": true
                }
            ) }}
            with sample_data as (

                select * from DATALAKE_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            