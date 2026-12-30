{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE deebaco_db.maplemonk.deebaco_myntra_consolidated_advertisement_fact_items AS

SELECT
    TO_DATE(TO_VARCHAR(DATE), 'YYYYMMDD') AS DATE,
    TRY_CAST(CTR AS FLOAT) AS CTR,
    TRY_CAST(CVR AS FLOAT) AS CVR,
    TRY_CAST(CLICKS AS NUMBER(38,0)) AS CLICKS,
    TRY_CAST(IMPRESSIONS AS NUMBER(38,0)) AS IMPRESSIONS,
    TRY_CAST(AVG_CPC AS FLOAT) AS CPC,
    TRY_CAST(AD_SPEND AS FLOAT) AS SPEND,
    TRY_CAST(ROI_TOTAL AS FLOAT) AS TOTAL_ROI,
    ACCOUNT_ID,
    ADGROUP_ID,
    ADGROUP_NAME,
    TRY_CAST(INDIRECT_REVENUE AS FLOAT) AS INDIRECT_REVENUE,
    TRY_CAST(DIRECT_REVENUE AS FLOAT) AS DIRECT_REVENUE,
    TRY_CAST(TOTAL_REVENUE AS FLOAT) AS TOTAL_REVENUE,
    TRY_CAST(UNITS_SOLD_TOTAL AS NUMBER(38,0)) AS CONVERSIONS,
    ADGROUP_TARGETTING_TYPE,
    CAMPAIGN_STATUS,
    TRY_CAST(ROI_DIRECT AS FLOAT) AS ROI_DIRECT,
    CAMPAIGN_ID,
    CAMPAIGN_NAME,
    REPLACE(adgroup_status, 'ADGROUP_STATUS_', '') AS adgroup_status

FROM deebaco_db.maplemonk.Myntra_Ads_deebaco_consolidated_daily;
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
            