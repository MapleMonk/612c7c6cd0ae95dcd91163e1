{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE prd_db.beardo.dwh_Beardo_BUSINESS_SHEET AS

WITH marketing_spends AS (
    SELECT
        DATE::DATE AS report_date,

        SUM(CASE WHEN UPPER(CHANNEL) = 'FACEBOOK' AND BRANDING_CAMPAIGN = 'Branding'
                 THEN NVL(SPEND, 0) ELSE 0 END) AS fb_b_spend,
        SUM(CASE WHEN UPPER(CHANNEL) = 'FACEBOOK'
                 THEN NVL(SPEND, 0) ELSE 0 END) AS fb_t_spend,

        SUM(CASE WHEN UPPER(CHANNEL) = 'GOOGLE' AND BRANDING_CAMPAIGN = 'Branding'
                 THEN NVL(SPEND, 0) ELSE 0 END) AS ggl_b_spend,
        SUM(CASE WHEN UPPER(CHANNEL) = 'GOOGLE'
                 THEN NVL(SPEND, 0) ELSE 0 END) AS ggl_t_spend,

        SUM(CASE WHEN UPPER(ACCOUNT_NAME) = 'KWIKENGAGE' OR UPPER(CHANNEL) = 'KWIKENGAGE'
                 THEN NVL(SPEND, 0) ELSE 0 END) AS kwikengage_p_spend,

        0::FLOAT AS affiliates_p_spend,
        0::FLOAT AS swopstore_p_spend,
        0::FLOAT AS other_sources_p_spend

    FROM prd_db.Beardo.dwh_MARKETING_CONSOLIDATED
    GROUP BY 1
),

gokwik_deduped AS (
    SELECT
        COALESCE(
            TRY_TO_TIMESTAMP("Created At", 'DD/MM/YYYY HH12:MI AM')::DATE,
            TRY_TO_DATE("Created At")
        ) AS report_date,
        LOWER(TRIM(NVL("Merchant Order Status", '')))                AS order_status,
        LOWER(TRIM(NVL("Payment Method", '')))                       AS payment_method,
        LOWER(TRIM(NVL("Utm Source", '')))                           AS utm_source,
        LOWER(TRIM(NVL("Utm Medium", '')))                           AS utm_medium,
        LOWER(TRIM(NVL("Utm Campaign", '')))                         AS utm_campaign,
        LOWER(TRIM(NVL("Coupon Code", '')))                          AS coupon_code,
        COALESCE(TRY_TO_DOUBLE(TRIM("Grand Total"::VARCHAR)), 0)     AS grand_total,
        COALESCE(TRY_TO_DOUBLE(TRIM("Gyftr Amount"::VARCHAR)), 0)    AS gyftr_amount
    FROM datalake_db.beardo.gokwik_orders_report_csv_from_mail
    QUALIFY ROW_NUMBER() OVER (PARTITION BY "Order Number","Line Item Id" ORDER BY _AIRBYTE_NORMALIZED_AT DESC,_AIRBYTE_EMITTED_AT DESC) = 1
),

gokwik_orders_raw AS (
    SELECT *
    FROM gokwik_deduped
    WHERE order_status != 'cancelled'
),

gokwik_classified AS (
    SELECT
        report_date,
        payment_method,
        grand_total AS order_revenue,
        CASE
            WHEN coupon_code LIKE '%swop%'
              OR utm_source  LIKE '%swop%'
              OR utm_medium  LIKE '%swop%'
                THEN 'SWOPSTORE'

            WHEN utm_source LIKE '%fb_ads%'
              OR utm_source LIKE '%facebook%'
              OR utm_source LIKE '%meta%'
              OR utm_source LIKE '%instagram%'
              OR utm_source = 'ig'
              OR REGEXP_LIKE(utm_source, '^1202[0-9]+.*')
                THEN 'FB'

            WHEN utm_source LIKE '%google%'
             AND (utm_campaign = 'sag_organic' OR utm_medium = 'organic')
                THEN 'ORGANIC'

            WHEN utm_source LIKE '%google%'
                THEN 'GOOGLE'

            WHEN utm_source LIKE '%kwikengage%'
                THEN 'KWIKENGAGE'

            WHEN utm_source IN ('partner', 'wishlink')
              OR utm_source LIKE '%affiliate%'
              OR utm_medium LIKE '%affiliate%'
                THEN 'AFFILIATES'

            WHEN utm_source IN ('', 'direct', 'organic', 'chatgpt.com')
                THEN 'ORGANIC'

            ELSE 'OTHER_SOURCES'
        END AS channel_bucket
    FROM gokwik_orders_raw
),

gokwik_revenue AS (
    SELECT
        report_date,
        SUM(CASE WHEN channel_bucket = 'FB'            THEN order_revenue ELSE 0 END) AS fb_rev,
        SUM(CASE WHEN channel_bucket = 'GOOGLE'        THEN order_revenue ELSE 0 END) AS ggl_rev,
        SUM(CASE WHEN channel_bucket = 'AFFILIATES'    THEN order_revenue ELSE 0 END) AS affiliates_rev,
        SUM(CASE WHEN channel_bucket = 'SWOPSTORE'     THEN order_revenue ELSE 0 END) AS swopstore_rev,
        SUM(CASE WHEN channel_bucket = 'KWIKENGAGE'    THEN order_revenue ELSE 0 END) AS kwikengage_rev,
        SUM(CASE WHEN channel_bucket = 'OTHER_SOURCES' THEN order_revenue ELSE 0 END) AS other_sources_rev,
        SUM(CASE WHEN channel_bucket = 'ORGANIC'       THEN order_revenue ELSE 0 END) AS organic_revenue,
        SUM(order_revenue)                                                            AS gmv,

        DIV0NULL(
            SUM(CASE WHEN payment_method = 'cod' THEN order_revenue ELSE 0 END),
            SUM(order_revenue)
        ) AS cod_pct
    FROM gokwik_classified
    GROUP BY 1
),

ga4_sessions AS (
    SELECT
        TO_DATE(date, 'YYYYMMDD') AS report_date,
        SUM(CAST(sessions AS INT)) AS sessions
    FROM datalake_db.beardo.ga4_beardo_landing_page_funnel_metrics
    GROUP BY 1
),

base_daily AS (
    SELECT
        COALESCE(m.report_date, o.report_date, s.report_date) AS report_date,

        NVL(m.fb_b_spend, 0)                      AS fb_b_spend,
        NVL(m.fb_t_spend, 0) - NVL(m.fb_b_spend, 0) AS fb_p_spend,
        NVL(m.fb_t_spend, 0)                      AS fb_t_spend,
        NVL(o.fb_rev, 0)                          AS fb_rev,

        NVL(m.ggl_b_spend, 0)                       AS ggl_b_spend,
        NVL(m.ggl_t_spend, 0) - NVL(m.ggl_b_spend, 0) AS ggl_p_spend,
        NVL(m.ggl_t_spend, 0)                       AS ggl_t_spend,
        NVL(o.ggl_rev, 0)                           AS ggl_rev,

        NVL(m.affiliates_p_spend, 0)              AS affiliates_p_spend,
        NVL(o.affiliates_rev, 0)                  AS affiliates_rev,

        NVL(m.swopstore_p_spend, 0)               AS swopstore_p_spend,
        NVL(o.swopstore_rev, 0)                   AS swopstore_rev,

        NVL(m.kwikengage_p_spend, 0)              AS kwikengage_p_spend,
        NVL(o.kwikengage_rev, 0)                  AS kwikengage_rev,

        NVL(m.other_sources_p_spend, 0)           AS other_sources_p_spend,
        NVL(o.other_sources_rev, 0)               AS other_sources_rev,

        NVL(o.organic_revenue, 0)                 AS organic_revenue,
        NVL(o.gmv, 0)                             AS gmv,
        NVL(o.cod_pct, 0.53)                      AS cod_pct,
        NVL(s.sessions, 0)                        AS sessions

    FROM marketing_spends m
    FULL OUTER JOIN gokwik_revenue o ON m.report_date = o.report_date
    FULL OUTER JOIN ga4_sessions   s ON COALESCE(m.report_date, o.report_date) = s.report_date
),

totals_calc AS (
    SELECT
        b.*,
        (b.fb_t_spend + b.ggl_t_spend + b.affiliates_p_spend
         + b.swopstore_p_spend + b.kwikengage_p_spend + b.other_sources_p_spend) AS total_spend,

        (b.fb_p_spend + b.ggl_p_spend + b.affiliates_p_spend
         + b.swopstore_p_spend + b.kwikengage_p_spend + b.other_sources_p_spend) AS total_spends_excl_brand,

        (b.gmv - b.organic_revenue) AS paid_revenue,

        (b.gmv / 1.18) * (1 - (b.cod_pct * 0.40)) AS nr
    FROM base_daily b
)

SELECT
    report_date                                            AS "Date",

    ROUND(fb_b_spend, 2)                                   AS "FB B spend",
    ROUND(fb_p_spend, 2)                                   AS "FB P spend",
    ROUND(fb_t_spend, 2)                                   AS "FB T Spend",
    ROUND(fb_rev, 2)                                       AS "FB Rev.",
    ROUND(DIV0NULL(fb_rev, fb_p_spend), 2)                 AS "FB P ROAS",
    ROUND(DIV0NULL(fb_rev, fb_t_spend), 2)                 AS "FB Tot. ROAS",

    ROUND(ggl_b_spend, 2)                                  AS "GGL B spend",
    ROUND(ggl_p_spend, 2)                                  AS "GGL P spend",
    ROUND(ggl_t_spend, 2)                                  AS "GGL T Spend",
    ROUND(ggl_rev, 2)                                      AS "GGL Rev.",
    ROUND(DIV0NULL(ggl_rev, ggl_p_spend), 2)               AS "GGL P ROAS",
    ROUND(DIV0NULL(ggl_rev, ggl_t_spend), 2)               AS "GGL Tot. ROAS",

    ROUND(affiliates_p_spend, 2)                           AS "Affiliates P spend",
    ROUND(affiliates_rev, 2)                               AS "Affiliates Rev.",
    ROUND(DIV0NULL(affiliates_rev, affiliates_p_spend), 2) AS "Affiliates P ROAS",

    ROUND(swopstore_p_spend, 2)                            AS "Swopstore P spend",
    ROUND(swopstore_rev, 2)                                AS "Swopstore Rev.",
    ROUND(DIV0NULL(swopstore_rev, swopstore_p_spend), 2)   AS "Swopstore P ROAS",

    ROUND(kwikengage_p_spend, 2)                           AS "KwikEngage P spend",
    ROUND(kwikengage_rev, 2)                               AS "KwikEngage Rev.",
    ROUND(DIV0NULL(kwikengage_rev, kwikengage_p_spend), 2) AS "KwikEngage P ROAS",

    ROUND(other_sources_p_spend, 2)                        AS "Other Sources P spend",
    ROUND(other_sources_rev, 2)                            AS "Other Sources Rev.",
    ROUND(DIV0NULL(other_sources_rev, other_sources_p_spend), 2) AS "Other Sources P ROAS",

    ROUND(total_spend, 2)                                  AS "Total Spend",
    ROUND(paid_revenue, 2)                                 AS "Paid Revenue",
    ROUND(DIV0NULL(paid_revenue, total_spend), 2)          AS "Paid ROAS",

    ROUND(organic_revenue, 2)                              AS "Organic Revenue",
    ROUND(DIV0NULL(gmv, total_spend), 2)                   AS "Blended ROAS",
    ROUND(gmv, 2)                                          AS "GMV",
    ROUND(nr, 2)                                           AS "NR",
    ROUND(total_spends_excl_brand, 2)                      AS "Total Spends Excluding Brand Spends",
    ROUND(DIV0NULL(gmv, total_spends_excl_brand), 2)       AS "Blended ROAS Excluding Brand Spends",
    ROUND(DIV0NULL(organic_revenue, gmv), 4)               AS "Organic %",
    ROUND(cod_pct, 4)                                      AS "COD%",
    ROUND(0.50 * nr, 2)                                    AS "GC@50%",
    ROUND((0.50 * nr) - total_spend, 2)                    AS "NC",
    ROUND(DIV0NULL((0.50 * nr) - total_spend, nr), 4)      AS "NC%",

    sessions                                               AS "Sessions",
    ROUND(DIV0NULL(total_spends_excl_brand, sessions), 2)  AS "Cost per session"

FROM totals_calc
ORDER BY report_date DESC;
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
            