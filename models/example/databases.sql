{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE snitch_db.maplemonk.DASH_PROD_SUMMARY COPY GRANTS AS
WITH as_of AS (
    SELECT LEAST(
               MAX(date),
               DATEADD(day, -1, CONVERT_TIMEZONE('Asia/Kolkata', CURRENT_TIMESTAMP())::DATE)
           ) AS d
    FROM snitch_db.maplemonk.horizontal_sales_categories
),
sales AS (
    SELECT
        s.SKU_GROUP,
        SUM(IFF(s.date = a.d, s.gross_quantity, 0))                   AS gq_1d,
        SUM(IFF(s.date > DATEADD(day, -7, a.d), s.gross_quantity, 0)) AS gq_7d,
        SUM(s.gross_quantity)                                         AS gq_30d
    FROM snitch_db.maplemonk.horizontal_sales_categories s
    CROSS JOIN as_of a
    WHERE s.date >  DATEADD(day, -30, a.d)
      AND s.date <= a.d
      AND s.type = 'Shopify'          
    GROUP BY s.SKU_GROUP
),
returns_data AS (
    SELECT
        SKU_GROUP,
        DIV0NULL(SUM(return_qty), SUM(sales_qty)) AS return_pct   
    FROM snitch_db.maplemonk.return_fact_items
    GROUP BY 1
),
base AS (
    SELECT
        sku_group,
        category,
        original_price,
        cost_price,
        current_slashed_price,
        final_live_date AS live_date,
        image_url,
        online_inventory,
        CASE
            WHEN category IN ('Sunglasses','Perfumes','Bags','Luggage','Belts') THEN 1.18
            WHEN category IN ('Shoes','Shirts','T-Shirts','Trousers','Jeans','Chinos','Cargo Pants',
                              'Jackets','Overshirt','Blazers','Co-ords','Shorts','Sweaters','Hoodies',
                              'Sweatshirts','Joggers & Trackpants','Pyjamas','Boxers','Inner Wear')
                 AND current_slashed_price > 2500 THEN 1.18
            ELSE 1.05
        END AS gst_factor,
        title,
        case when current_slashed_price<>original_price then 'discount' else 'non-discount' end as discount_filter,
        ONLINE_SKU_CLASS,
        COLOR,
        FIT,
        STYLE,
        COLLAR_MAPPED as collar,
        SLEEVES_TYPE,
        occassion,
        MATERIAL_MAPPED as material,
        print_design_mapped as print,
        case when category in ('Sunglasses','Perfumes','Bags','Luggage','Belts','Shoes') then 'no'
            when (left(sku_group,4) = '4MBG' or left(sku_group,2) = '4B') and online_xl3_units >5 and online_xl4_units >5 and online_xl5_units >5 then 'no'
            when online_s_units > 5 and online_m_units >5 and online_l_units >5 then 'no' else 'yes' end as cut_filter 
    from snitch_db.maplemonk.base_product
    qualify row_number() over (partition by sku_group order by online_inventory desc) = 1 
),
future_inwards as (
select normalized_sku as sku_group,
    fdd as deliver_date,
    sum(qty) as inward_quantity
from snitch_db.maplemonk.production_pipeline_data_v2 
where fdd >= current_date-30
group by 1,2
),

prod_details AS (
    SELECT *,
        case when left(sku_group,4) = '4MBG' or left(sku_group,2) = '4B'  then 'plus' else 'snitch' end as plus_filter,
        case when category in ('Sunglasses','Perfumes','Bags','Luggage','Belts','Shoes') then 'longtail'
            when category in ('Jackets','Overshirt','Sweaters','Hoodies','Sweatshirts') then 'winter'
            when category in ('Shirts','T-Shirts','Trousers','Jeans') then 'core'
        else 'non-core' end as category_groups,
        DIV0NULL(original_price / gst_factor - cost_price,
                 original_price / gst_factor) AS gm_pct
    FROM base
)
SELECT
    p.*,
    ret.RETURN_PCT,
    a.d                                          AS AS_OF_DATE,
    DATEDIFF(day, p.LIVE_DATE, a.d) + 1          AS DAYS_LIVE,
    COALESCE(s.gq_1d, 0)                         AS ROS_1D,
    COALESCE(s.gq_7d, 0)  / LEAST(7,  GREATEST(COALESCE(DAYS_LIVE, 7),  1)) AS ROS_7D,
    COALESCE(s.gq_30d, 0) / LEAST(30, GREATEST(COALESCE(DAYS_LIVE, 30), 1)) AS ROS_30D,
    f.inward_quantity,
    f.deliver_date,
    case when p.sku_group in ('4MSS2998-02',
'4JE082-01',
'4MCR1001-04',
'4MCR1002-04',
'4MCR1002-05',
'4MCR1002-06',
'4MCR1004-06',
'4MCR1004-08',
'4MCR1007-01',
'4MCR1007-02',
'4MCR1007-04',
'4MCR1007-05',
'4MCR1008-01',
'4MCR1008-03',
'4MCR1010-01',
'4MCR1010-02',
'4MCR1016-01',
'4MCRT0002-02',
'4MSC4015-03',
'4MSD4208-04',
'4MSK8624-01',
'4MSK8624-02',
'4MSK8629-01',
'4MSK8683-01',
'4MSK8683-02',
'4MSK8699-01',
'4MSK8732-02',
'4MSK8742-01',
'4MSK8742-02',
'4MSK8743-01',
'4MSK8743-02',
'4MSK8748-01',
'4MSK8748-02',
'4MSK8770-01',
'4MSK8770-02',
'4MSK8770-03',
'4MSK8770-04',
'4MSNJ0054-01',
'4MSR5081-01',
'4MSR5116-01',
'4MSR5173-06',
'4MSR5194-03',
'4MSR5195-04',
'4MSR5375-01',
'4MSR5515-05',
'4MSR5534-01',
'4MSS1216-07',
'4MSS1244-03',
'4MSS1490-01',
'4MSS1490-02',
'4MSS1490-03',
'4MSS1538-01',
'4MSS1813-01',
'4MSS1813-02',
'4MSS1813-04',
'4MSS1813-05',
'4MSS1813-07',
'4MSS1813-09',
'4MSS2463-02',
'4MSS2463-04',
'4MSS2742-01',
'4MSS2745-01',
'4MSS2748-02',
'4MSS2748-05',
'4MSS2892-01',
'4MSS2892-02',
'4MSS2901-04',
'4MSS2961-01',
'4MSS2961-04',
'4MSS2961-13',
'4MSS2998-05',
'4MSS2998-07',
'4MSS2998-09',
'4MSS3036-01',
'4MSS3036-02',
'4MSS3036-03',
'4MSS3036-04',
'4MSS3036-06',
'4MSS3063-04',
'4MSS3064-03',
'4MSS3064-06',
'4MSS3109-01',
'4MSS3120-02',
'4MSS3120-03',
'4MSS3120-04',
'4MSS3178-01',
'4MSS3194-01',
'4MSS3208-03',
'4MSS3255-07',
'4MSS3288-03',
'4MSS3294-03',
'4MSS3295-07',
'4MSS3305-04',
'4MSS3307-04',
'4MSS3430-02',
'4MSS3430-06',
'4MSS3430-08',
'4MSS3437-03',
'4MSS3457-01',
'4MSS3457-03',
'4MSS3457-04',
'4MSS3457-08',
'4MSS3478-03',
'4MSS3513-04',
'4MSS3513-06',
'4MSS3513-08',
'4MSS3513-09',
'4MSS3563-02',
'4MSS3563-03',
'4MSS3563-04',
'4MSS3631-01',
'4MSS3767-02',
'4MSS3828-08',
'4MSS3917-02',
'4MSS3941-05',
'4MSS3955-01',
'4MSS3955-06',
'4MSS3974-01',
'4MSS3976-05',
'4MSS3976-06',
'4MSS3976-09',
'4MSS3976-10',
'4MSS3976-12',
'4MSS4046-03',
'4MSS4091-04',
'4MSS4129-02',
'4MSS4177-03',
'4MSS4221-03',
'4MSS4272-04',
'4MSS4452-01',
'4MSS4452-02',
'4MSS4452-04',
'4MSS4455-01',
'4MSS4480-01',
'4MSS4523-01',
'4MSS4563-01',
'4MSS4571-01',
'4MSS4618-01',
'4MSS4643-04',
'4MSS4758-02',
'4MSS4758-08',
'4MST0217-07',
'4MST2309-03',
'4MST2344-01',
'4MST2345-01',
'4MST2449-04',
'4MST2559-02',
'4MST2562-01',
'4MST2660-01',
'4MST2734-02',
'4MST2776-04',
'4MST2801-02',
'4MST3244-01',
'4MST3245 -01',
'4MST3246-01',
'4MST3250 -01',
'4MST3322-09',
'4MSWS0026-01',
'4MSWS0026-02',
'4SFS023-05',
'4SFS023-06',
'4SHS084-01',
'4SHS084-02',
'4SHS084-03',
'4SHS084-04',
'4TR022-02',
'4TR022-05',
'4MSS4717-01',
'4MSS4717-02',
'4MSS4717-04',
'4MSS4717-05',
'4MSS4717-07',
'4MSS4717-09') then 'repeat' when p.sku_group in ('4MSS3012-02',
'4MSS3976-01',
'4MSS1108-01',
'4MSS1813-03',
'4MSS1813-06',
'4MSS1813-08',
'4MSS1813-10',
'4MSS3208-01',
'4MSS3468-01',
'4MSS3976-08',
'4JE039-01',
'4MCR1007-03',
'4MSD3514-01',
'4MSD3518-01',
'4MSD3529-03',
'4MSD3653-02',
'4MSD3667-05',
'4MSD3719-01',
'4MSD3774-02',
'4MSD3864-01',
'4MSD4041-03',
'4MSD4094-01',
'4MSD4116-01',
'4MSD4116-02',
'4MSD4116-05',
'4MSD4207-01',
'4MSD4211-01',
'4MSR5163-01',
'4MSR5163-05',
'4MSR5194-01',
'4MSS1052-01',
'4MSS1052-03',
'4MSS1052-04',
'4MSS1389-04',
'4MSS1535-01',
'4MSS1593-01',
'4MSS2355-05',
'4MSS3012-01',
'4MSS3012-03',
'4MSS3036-05',
'4MSS3208-02',
'4MSS3208-08',
'4MSS3218-07',
'4MSS3288-08',
'4MSS3307-05',
'4MSS3361-01',
'4MSS3387-01',
'4MSS3446-02',
'4MSS3457-05',
'4MSS3457-06',
'4MSS3489-02',
'4MSS3490-01',
'4MSS3563-05',
'4MSS3563-07',
'4MSS3967-05',
'4MSS3976-04',
'4MSS3976-14',
'4MSS4021-01',
'4MSS4021-03',
'4MSS4181-03',
'4MSS4217-01',
'4MSS4225-01',
'4MSS4276-01',
'4MSS4431-08',
'4MSS4597-01',
'4MSS4681-01',
'4MSS4681-03',
'4MSS4708-02',
'4MSS4753-01',
'4MSS4753-02',
'4MSS4758-06',
'4MST040-01',
'4MST2378-01',
'4MST2388-01',
'4MST2418-02',
'4MST2418-03',
'4MST2440-02',
'4MST2440-03',
'4MST2567-01',
'4MST2661-01',
'4MST2663-01',
'4MST2672-03',
'4MST2728-02',
'4MST2729-02',
'4MST2737-02',
'4MST2763-01',
'4MST2764-02',
'4MST2771-02',
'4MST2801-03',
'4MST2827-01',
'4MST3127-01',
'4MSS4717-03',
'4MSS4717-06',
'4MSS4717-08',
'4MSS4717-10',
'4MSS4718-01',
'4MSS4718-03',
'4MSS4718-04') then 'noos' else 'no' end as repeat_filter
FROM prod_details p
CROSS JOIN as_of a
LEFT JOIN sales s          ON s.SKU_GROUP   = p.SKU_GROUP
LEFT JOIN returns_data ret ON ret.SKU_GROUP = p.SKU_GROUP
left join future_inwards f on f.sku_group = p.sku_group
;


CREATE OR REPLACE TABLE snitch_db.maplemonk.DASH_PROD_SALES_600D COPY GRANTS AS
WITH as_of AS (
    SELECT LEAST(
               MAX(date),
               DATEADD(day, -1, CONVERT_TIMEZONE('Asia/Kolkata', CURRENT_TIMESTAMP())::DATE)
           ) AS d
    FROM snitch_db.maplemonk.horizontal_sales_categories
),
spine AS (
    SELECT DATEADD(day, -(ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1), a.d) AS SALES_DATE
    FROM TABLE(GENERATOR(ROWCOUNT => 600))
    CROSS JOIN as_of a
),
daily AS (
    SELECT
        s.SKU_GROUP,
        s.date AS sales_date,
        SUM(s.gross_quantity) AS gross_quantity
    FROM snitch_db.maplemonk.horizontal_sales_categories s
    CROSS JOIN as_of a
    WHERE s.date >  DATEADD(day, -600, a.d)
      AND s.date <= a.d
      AND s.type = 'Shopify'
    GROUP BY s.SKU_GROUP, s.date
),

base_product_pre as (
select SKU_GROUP,
    final_live_date
from snitch_db.maplemonk.base_product 
qualify row_number() over (partition by SKU_GROUP order by online_inventory desc) = 1
)

SELECT
    p.SKU_GROUP,
    sp.SALES_DATE,
    COALESCE(d.gross_quantity, 0) AS GROSS_QUANTITY
FROM base_product_pre p
JOIN spine sp ON sp.SALES_DATE >= COALESCE(p.final_live_date, '1900-01-01'::DATE)
LEFT JOIN daily d ON d.SKU_GROUP  = p.SKU_GROUP AND d.SALES_DATE = sp.SALES_DATE
;

CREATE TABLE IF NOT EXISTS snitch_db.maplemonk.DASH_META (
    REFRESHED_AT TIMESTAMP_NTZ,
    AS_OF_DATE   DATE,
    SKU_COUNT    NUMBER
);

INSERT INTO snitch_db.maplemonk.DASH_META (REFRESHED_AT, AS_OF_DATE, SKU_COUNT)
SELECT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, MAX(AS_OF_DATE), COUNT(*)
FROM snitch_db.maplemonk.DASH_PROD_SUMMARY
;



CREATE OR REPLACE TABLE snitch_db.maplemonk.shopify_monthly_summary_html COPY GRANTS AS
with targets as (
select date::date as date,
    replace(target_sales,',','')::int as target_sales,
    replace(target_spend_online,',','')::int as target_spend_online,
    replace(target_fb_spend_online,',','')::int as target_fb_spend_online,
    replace(target_google_spend_online,',','')::int as target_google_spend_online,
    replace(target_retention_online,',','')::int as target_retention_online,
    replace(target_affiliate,',','')::int as target_affiliate
from SNITCH_DB.MAPLEMONK.aaryan_plan
where date is not null

union all 

select date,
    replace(sales_total,',','')::int as target_sales,
    1265061 as target_spend_online,
    1007893 as target_fb_spend_online,
    202501 as target_google_spend_online,
    38000 as target_retention_online,
    16667 as target_affiliate
from SNITCH_DB.MAPLEMONK.OCT_SHOPIFY_26
where date is not null
),

sales_discount as (
select date,
    discount_pct,
    discount,
    sales
from (
select order_timestamp::date as date,
    case when lower(ifnull(discount_code,'others')) like '%eco%' or
          lower(ifnull(discount_code,'others')) like '%influ%' or
          lower(ifnull(discount_code,'others')) like '%rms%' or
          tags = 'FLITS_LOGICERP' or
          lower(ifnull(discount_code,'others')) like '%creator%'
    then 1 else 0 end as filters,
    sum(discount)/sum(discount+gross_sales) as discount_pct,
    sum(discount)::int as discount,
    sum(gross_sales)::int as sales
from snitch_db.maplemonk.fact_items_snitch
where order_status = 'Shopify_Processed' and order_timestamp::date >= '2026-10-01' 
group by 1,2
)
where filters = 0
),

conversion as (
SELECT date AS date,
    sum(total_orders) as orders,
    sum(ifnull(web_sessions,0)+ifnull(web2_sessions,0)+ifnull(app_ios_sessions,0)+ifnull(app_android_sessions,0)+ifnull(appbrew_sessions,0)) as total_session,
    sum(ifnull(web_sessions,0)+ifnull(web2_sessions,0)) as web_sessions,
    sum(ifnull(app_ios_sessions,0)) as ios_sessions,
    sum(ifnull(app_android_sessions,0)) as android_sessions
FROM snitch_db.maplemonk.sales_cost_source_snitch 
WHERE date >= TO_DATE('2026-10-01') 
GROUP BY date
),

mis as (
select date,
    (sum(sales)/1.05) as mis_sales,
    sum(cost_price) as mis_cost_price
FROM snitch_db.maplemonk.weekly_channel_performance 
WHERE DATE >= TO_DATE('2026-10-01') and CHANNEL = 'Shopify'
group by 1
),

plus as (
select date,
    sum(spend) as plus_spend,
    sum(sales) as plus_sales
from snitch_db.maplemonk.plus_spends_roas 
where date >= '2026-10-01'
group by 1
),

fb as (
select
    date,
    sum(spend)::int as total_facebook,
    sum(case when lower(ad_name) like 'offline%' or lower(adset_name) like 'offline%' or lower(campaign_name) like 'offline%'
          then spend else 0 end)::int as offline_facebook,
    sum(case
          when lower(ad_name) like 'offline%'
            or lower(adset_name) like 'offline%'
            or lower(campaign_name) like 'offline%'
          then 0
          else spend
        end)::int as online_facebook
from snitch_db.maplemonk.marketing_consolidated_snitch
where date_trunc('month', date) >= '2026-10-01'
  and channel = 'Facebook'
group by 1
order by 1
),

google as (
select
    date,
    sum(spend)::int as total_google,
    sum(case when lower(ad_name) like 'offline%' or lower(adset_name) like 'offline%' or lower(campaign_name) like 'offline%'
          then spend else 0 end)::int as offline_google,
    sum(case when lower(ad_name) like 'offline%'
            or lower(adset_name) like 'offline%'
            or lower(campaign_name) like 'offline%'
          then 0
          else spend
        end)::int as online_google
from snitch_db.maplemonk.marketing_consolidated_snitch
where date_trunc('month', date) >= '2026-10-01'
  and channel = 'Google'
group by 1
order by 1
),

af as (
select date,
    sum(case when channel = 'Affiliates' then spend end)::int as affilates
from snitch_db.maplemonk.marketing_consolidated_snitch
where date_trunc('month',date) >= '2026-10-01'
group by 1
),

influ_cp as (
    select
        month,
        ifnull(replace("Influencer Total Spend",  ',', '')::int, 0) as influ_total_spend,
        ifnull(replace("Creator Total Spend",     ',', '')::int, 0) as cp_total_spend,
        ifnull(replace("Influencer Online Spend", ',', '')::int, 0) as influ_online_spend,
        ifnull(replace("Creator Online Spend",    ',', '')::int, 0) as cp_online_spend
    from snitch_db.maplemonk.aaryan_influencer_spend 
),

date_spine as (
    select dt
    from (
        select dateadd(day, row_number() over (order by seq4()) - 1, '2026-10-01'::date) as dt
        from table(generator(rowcount => 1000))
    )
    where dt <= current_date()
),

influ_cp_daily as (
    select
        d.dt as date,
        date_trunc('month', d.dt) as month,
        i.influ_total_spend  / day(last_day(d.dt)) as influ_total_spend,
        i.cp_total_spend     / day(last_day(d.dt)) as cp_total_spend,
        i.influ_online_spend / day(last_day(d.dt)) as influ_online_spend,
        i.cp_online_spend    / day(last_day(d.dt)) as cp_online_spend
    from date_spine d
    left join influ_cp i
        on date_trunc('month', d.dt) = date_trunc('month', i.month::date)
),
influ_total as (
select
    date,
    month,
    ifnull(influ_total_spend,0)::int as influ_total_spend,
    ifnull(cp_total_spend,0)::int as cp_total_spend,
    ifnull(influ_online_spend,0)::int as influ_online_spend,
    ifnull(cp_online_spend,0)::int as cp_online_spend
from influ_cp_daily
order by date
),

other_spends as (
    select month,
        ifnull(replace(giftcard,        ',', '')::int, 0) as giftcard_total_spend,
        ifnull(replace(btl,             ',', '')::int, 0) as btl_total_spend,
        ifnull(replace(afffilate_extra, ',', '')::int, 0) as extra_affilate_spend,
        ifnull(replace(photoshoot,      ',', '')::int, 0) as photoshoot_spend
    from snitch_db.maplemonk.aaryan_extra_spends
),

other_spends_daily as (
    select
        d.dt as date,
        date_trunc('month', d.dt) as month,
        o.giftcard_total_spend / day(last_day(d.dt)) as giftcard_total_spend,
        o.btl_total_spend      / day(last_day(d.dt)) as btl_total_spend,
        o.extra_affilate_spend       / day(last_day(d.dt)) as extra_affilate_spend,
        o.photoshoot_spend     / day(last_day(d.dt)) as photoshoot_spend
    from date_spine d
    left join other_spends o
        on date_trunc('month', d.dt) = date_trunc('month', o.month::date)
),

other_total as (
    select
        date,
        month,
        ifnull(giftcard_total_spend, 0)::int+ifnull(btl_total_spend, 0)::int+ifnull(extra_affilate_spend, 0)::int+ifnull(photoshoot_spend, 0)::int as non_perf_spend
    from other_spends_daily
),

main_spends as (
select a.*,
    b.total_google,
    b.offline_google,
    b.online_google,
    c.affilates,
    d.influ_total_spend,
    d.cp_total_spend,
    d.influ_online_spend,
    d.cp_online_spend,
    e.non_perf_spend
from fb a 
left join google b on a.date = b.date 
left join af c on a.date = c.date 
left join influ_total d on a.date = d.date
left join other_total e on a.date = e.date
),
    
retention_online as (
SELECT
  run_date as date,
  SUM(SPENDS)::int AS retention_online
FROM snitch_db.maplemonk.campaign_reports_summary
WHERE
  CHANNEL IN ('Sms', 'WhatsApp') and date_trunc('month',run_date) >= '2026-10-01'
group by 1
),

retention_offline as (
SELECT
  run_date as date,
  SUM(SPENDS)::int AS retention_offline
FROM snitch_db.maplemonk.campaign_reports_summary_offline
WHERE
  CHANNEL IN ('Sms', 'WhatsApp') and date_trunc('month',run_date) >= '2026-10-01'
group by 1
),

actuals as (
select a.date,
    a.sales as actual_sales,
    a.discount_pct as actual_discount_pct,
    online_facebook as actual_online_facebook,
    offline_facebook as actual_offline_facebook,
    total_facebook as actual_total_facebook,
    online_google as actual_online_google,
    offline_google as actual_offline_google,
    total_google as actual_total_google,
    affilates as actual_affilates,
    influ_total_spend as actual_influ_total_spend,
    cp_total_spend as actual_cp_total_spend,
    influ_online_spend as actual_influ_online_spend,
    cp_online_spend as actual_cp_online_spend,
    c.retention_online as actual_retention_online,
    e.retention_offline as actual_retention_offline,
    b.non_perf_spend,
    (online_facebook+online_google+ifnull(affilates,0)+ifnull(c.retention_online,0)+ifnull(actual_influ_online_spend,0)+ifnull(actual_cp_online_spend,0)) as actual_total_online_spends,
    (total_facebook+total_google+ifnull(c.retention_online,0)+ifnull(e.retention_offline,0)+ifnull(affilates,0)+ifnull(actual_influ_total_spend,0)+ifnull(actual_cp_total_spend,0))-(online_facebook+online_google+ifnull(affilates,0)+ifnull(c.retention_online,0)+ifnull(actual_influ_online_spend,0)+ifnull(actual_cp_online_spend,0)) as actual_total_offline_spends,
    (total_facebook+total_google+ifnull(c.retention_online,0)+ifnull(e.retention_offline,0)+ifnull(affilates,0)+ifnull(actual_influ_total_spend,0)+ifnull(actual_cp_total_spend,0)) as actual_total_spends
from sales_discount a
left join main_spends b
on a.date = b.date
left join retention_online c
on a.date = c.date
left join retention_offline e
on a.date = e.date
order by a.date asc
)
select a.*,
    b.actual_sales,
    b.actual_discount_pct,
    actual_online_facebook,
    actual_offline_facebook,
    actual_total_facebook,
    actual_online_google,
    actual_offline_google,
    actual_total_google,
    actual_affilates,
    actual_retention_online,
    actual_retention_offline,
    actual_total_online_spends,
    actual_total_offline_spends,
    actual_influ_total_spend,
    actual_cp_total_spend,
    actual_influ_online_spend,
    actual_cp_online_spend,
    actual_total_spends,
    b.non_perf_spend as actual_non_perf_spend,
    current_date as today_date,
    c.orders,
    c.total_session,
    c.web_sessions,
    c.ios_sessions,
    c.android_sessions,
    d.mis_sales,
    d.mis_cost_price,
    p.plus_sales,
    p.plus_spend 
from targets a
left join actuals b
on a.date = b.date
left join conversion c
on a.date = c.date 
left join mis d 
on a.date = d.date
left join plus p 
on a.date = p.date 
;


CREATE OR REPLACE TABLE snitch_db.maplemonk.shopify_category_summary_html COPY GRANTS AS
with sales as (
select date,
    case when left(sku_group,4) = '4MBG' then 'plus' 
    when left(sku_group,2) = '4B' then 'plus' else 'sntich' end as l1_category,
    category,
    sum(gross_sales) as sales,
    sum(gross_quantity) as quantity,
    sum(discount_amount) as discount 
from snitch_db.maplemonk.horizontal_sales_categories 
where type = 'Shopify' 
group by 1,2,3
),

mis as (
select date,
    case when left(sku_group,4) = '4MBG' then 'plus' 
    when left(sku_group,2) = '4B' then 'plus' else 'sntich' end as l1_category,
    category,
    sum(sales)/1.05 as mis_sales,
    sum(cost_price) as mis_cost_price 
from snitch_db.maplemonk.weekly_channel_performance_sku 
where channel = 'Shopify' 
group by 1,2,3
)

select a.*,
    b.mis_sales,
    b.mis_cost_price
from sales a 
left join mis b 
on a.date = b.date and a.l1_category = b.l1_category and a.category = b.category
;




CREATE OR REPLACE TABLE snitch_db.maplemonk.DASH_inventory_SUMMARY COPY GRANTS AS
with base as (
select sku_group,
    COLOR,
    FIT,
    STYLE,
    COLLAR_MAPPED,
    SLEEVES_TYPE,
    occassion,
    MATERIAL_MAPPED,
    print_design_mapped
from snitch_db.maplemonk.base_product 
qualify row_number() over (partition by sku_group order by online_inventory desc) = 1 
)

select a.*,
        COLOR,
        FIT,
        STYLE,
        COLLAR_MAPPED as collar,
        SLEEVES_TYPE,
        occassion,
        MATERIAL_MAPPED as material,
        print_design_mapped as print,
from snitch_db.maplemonk.inventory_daily_snapshot_latest a
left join base b 
on a.sku_group = b.sku_group 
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

                select * from SNITCH_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            