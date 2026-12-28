{% set post_hook_sql %}{% raw %}
create table if not exists DEEBACO_DB.MAPLEMONK.DEEBACO_DB_AMAZONADS_MARKETING 
( ACCOUNT_NAME varchar
,PROFILEID varchar
,CAMPAIGNNAME varchar
,CAMPAIGNID varchar
,adGroupName varchar
,adGroupId varchar
,ADID varchar
,AD_NAME varchar
,DATE date
,CAMPAIGN_TYPE varchar
,AD_STRENGTH varchar
,AD_NETWORK_TYPE varchar
,AD_URL varchar
,DAY_OF_WEEK int
,YEAR1 int
,MONTH1 int
,CHANNEL varchar
,ACCOUNT varchar
,CLICKS float
,SPEND float
,IMPRESSIONS float
,CONVERSIONS float
,AdSales float
,ADD_TO_CARTS float
,ADD_TO_CART_VALUE float
,LANDING_PAGE_VIEWS float
,Initiate_checkouts float
,Initiate_checkouts_value float);

create table if not exists DEEBACO_DB.MAPLEMONK.DEEBACO_DB_GOOGLEADS_CONSOLIDATED 
(ACCOUNT_NAME varchar
		,ACCOUNT_ID varchar
		,CAMPAIGN_NAME varchar
		,CAMPAIGN_ID varchar
		,ADSET_NAME varchar
		,ADSET_ID varchar
		,AD_ID varchar
		,AD_NAME varchar
		,Date date
		,AD_TYPE varchar
		,AD_STRENGTH varchar
		,AD_NETWORK_TYPE varchar
		,AD_FINAL_URL varchar
		,Day_of_Week varchar
		,YEAR1 varchar
		,MONTH1 varchar
		,Channel varchar
		,ACCOUNT varchar 
		,clicks float
		,spend float
		,impressions float
		,conversions float
		,conversion_value float
		,Add_to_carts float
		,Add_to_cart_value float
		,Landing_page_views float
		,Initiate_checkouts float
		,Initiate_checkouts_value float);


		create table if not exists DEEBACO_DB.MAPLEMONK.DEEBACO_DB_FACEBOOK_CONSOLIDATED
		(ACCOUNT_NAME varchar
			   ,ACCOUNT_ID varchar
			   ,CAMPAIGN_NAME varchar
			   ,CAMPAIGN_ID varchar
			   ,ADSET_NAME varchar
			   ,ADSET_ID varchar
			   ,AD_ID varchar
			   ,AD_NAME varchar
			   ,DATE date
			   ,AD_TYPE varchar
			   ,AD_STRENGTH varchar
			   ,AD_NETWORK_TYPE varchar
			   ,AD_URL varchar
			   ,Day_of_Week varchar
			   ,YEAR1 varchar
			   ,MONTH1 varchar
			   ,CHANNEL varchar
			   ,ACCOUNT varchar
			   ,Clicks float
			   ,Spend float
			   ,Impressions float
			   ,Conversions float
			   ,Conversion_Value float
			   ,Add_to_carts float
			   ,Add_to_cart_value float
			   ,Landing_page_views float
			   ,Initiate_checkouts float
			   ,Initiate_checkouts_value float);


CREATE OR REPLACE TABLE DEEBACO_DB.MAPLEMONK.DEEBACO_DB_MARKETING_CONSOLIDATED_INTERMEDIATE AS



select  upper(ACCOUNT_NAME) ACCOUNT_NAME
		,ACCOUNT_ID
        ,upper(CAMPAIGN_NAME) CAMPAIGN_NAME
		,CAMPAIGN_ID
		,upper(ADSET_NAME) ADSET_NAME
		,ADSET_ID
		,AD_ID
		,upper(AD_NAME) AD_NAME
		,DATE
        ,NULL AD_TYPE
		,NULL AD_STRENGTH
        ,NULL AD_NETWORK_TYPE
		,NULL AD_URL
        ,DAYNAME(DATE) Day_of_Week
        ,YEAR(DATE) AS YEAR
        ,MONTH(DATE) AS MONTH
        ,upper(CHANNEL) CHANNEL
        ,upper(ACCOUNT) ACCOUNT
        ,Clicks
        ,Spend
        ,Impressions
        ,Conversions
        ,Conversion_Value
        ,Add_to_carts
        ,Add_to_cart_value
        ,Landing_page_views
        ,Initiate_checkouts
        ,Initiate_checkouts_value
from DEEBACO_DB.MAPLEMONK.DEEBACO_DB_FACEBOOK_CONSOLIDATED
        
union

select upper(ACCOUNT_NAME) ACCOUNT_NAME
		,ACCOUNT_ID
		,upper(CAMPAIGN_NAME) CAMPAIGN_NAME
		,CAMPAIGN_ID
		,upper(ADSET_NAME) ADSET_NAME
		,ADSET_ID
		,AD_ID
		,upper(AD_NAME) AD_NAME
		,Date
		,AD_TYPE
		,AD_STRENGTH
		,AD_NETWORK_TYPE
		,AD_FINAL_URL
		,Day_of_Week
		,YEAR1
		,MONTH1
		,upper(CHANNEL) CHANNEL
		,upper(ACCOUNT) ACCOUNT
		,clicks
		,spend
		,impressions
		,conversions
		,conversion_value
		,null as Add_to_carts
		,null as Add_to_cart_value
		,null as Landing_page_views
		,null as Initiate_checkouts
		,null as Initiate_checkouts_value
from DEEBACO_DB.MAPLEMONK.DEEBACO_DB_GOOGLEADS_CONSOLIDATED


Union

SELECT
     NULL AS ACCOUNT_NAME
    ,PROFILEID
    ,UPPER(CAMPAIGNNAME) AS CAMPAIGN_NAME
    ,CAMPAIGN_ID
    ,UPPER(ADGROUPNAME) AS ADGROUPNAME
    ,AD_GROUP_ID
    ,AD_ID
    ,NULL AS AD_NAME
    ,TO_DATE(DATE) AS DATE
    ,AD_TYPE_1 AS CAMPAIGN_TYPE
    ,NULL AS AD_STRENGTH
    ,NULL AS AD_NETWORK_TYPE
    ,NULL AS AD_URL
    ,DAYNAME(TO_DATE(DATE)) AS DAY_OF_WEEK
    ,YEAR(TO_DATE(DATE)) AS YEAR1
    ,MONTH(TO_DATE(DATE)) AS MONTH1
    ,'AMAZON' AS CHANNEL
    ,SELLERID AS ACCOUNT
    ,SUM(CLICKS) AS CLICKS
    ,SUM(SPEND) AS SPEND
    ,SUM(IMPRESSIONS) AS IMPRESSIONS
    ,SUM(ATTRIBUTED_CONVERSIONS_14D) AS CONVERSIONS
    ,SUM(ATTRIBUTED_SALES_14D) AS ADSALES
    ,NULL AS ADD_TO_CARTS
    ,NULL AS ADD_TO_CART_VALUE
    ,NULL AS LANDING_PAGE_VIEWS
    ,NULL AS INITIATE_CHECKOUTS
    ,NULL AS INITIATE_CHECKOUTS_VALUE
FROM deebaco_DB.MAPLEMONK.Deebaco_AMAZON_ADS_HOURLY_DATA_CONSOLIDATED
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18

UNION ALL 

SELECT
    'MYNTRA' AS ACCOUNT_NAME,
    CAST(ACCOUNT_ID AS VARCHAR) AS PROFILEID,
    CAST(UPPER(CAMPAIGN_NAME) AS VARCHAR) AS CAMPAIGN_NAME,
    CAST(CAMPAIGN_ID AS VARCHAR) AS CAMPAIGNID,
    CAST(ADGROUP_NAME AS VARCHAR) AS ADGROUPNAME,
    CAST(ADGROUP_ID AS VARCHAR) AS ADGROUPID,
    CAST(NULL AS VARCHAR) AS ADID,
    CAST(NULL AS VARCHAR) AS AD_NAME,
    DATE,
    CAST(NULL AS VARCHAR) AS CAMPAIGN_TYPE,
    CAST(NULL AS VARCHAR) AS AD_STRENGTH,
    CAST(NULL AS VARCHAR) AS AD_NETWORK_TYPE,
    CAST(NULL AS VARCHAR) AS AD_URL,
    DAYNAME(DATE) AS DAY_OF_WEEK,
    EXTRACT(YEAR FROM DATE) AS YEAR1,
    EXTRACT(MONTH FROM DATE) AS MONTH1,
    'MYNTRA' AS CHANNEL,
    CAST(NULL AS VARCHAR) AS ACCOUNT,
    SUM(CLICKS) AS CLICKS,
    SUM(SPEND) AS SPEND,
    SUM(IMPRESSIONS) AS IMPRESSIONS,
    SUM(CONVERSIONS::FLOAT) AS CONVERSIONS,
    SUM(IFNULL(TOTAL_REVENUE, 0)) AS TOTAL_REVENUE,
    CAST(NULL AS NUMBER) AS ADD_TO_CARTS,
    CAST(NULL AS NUMBER) AS ADD_TO_CART_VALUE,
    CAST(NULL AS NUMBER) AS LANDING_PAGE_VIEWS,
    CAST(NULL AS NUMBER) AS INITIATE_CHECKOUTS,
    CAST(NULL AS NUMBER) AS INITIATE_CHECKOUTS_VALUE
FROM deebaco_db.maplemonk.deebaco_myntra_consolidated_advertisement_fact_items
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18

;



CREATE OR REPLACE TABLE DEEBACO_DB.MAPLEMONK.DEEBACO_DB_MARKETING_CONSOLIDATED AS

select a.ACCOUNT_NAME
        ,a.ACCOUNT_ID
        ,a.CAMPAIGN_NAME
        ,a.CAMPAIGN_ID
        ,a.ADSET_NAME
        ,a.ADSET_ID
        ,a.AD_ID
        ,a.AD_NAME
        ,coalesce(a.DATE,b.date) date
        ,a.AD_TYPE
        ,a.AD_STRENGTH
        ,a.AD_NETWORK_TYPE
        ,a.AD_URL
        ,a.DAY_OF_WEEK
        ,a.YEAR
        ,a.MONTH
        ,upper(coalesce(a.CHANNEL, b.channel)) Channel
        ,a.ACCOUNT
        ,a.CLICKS
        ,a.SPEND
        ,a.IMPRESSIONS
        ,a.CONVERSIONS
        ,a.CONVERSION_VALUE
        ,a.ADD_TO_CARTS
        ,a.ADD_TO_CART_VALUE
        ,a.LANDING_PAGE_VIEWS
        ,a.INITIATE_CHECKOUTS
        ,a.INITIATE_CHECKOUTS_VALUE
        ,b.campaign_name shopify_campaign_name
        ,div0(shopify_revenue, count(1) over (partition by coalesce(a.date,b.date)
                                                            ,lower(coalesce(a.campaign_name,b.campaign_name))
                                                            ,lower(coalesce(a.channel,b.channel))
                                                )
                )  shopify_revenue
                
    from DEEBACO_DB.MAPLEMONK.DEEBACO_DB_MARKETING_CONSOLIDATED_INTERMEDIATE a

    full outer join
    
    (select order_timestamp::date date
            ,final_utm_campaign campaign_name
            ,upper(case when lower(final_utm_channel) like any ('%paid social%','%facebook%', '%instagram%','%ig%','%fb%') then 'Facebook' 
                            when lower(final_utm_channel) like ('%google%') then 'Google' end) channel
            ,sum(total_sales) shopify_revenue 
        from DEEBACO_DB.MAPLEMONK.DEEBACO_DB_SHOPIFY_FACT_ITEMS
        where channel is not null
        group by 1,2,3
    ) b
    
on lower(a.campaign_name) = lower(b.campaign_name) and a.date = b.date and lower(a.channel) = lower(b.channel);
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
            