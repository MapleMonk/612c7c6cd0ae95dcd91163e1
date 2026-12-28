{% set post_hook_sql %}{% raw %}
Create or replace table DEEBACO_DB.MAPLEMONK.DEEBACO_amazon_ads_campaign_details as 

select distinct CAMPAIGNID
       ,name as campaignname
       ,targetingtype
       ,cast(null as string) as costtype

from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_AMAZON_ADS_sponsored_product_campaigns_v3_mm

union all

select distinct campaignid 
        ,name 
        ,cast(null as string) as targetingtype
       ,cast(null as string) as costtype
   from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_brands_campaigns

   union all

select distinct campaignid
            ,name
            ,cast(null as string) as targetingtype
            ,COSTTYPE 
     from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_display_campaigns
;



Create or replace table DEEBACO_DB.MAPLEMONK.DEEBACO_amazon_ads_adgroup_details as 

select distinct adgroupid
       ,upper(name) as adgroupname
       ,campaignid
       ,cast(null as string) as creativetype
       ,cast(null as string) as bidoptimization
from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_brands_ad_groups

union all

select distinct adgroupid
       ,upper(name) as adgroupname
       ,campaignid
       ,cast(null as string) as creativetype
       ,cast(null as string) as bidoptimization
       from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_product_ad_groups

union all       

select distinct adgroupid
       ,upper(name) as adgroupname
       ,campaignid
       ,creativetype
       ,upper(bidoptimization) as bidoptimization
 from   DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_display_ad_groups
;



Create or replace table DEEBACO_DB.MAPLEMONK.DEEBACO_amazon_ads_ad_details as 

select distinct adid
      ,upper(name) as adname 
      ,adgroupid
      ,campaignid 
      ,landingpage:pageType::string as landingpage 
    from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_brands_ads_v4_mm

union all

select distinct  adid
      ,upper(asin) as asin 
      ,adgroupid
      ,campaignid 
      ,'PRODUCT' landingpage 
      from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_product_ads
union all

select distinct adid
      ,upper(asin) as asin 
      ,adgroupid
      ,campaignid 
      ,'PRODUCT' landingpage  from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_display_product_ads
;


Create or replace table DEEBACO_DB.MAPLEMONK.DEEBACO_amazon_ads_targeting_details as 

SELECT 
  targetid,
  adgroupid,
  campaignid,
  LISTAGG(targeting_type, ',') WITHIN GROUP (ORDER BY targeting_type ASC) AS targeting_type,
  LISTAGG(targeting_value, ',') WITHIN GROUP (ORDER BY targeting_type ASC) AS targeting_value
FROM (
      SELECT 
      targetid,
      adgroupid,
      campaignid,
      f.value:type::string AS targeting_type,
      f.value:value::string AS targeting_value
    FROM 
      DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_display_targetings,
      LATERAL FLATTEN(input => PARSE_JSON(expression)) f
)
GROUP BY 1,2,3


union all

SELECT 
  targetid,
  adgroupid,
  campaignid,
  LISTAGG(targeting_type, ',') WITHIN GROUP (ORDER BY targeting_type ASC) AS targeting_type,
  LISTAGG(targeting_value, ',') WITHIN GROUP (ORDER BY targeting_type ASC) AS targeting_value
FROM (
      SELECT 
      targetid,
      adgroupid,
      campaignid,
      f.value:type::string AS targeting_type,
      f.value:value::string AS targeting_value
    FROM 
      DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_product_targetings_v3_mm,
      LATERAL FLATTEN(input => PARSE_JSON(expression)) f
)
GROUP BY 1,2,3

;

Create or replace table DEEBACO_DB.MAPLEMONK.DEEBACO_amazon_ads_keyword_details as 

select distinct  keywordid
       ,upper(keywordtext) as keywordtext
       ,adgroupid
       ,campaignid
       ,upper(matchtype) matchtype from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_brands_keywords

union all

select distinct  keywordid
       ,upper(keywordtext) as keywordtext
       ,adgroupid
       ,campaignid
       ,cast(null as string) matchtype from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_sponsored_product_keywords
;

Create or replace table DEEBACO_DB.MAPLEMONK.DEEBACO_amazon_ads_profile_details as 

select profileid
      ,accountinfo:name::string ProfileName
      ,accountinfo:id::String SELLERID
      ,upper(accountinfo:type::string) ACCOUNTYPE
      ,countryCode
      ,TIMEZONE
from DEEBACO_DB.MAPLEMONK.Amazon_Advertisement_DEEBACO_Amazon_Ads_profiles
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

                select * from DEEBACO_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            