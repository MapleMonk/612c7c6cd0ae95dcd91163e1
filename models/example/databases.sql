{% set post_hook_sql %}{% raw %}
create or replace table jlt_db.maplemonk.jlt_db_sku_master as

with listing_master as
(
  select upper(name) MARKETPLACE 
          ,upper(replace(MasterSKU,'`','')) COMMONSKU
          ,upper(replace(Identifier,'`','')) SKU_IDENTIFIER
          ,upper(replace(site_uid,'`','')) product_id
  from JLT_DB.MAPLEMONK.easyecom_jlt_get_marketplace_listing
  where replace(MasterSKU,'`','') <> ''
  qualify row_number() over (partition by upper(name),upper(replace(site_uid,'`','')) order by length(replace(MasterSKU,'`','')) desc) = 1 

),

commonskumaster as
(
select upper(replace(SKU,'`','')) COMMONSKU
        ,PRODUCT_ID
        ,upper(product_name) PRODUCT_NAME
        ,upper(category_name) CATEGORY
        ,upper(SIZE) SIZE
        ,Upper(colour) COLOR
        ,cast(mrp as float) MRP
        ,cast(cost as float) COST
        ,upper(hsn_code) as hsn_code
        ,cast(tax_rate as float) TAX_RATE
        ,cast(created_at as datetime) as created_at
        ,product_type
        ,product_image_url
        ,cast(weight as float) WEIGHT
        ,cast(height as float) HEIGHT
        ,cast(length as float) LENGTH 
FROM
    jlt_db.maplemonk.easyecom_jlt_easyecom_product_master t
qualify row_number() over (partition by upper(replace(SKU,'`','')) order by 1 desc) = 1
)


select lm.MARKETPLACE
        ,lm.product_id
        ,lm.SKU_IDENTIFIER
        ,cm.COMMONSKU
        ,cm.PRODUCT_NAME
        ,cm.CATEGORY
        ,cm.SIZE
        ,cm.COLOR
        ,cm.MRP
        ,cm.COST
        ,cm.hsn_code
        ,cm.TAX_RATE
        ,cm.created_at
        ,cm.product_type
        ,cm.product_image_url
        ,cm.WEIGHT
        ,cm.HEIGHT
        ,cm.LENGTH 
        ,CONCAT('<img src="',cm.product_image_url, '" width="70">') as Image
from commonskumaster cm

left join listing_master lm
on lm.COMMONSKU = cm.COMMONSKU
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

                select * from JLT_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            