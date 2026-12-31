{% set post_hook_sql %}{% raw %}
create or replace table Conscious_chemist_DB.maplemonk.Conscious_chemist_db_sku_master as


with commonskumaster as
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
    Conscious_chemist_DB.maplemonk.easyecom_conscious_chemist_product_master t
qualify row_number() over (partition by upper(replace(SKU,'`','')) order by 1 desc) = 1
)


select   cm.COMMONSKU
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

                select * from CONSCIOUS_CHEMIST_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            