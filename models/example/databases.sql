{% set post_hook_sql %}{% raw %}
create or replace table DEEBACO_DB.MAPLEMONK.Shopify_UTM_Parameters_fact_item as




select * from DEEBACO_DB.MAPLEMONK.Shopify_deebaco_UTM_Parameters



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
            