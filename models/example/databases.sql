{% set post_hook_sql %}{% raw %}
create or replace table MSR_DB.MAPLEMONK.Shopify_UTM_Parameters_fact_item as




select * from MSR_DB.MAPLEMONK.Shopify_ggiysi_new_UTM_Parameters




      UNION


select * from MSR_DB.MAPLEMONK.Shopify_uircrt_ra_UTM_Parameters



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

                select * from MSR_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            