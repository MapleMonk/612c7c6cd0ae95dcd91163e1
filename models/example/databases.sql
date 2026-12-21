{% set post_hook_sql %}{% raw %}
create or replace table prd_db.beardo.Beardo_kwikengage_campaigns_fact_items as

select to_date(date,'YYYY-MM-DD') as Date,
       case when cost = 'NA' then null else cast(replace(cost,',','') as float) end as Cost,
       case when ctr = 'NA' then null else cast(replace(replace(ctr,',',''),'%','') as float)/100 end as ctr,
       upper(name) as campaign_name,
       case when replace(roas,',','') = 'NA' then null else cast(replace(roas,',','') as float) end as roas,
       cast(replace(Sales,',','') as float) as revenue,
       cast(seen as integer) as seen,
       cast(sent as integer) as sent,
       cast(buyers as integer) as customers,
       cast(clicks as integer) as clicks,
       cast(orders as integer) as orders,
       cast(delivered as integer) as delivered,
       cast(Unsubscribers as integer) as unsubscribers,
       upper(Channel) as channel,
       upper(source) as source,
       'CAMPAIGN INSIGHTS' as report_type
from datalake_db.beardo.Beardo_KE_CAMPAIGN_INSIGHTS

union all

select to_date(date,'YYYY-MM-DD') as Date,
       case when cost = 'NA' then null else cast(replace(cost,',','') as float) end as Cost,
       case when ctr = 'NA' then null else cast(replace(replace(ctr,',',''),'%','') as float)/100 end as ctr,
       upper(name) as campaign_name,
       case when replace(roas,',','') = 'NA' then null else cast(replace(roas,',','') as float) end as roas,
       case when Sales = 'NA' then null else cast(replace(Sales,',','') as float) end as revenue,
       cast(seen as integer) as seen,
       cast(sent as integer) as sent,
       cast(buyers as integer) as customers,
       cast(clicks as integer) as clicks,
       cast(orders as integer) as orders,
       cast(delivered as integer) as delivered,
       cast(Unsubscribers as integer) as unsubscribers,
       upper(Channel) as channel,
       null as source,
       'OTHER AUTOMATIONS' as report_type
from datalake_db.beardo.BEARDO_KE_AUTOMATION_REPORT

union all

select to_date(start_date,'YYYY-MM-DD') as Date,
       case when cost = 'NA' then null else cast(replace(cost,',','') as float) end as Cost,
       case when ctr = 'NA' then null else cast(replace(replace(ctr,',',''),'%','') as float)/100 end as ctr,
       upper(name) as campaign_name,
       case when replace(roas,',','') = 'NA' then null else cast(replace(roas,',','') as float) end as roas,
       cast(replace("Recovered Amount",',','') as float) as revenue,
       cast(seen as integer) as seen,
       cast(sent as integer) as sent,
       cast(buyers as integer) as customers,
       cast(clicks as integer) as clicks,
       cast("Recovered Carts" as integer) as orders,
       cast(delivered as integer) as delivered,
       cast(Unsubscribers as integer) as unsubscribers,
       upper(Channel) as channel,
       null as source,
       'ABANDONED CARTS' as report_type
from datalake_db.beardo.Beardo_KE_ABC_AUTOMATION_REPORT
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

                select * from DATALAKE_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            