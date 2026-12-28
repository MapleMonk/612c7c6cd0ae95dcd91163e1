{% set post_hook_sql %}{% raw %}
create or replace table XYXX_DB.maplemonk.XYXX_db_easyecom_returns_intermediate as
 
with returns as (
  select
    upper(marketplace) as marketplace,
    coalesce(replace(parent_sku, '`', ''), child_sku) as sku,
    replace(awb_number, '`', '') as awb,
    created_by,
    invoice_id,
    left(order_date,10) as order_date,
    left(return_date,10) as return_date,
    left(invoice_date,10) as invoice_date,
    try_Cast( left(return_initiated_date,10) as date) as return_initiated_date,
    return_type,
    replace(order_number, '`', '') as reference_code,
    replace(order_item_id, '`', '') as saleorderitemcode,
    serial_number,
    credit_note_id,
    invoice_number,
    cast(return_quantity as int) as returned_quantity,
    initiated_reason as return_initiated_reason,
    seller_return_reason,
    channel_return_reason as channel_return_reason,
    inventory_status,
    companyproductid,
    creditnote_number,
    mp_credit_note_no,
    try_Cast(mp_delivered_date as date) mp_delivered_date,
    coalesce(child_product_name, parent_product_name) as product_name,
    try_Cast(left(rto_delivered_date,10) as date) as rto_delivered_date,
    forward_carrier_name,
    reverse_carrier_name,
    case
      when not(total_credit_note_amount in ('') or total_credit_note_amount is null)
      then cast(total_credit_note_amount as float)
    end as total_credit_note_amount
  from XYXX_DB.maplemonk.XYXX_easyecom_returns_report
 
  union all
 
  select
    upper(marketplace) as marketplace,
    sku,
    replace(forward_awb_number, '`', '') as awb,
    created_by,
    invoice_id,
    cast(left(order_date,10) as date) as order_date,
    cast(null as date) as return_date,
    cast(case when left(invoice_date,10) = '' then null else left(invoice_date,10) end as date) as invoice_date,
    cast(case when left(return_initiated_date,10) = '' then null else left(return_initiated_date,10) end as date) as return_initiated_date,
    return_type,
    replace(order_number, '`', '') as reference_code,
    replace(order_item_id, '`', '') as saleorderitemcode,
    cast(null as string) as serial_number,
    cast(null as string) as credit_note_id,
    invoice_number,
    cast(return_quantity as int) as returned_quantity,
    cast(null as string) as return_initiated_reason,
    cast(null as string) as seller_return_reason,
    channel_return_reason as channel_return_reason,
    cast(null as string) as inventory_status,
    companyproductid,
    cast(null as string) as creditnote_number,
    cast(null as string) as mp_credit_note_no,
    cast(case when mp_delivered_date = '' then null else mp_delivered_date end as date) mp_delivered_date,
    product_name,
    cast(null as date) as rto_delivered_date,
    forward_carrier_name,
    reverse_carrier_name,
    null as total_credit_note_amount
  from XYXX_DB.maplemonk.XYXX_easyecom_pending_returns_report epr
)
select r.*
from returns r
qualify row_number() over (partition by reference_code, saleorderitemcode order by return_date desc) = 1
;


CREATE OR REPLACE TABLE XYXX_DB.maplemonk.xyxx_db_easyecom_returns_fact_items AS
SELECT 
    IFNULL(FE.Source, 'NA') AS Marketing_CHANNEL,
    FR.*
FROM XYXX_DB.maplemonk.XYXX_db_easyecom_returns_intermediate FR
LEFT JOIN (
    SELECT DISTINCT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        Source 
    FROM XYXX_DB.maplemonk.XYXX_DB_sales_consolidated
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from XYXX_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            