{% set post_hook_sql %}{% raw %}
create or replace table maplemonk.goodtribe_cod_disbursement_fact_items as 

with easyecom_orders as (
  select
    trim(replace(reference_code, '#', '')) as reference_code,
    upper(trim(replace(awb_no, '`', ''))) as awb,
    max(payment_mode) as payment_mode,
    max(safe_cast(left(order_date, 10) as date)) as order_date,
    max(safe_cast(left(invoice_date, 10) as date)) as invoice_date,
    max(coalesce(safe_cast(collectible_amount as float64), 0)) as collectible_amount 
  from `goodtribe-wh.maplemonk.easyecom_tax_sales_dedup`
  where MP_Name = 'Shopify'
    and payment_mode = 'COD'
    and not(upper(reference_code) like '%SHORTPICKED%')
  group by 1, 2
),

sales_consolidated as (
  select
    trim(replace(reference_code, '#', '')) as reference_code,
    upper(trim(replace(awb, '`', ''))) as awb,
    max(courier) as courier_partner,
    max(delivered_date) as delivered_date,
    max(oms_order_status) as oms_order_status,
    max(shipping_status) as shipping_status
  from maplemonk.goodtribe_wh_sales_consolidated
  group by 1, 2
),

tax_report_cod_orders as (
  select
    a.reference_code,
    a.awb,
    b.courier_partner,
    a.payment_mode,
    b.delivered_date,
    b.oms_order_status,
    b.shipping_status,
    a.order_date,
    a.invoice_date,
    a.collectible_amount
  from easyecom_orders a
  left join sales_consolidated b
    on b.reference_code = a.reference_code
   and b.awb = a.awb
),

cod_reports_union as
(
  select 'Delhivery' as courier_source,
         cast(Waybill_Number as string) awb,
         cast(Order_Number as string) as order_number,
         parse_date('%d%b%Y',regexp_replace(regexp_extract(_ab_source_file_url, r'\d{1,2}[a-zA-Z]+\d{4}'), r'(\d{1,2})([a-zA-Z]{3})[a-zA-Z]*(\d{4})', r'\1\2\3')) as disbursement_date,
         cast(Amount_Payable as float64) as order_value,
         cast(COD_Amount as float64) as cod_amount_paid 
  from `maplemonk.s3_cod_disbursement_delhivery_data`

  qualify row_number() over (partition by Waybill_Number,Order_Number order by 2 desc, 1 desc) = 1

  union all

  select 'Shiprocket' as courier_source,
        upper(trim(AWB)) as awb,
        split(cast(Order_Id as string), '_')[offset(0)] as order_number,
        coalesce(
          safe.parse_date('%Y-%m-%d', split(trim(Remittance_Date), ' ')[safe_offset(0)]),
          safe.parse_date('%d/%m/%y', split(trim(Remittance_Date), ' ')[safe_offset(0)]),
          safe.parse_date('%d/%m/%Y', split(trim(Remittance_Date), ' ')[safe_offset(0)])
        ) as disbursement_date,
        case when Order_Value <> '' then cast(Order_Value as float64) else null end as order_value,
        case when Order_Value <> '' then cast(Order_Value as float64) else null end as cod_amount_paid
  from maplemonk.s3_cod_disbursement_shiprocket_data
  where nullif(awb, '') is not null 
  qualify row_number() over (partition by upper(trim(AWB)), Order_Id order by 2 desc, 1 desc) = 1

   union all

  (select 'BlueDart' as courier_source,
         upper(trim(CRTOAWBNO)) as awb,
         split(CCRCRDREF,'_')[offset(0)] as order_number,
         case when trim(ifnull(Receipt_date, '')) = '' then null else cast(parse_date('%d/%m/%y', Receipt_Date) as date) end as disbursement_date,
         case when trim(ifnull(nullif(NCUSTPAYAMT,'-'),'')) = '' then null else cast(replace(replace(replace(NCUSTPAYAMT,'(',''),')',''),',','') as float64) end as order_value,
         case when trim(ifnull(nullif(NCUSTPAYAMT,'-'),'')) = '' then null else cast(replace(replace(replace(NCUSTPAYAMT,'(',''),')',''),',','') as float64) end as cod_amount_paid
  from maplemonk.s3_bluedart_cod_disbursement_data 
  qualify row_number() over (partition by upper(trim(CRTOAWBNO)),
                                          split(CCRCRDREF,'_')[offset(0)] 
                            order by 2 desc, 1 desc) = 1
  union all

  select 'BlueDart' as courier_source,
         upper(trim(AwbNo)) as awb,
         split(coalesce(Order_ID,json_extract_scalar(_ab_additional_properties,'$.CustOrderRefNo')),'_')[offset(0)] as order_number,
         PARSE_DATE('%d_%m_%y', REGEXP_EXTRACT(_ab_source_file_url, r'/(\d{2}_\d{2}_\d{2})\s')) as disbursement_date,
         coalesce(case when trim(ifnull(nullif(Amount,'-'),'')) = '' then null 
                       else cast(replace(replace(replace(Amount,'(',''),')',''),',','') as float64) end
                       ,
                       cast(replace(json_extract_scalar(_ab_additional_properties,'$.CustPayAmt'),',','') as float64)) as order_value,
         coalesce(case when trim(ifnull(nullif(Amount,'-'),'')) = '' then null 
                       else cast(replace(replace(replace(Amount,'(',''),')',''),',','') as float64) end
                       ,
                       cast(replace(json_extract_scalar(_ab_additional_properties,'$.CustPayAmt'),',','') as float64)) as cod_amount_paid 
  from maplemonk.s3_bluedart_weekly_cod_disbursement_data 
  qualify row_number() over (partition by upper(trim(AwbNo)),
                                          split(Order_ID,'_')[offset(0)] 
                            order by 2 desc, 1 desc) = 1
  )
),

cod_reports_dedup as (
  select *
  from cod_reports_union
  where nullif(awb, '') is not null
  qualify row_number() over (partition by courier_source, awb, order_number order by disbursement_date desc, cod_amount_paid desc) = 1
),

cod_reports as (
  select
    awb,
    max(disbursement_date) as disbursement_date,
    any_value(trim(replace(order_number, '#', ''))) as courier_order_number,
    sum(order_value) as order_value,
    sum(cod_amount_paid) as cod_amount_paid
  from cod_reports_dedup
  group by 1
),

courier_mapping as (
  select
    upper(trim(courier)) as clean_courier,
    final_parent_courier
  from maplemonk.gs_courier_mapping
  qualify row_number() over (partition by upper(trim(courier)) order by final_parent_courier desc) = 1
),

base_ranked as (
  select
    co.*,
    c.final_parent_courier,
    cr.cod_amount_paid as raw_cod_amount_paid,
    cr.order_value as raw_reported_order_value,
    cr.disbursement_date,
    row_number() over (
      partition by coalesce(nullif(co.awb, ''), concat('NO_AWB_', co.reference_code))
      order by
        case when co.reference_code = cr.courier_order_number then 0 else 1 end,
        length(co.reference_code) asc,
        co.collectible_amount desc,
        co.reference_code asc
    ) as awb_row_num
  from tax_report_cod_orders co
  left join cod_reports cr
    on co.awb = cr.awb
   and co.awb != ''
  left join courier_mapping c
    on c.clean_courier = upper(trim(co.courier_partner))
),

base as (
  select
    * except (raw_cod_amount_paid, raw_reported_order_value),
    raw_cod_amount_paid,
    case when awb_row_num = 1 then raw_cod_amount_paid else null end as cod_amount_paid,
    case when awb_row_num = 1 then raw_reported_order_value else null end as reported_order_value,
    cast(round(abs(coalesce(collectible_amount, 0)), 0) as int64) as collectible_whole,
    cast(round(abs(coalesce(case when awb_row_num = 1 then raw_cod_amount_paid end, 0)), 0) as int64) as paid_whole
  from base_ranked
)

select
  * except (collectible_whole, paid_whole, raw_cod_amount_paid, awb_row_num),
  case
    when awb_row_num > 1 and raw_cod_amount_paid is not null
      then 'Covered Under Primary AWB'
    when cod_amount_paid is not null and abs(collectible_whole - paid_whole) <= 1
      then 'Payment Received - Correct'
    when cod_amount_paid is not null and abs(collectible_whole - paid_whole) > 1
      then 'Payment Received - Incorrect'
    when delivered_date is not null and date_diff(current_date(), date(delivered_date), day) >= 7
      then 'Payment Pending'
    when delivered_date is not null and date_diff(current_date(), date(delivered_date), day) < 7
      then 'Delivered (< 7 Days)'
    else 'Not Delivered'
  end as payment_status,
  case
    when awb_row_num = 1 and cod_amount_paid is not null and abs(collectible_whole - paid_whole) > 1
      then collectible_whole - paid_whole
    else 0
  end as claim_amount
from base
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

                select * from maplemonk.INFORMATION_SCHEMA.TABLES
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            