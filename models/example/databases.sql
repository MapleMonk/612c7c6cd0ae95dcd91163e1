{% set post_hook_sql %}{% raw %}
create or replace table  JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS as 
      with 
      orders as 
      (
            select *
            from (
            select *,row_number()over(partition by order_id,invoice_id order by last_update_date desc) as rw from  JLT_DB.MAPLEMONK.EasyEcom_JLT_Easyecom_CUSTOMER_ORDERS c 
      ) a
      where rw =1
      ),

      first_order as
      (
            select *
            from (
            select *,row_number()over(partition by contact_num order by order_date asc) as rw from  JLT_DB.MAPLEMONK.EasyEcom_JLT_Easyecom_CUSTOMER_ORDERS c 
      ) a
      where rw =1
      ),

      pick_up_dates as 
      (
        select * 
            from
                (select  o.ORDER_ID,
                          A.Value:suborder_id Suborder_id,
                          o.invoice_id,
                          o.reference_code,
                          o.shipping_history,
                          
                        coalesce(try_to_timestamp(B.value:time::varchar, 'DD Mon YYYY, HH24:MI'),
         try_to_timestamp(B.value:time::varchar)) picked_up_time
,row_number() over (partition by A.Value:suborder_id
                    order by coalesce(try_to_timestamp(B.value:time::varchar, 'DD Mon YYYY, HH24:MI'),
                                      try_to_timestamp(B.value:time::varchar))) rw

                    from orders o ,LATERAL FLATTEN (INPUT => o.SUBORDERS) A, LATERAL FLATTEN (INPUT => parse_json(o.shipping_history)) B
                    where lower(B.value:status) like any ('picked up', 'pickupdone')
            )
            where rw =1

      ),

       intransit_dates as 
      (
     
            select * 
            from 
            (select  o.ORDER_ID,
                  A.Value:suborder_id Suborder_id,
                  o.invoice_id,
                  o.reference_code,
                  o.shipping_history,

                    coalesce(try_to_timestamp(B.value:time::varchar, 'DD Mon YYYY, HH24:MI'),
         try_to_timestamp(B.value:time::varchar)) intransit_time
,row_number() over (partition by A.Value:suborder_id
                    order by coalesce(try_to_timestamp(B.value:time::varchar, 'DD Mon YYYY, HH24:MI'),
                                      try_to_timestamp(B.value:time::varchar))) rw

            from orders o ,LATERAL FLATTEN (INPUT => o.SUBORDERS) A, LATERAL FLATTEN (INPUT => parse_json(o.shipping_history)) B
            where lower(B.value:status) like any ('in transit', '%arrivedat%')
            ) where rw = 1

      ),

     delivery_dates as 
      (
     
            select * 
            from 
            (select  o.ORDER_ID,
                  A.Value:suborder_id Suborder_id,
                  o.invoice_id,
                  o.reference_code,
                  o.shipping_history,

                  coalesce(try_to_timestamp(B.value:time::varchar, 'DD Mon YYYY, HH24:MI'),
         try_to_timestamp(B.value:time::varchar)) delivered_time
,row_number() over (partition by A.Value:suborder_id
                    order by coalesce(try_to_timestamp(B.value:time::varchar, 'DD Mon YYYY, HH24:MI'),
                                      try_to_timestamp(B.value:time::varchar))) rw

            from orders o ,LATERAL FLATTEN (INPUT => o.SUBORDERS) A, LATERAL FLATTEN (INPUT => parse_json(o.shipping_history)) B
            where lower(B.value:status) like 'delivered'
            ) where rw = 1

      )


      select
            pincode,
            s.source_pincode,
            upper(Marketplace) as SHOP_NAME,
            carrier_id,
            upper(courier) as courier,
            upper(customer_name) customer_name,
            email,
            contact_num,
            upper(MARKETPLACE) marketplace,
            MARKETPLACE_ID,
            s.ORDER_ID,
            s.Suborder_id,
            s.invoice_id,
            s.reference_code,
  s.Marketplace_LineItem_ID,
            manifest_date,
            shipping_Last_update_date shipping_last_update_date,
   case when lower(shipping_status) = 'delivered' then shipping_last_update_date end as Delivered_Date,
            upper(shipping_status) shipping_status,
   awb,
            replace(s.SKU, '"','') SKU,
            upper(replace(sku_type, '"','')) sku_type,
            PRODUCT_ID,
            upper(replace(PRODUCTNAME, '"','')) PRODUCTNAME,
            CURRENCY,
            IS_REFUND,
            upper(City) City,
            upper(State) State,
            upper(order_status) order_Status,
            ORDER_Date,
            SHIPPING_PRICE,
            number_of_products_in_combo,
            suborder_quantity,
            shipped_quantity,
            returned_quantity,
            cancelled_quantity,
            return_sales,
            cancel_sales,
            Tax,
            suborder_mrp,
            upper(replace(s.category, '"','')) category,
            discount,
            selling_price,
            coalesce(suborder_mrp,0)*suborder_quantity as mrp_sales,
            case when (mrp_sales is null or mrp_sales<selling_price) then discount else mrp_sales-selling_price end Discount_MRP,
            new_customer_flag,
            new_customer_flag_month,
            upper(Warehouse_Name) Warehouse_name,
            Days_in_Shipment,
            upper(Channel) Channel,
            upper(payment_mode) Payment_mode,
            import_date,
            last_update_date,
            pd.picked_up_time,
            id.intransit_time,
            dd.delivered_time,
            NULL as mapped_sub_category,
            upper(p.name) as mapped_product_name,
            upper(p.category) as mapped_Category,
            upper(p.size) as size,
            p.color,
            p.mrp * suborder_quantity as mrp,
            p.cogs,
            p.tax_rate as sku_tax_rate,
            p.product_image_url,
            p.product_type,
            p.commonsku
      from
      (
            select
                  o.PIN_CODE as pincode,
                  o.MARKETPLACE as SHOP_NAME,
                  o.carrier_id,
                  o.courier,
                  o.customer_name,
                  o.email,
                  o.contact_num,
                  o.MARKETPLACE,
                  o.MARKETPLACE_ID,
                  o.ORDER_ID,
                  A.Value:suborder_id Suborder_id,
                  o.invoice_id,
                  o.reference_code,
                  o.manifest_date,
                  o.shipping_Last_update_date shipping_last_update_date,
                  o.shipping_status,
   o.awb_number awb,
                  A.Value:marketplace_sku as sku,
                  A.value:sku as master_sku,
                  A.Value:sku_type sku_type,
                  A.Value:product_id PRODUCT_ID,
   A.Value:suborder_num Marketplace_LineItem_ID,
                  A.Value:productName PRODUCTNAME,
                  case when o.pickup_country='India' then 'INR' end as CURRENCY,
                  case when A.Value:returned_quantity::int >0 then 1 else 0 end as IS_REFUND,
                  upper(o.CITY::varchar) City,
                  upper(o.STATE::varchar) State,
                  o.order_status,
                  o.ORDER_Date as ORDER_Date,
                  ifnull(A.Value:total_shipping_charge::float,0) as SHIPPING_PRICE,
                  A.Value:item_quantity::int as number_of_products_in_combo,
                  A.Value:suborder_quantity::int suborder_quantity,
                  A.Value:shipped_quantity::int shipped_quantity,
                  A.Value:returned_quantity::int returned_quantity,
                  A.Value:cancelled_quantity::int cancelled_quantity,
                  case when try_to_double(replace(A.Value:selling_price,'"','')) is null then A.Value:mrp::float
                        when replace(A.Value:selling_price,',','') is null then 0 
                        else replace(replace(A.Value:selling_price,',',''),'"','')::float end selling_price,
                  case when returned_quantity > 0 then selling_price*returned_quantity/A.Value:item_quantity end as return_sales,
                  case when cancelled_quantity > 0 then selling_price end cancel_sales,
                  ifnull(A.Value:tax::float,0) Tax,
                  A.Value:mrp::float as suborder_mrp,
                  A.Value:category category,
                  -1*(coalesce(o.total_discount*(case when selling_price=0 then 1 else selling_price end/case when sum(selling_price)over (partition by o.order_id) = 0 then 1 else sum(selling_price)over (partition by o.order_id) end ),0)::float) as discount ,
                  case when fo.order_id = o.order_id then 'New' else 'Repeat' end as new_customer_flag,
                  case when date_trunc('month',fo.order_date::date) = date_trunc('month',o.order_date::date) then 'New' else 'Repeat' end as new_customer_flag_month,
                  o.company_name as Warehouse_Name,
                  case when o.shipping_STATUS in ('In Transit', 'Shipment Created') then datediff(day,date(o.ORDER_Date), getdate())
                        when o.shipping_STATUS in ('Delivered','Delivered To Origin') then datediff(day,date(o.ORDER_Date),date(o.shipping_Last_update_date)) end::int as Days_in_Shipment,
                  o.marketplace as Channel,
                  o.payment_mode,
                  o.import_date,
                  o.last_update_date,
                  o.pickup_pin_code source_pincode,
                  row_number() over (partition by A.Value:suborder_id order by o.last_update_date desc) rw
            from orders o 
            left join first_order fo
            on fo.contact_num = o.contact_num
            ,LATERAL FLATTEN (INPUT => o.SUBORDERS)A    

      ) s

      left join pick_up_dates pd
      on pd.Suborder_id = s.suborder_id

      left join intransit_dates id
      on id.Suborder_id = s.suborder_id

      left join delivery_dates dd
      on dd.Suborder_id = s.suborder_id

      left join (select * 
                from (select  product_name as name, 
                              category, 
                              size,
                              color,
                              mrp,
                              cost as cogs,
                              tax_rate,
                              product_image_url, 
                              product_type,
                              commonsku,
                              row_number()over (partition by commonsku order by length(ifnull(commonsku,'')) desc) rw
                      from jlt_db.maplemonk.jlt_db_sku_master 
                      )
                where rw = 1
          )    p 
      on lower(s.master_sku) = lower(p.commonsku)

where s.rw = 1 ;



create or replace table jlt_db.maplemonk.jlt_db_easyecom_returns_intermediate as
 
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
  from jlt_db.maplemonk.EasyEcom_jlt_easyecom_returns_report
 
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
  from jlt_db.maplemonk.EasyEcom_jlt_easyecom_pending_returns_report epr
)
select r.*
from returns r
qualify row_number() over (partition by reference_code, saleorderitemcode order by return_date desc) = 1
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
            