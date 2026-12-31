{% set post_hook_sql %}{% raw %}
create or replace table beastlife-wh-474411.maplemonk.beastlife_flipkart_order_fulfilment_fact_items as

select
  cast(order_date as timestamp) as order_date,
  cast(nullif(replace(order_approval_date, '"', ''), '') as timestamp) as order_approval_date,
  replace(replace(sku, '"', ''), 'sku:', '') as sku,
  order_id as reference_code,
  order_id,
  cast(nullif(order_cancellation_date, '') as timestamp) as cancellation_date,
  replace(cancellation_reason,'_',' ') cancellation_reason,
  cast(nullif(order_ready_for_dispatch_on_date, '') as timestamp) as order_ready_for_dispatch_on_date,
  cast(nullif(dispatch_after_date, '') as timestamp) as manifest_date,
  cast(nullif(dispatch_by_date, '') as timestamp) as dispatch_date,
  case when deliver_by_date in ('N','') then null  else cast(deliver_by_date as date) end as delivery_date,
  case
    when upper(pickup_logistics_partner) like '%cod%' then 'cod'
    else 'prepaid'
  end as payment_mode,
  cast(nullif(order_return_approval_date, '') as timestamp) as return_approval_date,
  cast(nullif(order_service_completion_date, '') as timestamp) as order_service_completion_date,
  return_id,
  replace(return_reason,'_',' ') return_reason,
  replace(return_sub_reason,'_',' ') return_sub_reason,
  replace(order_item_id,'OI:','') order_item_id,
  replace(product_title, '"', '') as product_name,
  fulfilment_type,
  fulfilment_source,
  replace(order_item_status,'_',' ') order_item_status,
  replace(delivery_tracking_id, 'DTr:', '') as fk_awb,
  replace(replace(pickup_logistics_partner,'-cod',''),'-prepaid','') as courier
from beastlife-wh-474411.maplemonk.flipkart_seller_beast_life_orders
qualify row_number() over (partition by order_id,order_item_id order by return_approval_date desc) = 1
;

create or replace table maplemonk.flipkart_Seller_beastlife_sales_flattened as

SELECT
  JSON_VALUE(_airbyte_data, '$."Customer_s Billing State"') AS Customer_Billing_State,
  JSON_VALUE(_airbyte_data, '$."CGST Amount"') AS CGST_Amount,
  JSON_VALUE(_airbyte_data, '$."Customer_s Delivery State"') AS Customer_Delivery_State,
  JSON_VALUE(_airbyte_data, '$."CST Amount"') AS CST_Amount,
  JSON_VALUE(_airbyte_data, '$."Total TCS Deducted"') AS Total_TCS_Deducted,
  JSON_VALUE(_airbyte_data, '$."Product Title/Description"') AS Product_Title_Description,
  JSON_VALUE(_airbyte_data, '$."Price before discount"') AS Price_before_discount,
  JSON_VALUE(_airbyte_data, '$."Price after discount (Price before discount-Total discount)"') AS Price_after_discount__Price_before_discount_Total_discount,
  JSON_VALUE(_airbyte_data, '$."TCS IGST Rate"') AS TCS_IGST_Rate,
  JSON_VALUE(_airbyte_data, '$."Warehouse ID"') AS Warehouse_ID,
  JSON_VALUE(_airbyte_data, '$."TDS Rate"') AS TDS_Rate,
  JSON_VALUE(_airbyte_data, '$."Shipping Charges"') AS Shipping_Charges,
  JSON_VALUE(_airbyte_data, '$."TCS CGST Rate"') AS TCS_CGST_Rate,
  JSON_VALUE(_airbyte_data, '$."Type of tax"') AS Type_of_tax,
  JSON_VALUE(_airbyte_data, '$."TCS IGST Amount"') AS TCS_IGST_Amount,
  JSON_VALUE(_airbyte_data, '$."Buyer Invoice Date"') AS Buyer_Invoice_Date,
  JSON_VALUE(_airbyte_data, '$."Is Shopsy Order?"') AS Is_Shopsy_Order,
  JSON_VALUE(_airbyte_data, '$."Seller Share"') AS Seller_Share,
  JSON_VALUE(_airbyte_data, '$."Taxable Value (Final Invoice Amount -Taxes)"') AS Taxable_Value__Final_Invoice_Amount_Taxes,
  JSON_VALUE(_airbyte_data, '$."HSN Code"') AS HSN_Code,
  JSON_VALUE(_airbyte_data, '$."Luxury Cess Amount"') AS Luxury_Cess_Amount,
  JSON_VALUE(_airbyte_data, '$."FSN"') AS FSN,
  JSON_VALUE(_airbyte_data, '$."Customer_s Billing Pincode"') AS Customer_Billing_Pincode,
  JSON_VALUE(_airbyte_data, '$."Order ID"') AS Order_ID,
  JSON_VALUE(_airbyte_data, '$."Fulfilment Type"') AS Fulfilment_Type,
  JSON_VALUE(_airbyte_data, '$."Total Discount"') AS Total_Discount,
  JSON_VALUE(_airbyte_data, '$."Usual Price"') AS Usual_Price,
  JSON_VALUE(_airbyte_data, '$."Event Type"') AS Event_Type,
  JSON_VALUE(_airbyte_data, '$."IGST Amount"') AS IGST_Amount,
  JSON_VALUE(_airbyte_data, '$."CGST Rate"') AS CGST_Rate,
  JSON_VALUE(_airbyte_data, '$."VAT Amount"') AS VAT_Amount,
  JSON_VALUE(_airbyte_data, '$."TCS CGST Amount"') AS TCS_CGST_Amount,
  JSON_VALUE(_airbyte_data, '$."IRN"') AS IRN,
  JSON_VALUE(_airbyte_data, '$."Buyer Invoice Amount"') AS Buyer_Invoice_Amount,
  JSON_VALUE(_airbyte_data, '$."Order Shipped From (State)"') AS Order_Shipped_From__State,
  JSON_VALUE(_airbyte_data, '$."Bank Offer Share"') AS Bank_Offer_Share,
  JSON_VALUE(_airbyte_data, '$."Business Name"') AS Business_Name,
  JSON_VALUE(_airbyte_data, '$."Customer_s Delivery Pincode"') AS Customer_Delivery_Pincode,
  JSON_VALUE(_airbyte_data, '$."Item Quantity"') AS Item_Quantity,
  JSON_VALUE(_airbyte_data, '$."Beneficiary Name"') AS Beneficiary_Name,
  JSON_VALUE(_airbyte_data, '$."SGST Rate (or UTGST as applicable)"') AS SGST_Rate__or_UTGST_as_applicable,
  JSON_VALUE(_airbyte_data, '$."Order Date"') AS Order_Date,
  JSON_VALUE(_airbyte_data, '$."Buyer Invoice ID"') AS Buyer_Invoice_ID,
  JSON_VALUE(_airbyte_data, '$."Business GST Number"') AS Business_GST_Number,
  JSON_VALUE(_airbyte_data, '$."IGST Rate"') AS IGST_Rate,
  JSON_VALUE(_airbyte_data, '$."Final Invoice Amount (Price after discount+Shipping Charges)"') AS Final_Invoice_Amount__Price_after_discount_Shipping_Charges,
  JSON_VALUE(_airbyte_data, '$."TCS SGST Amount"') AS TCS_SGST_Amount,
  JSON_VALUE(_airbyte_data, '$."SGST Amount (Or UTGST as applicable)"') AS SGST_Amount__Or_UTGST_as_applicable,
  JSON_VALUE(_airbyte_data, '$."Order Item ID"') AS Order_Item_ID,
  JSON_VALUE(_airbyte_data, '$."CST Rate"') AS CST_Rate,
  JSON_VALUE(_airbyte_data, '$."Luxury Cess Rate"') AS Luxury_Cess_Rate,
  JSON_VALUE(_airbyte_data, '$."IMEI"') AS IMEI,
  JSON_VALUE(_airbyte_data, '$."Order Type"') AS Order_Type,
  JSON_VALUE(_airbyte_data, '$."VAT Rate"') AS VAT_Rate,
  JSON_VALUE(_airbyte_data, '$."TCS SGST Rate"') AS TCS_SGST_Rate,
  JSON_VALUE(_airbyte_data, '$."Seller GSTIN"') AS Seller_GSTIN,
  JSON_VALUE(_airbyte_data, '$."Order Approval Date"') AS Order_Approval_Date,
  JSON_VALUE(_airbyte_data, '$."TDS Amount"') AS TDS_Amount,
  JSON_VALUE(_airbyte_data, '$."SKU"') AS SKU,
  JSON_VALUE(_airbyte_data, '$."Event Sub Type"') AS Event_Sub_Type
  from maplemonk._airbyte_raw_flipkart_seller_beast_life_sales
  qualify dense_rank() over(partition by JSON_VALUE(_airbyte_data, '$."Order ID"'), JSON_VALUE(_airbyte_data, '$."Order Item ID"'), JSON_VALUE(_airbyte_data, '$."Event Type"'), JSON_VALUE(_airbyte_data, '$."Event Sub Type"')  order by TIMESTAMP_TRUNC(_airbyte_emitted_at, SECOND) desc) = 1
  ;

create or replace table maplemonk.beastlife_flipkart_fact_items as

with

sale as (
  select *,
         row_number() over (partition by Order_ID, Order_Item_ID order by Buyer_Invoice_Date, Order_Date) as item_rn
  from maplemonk.flipkart_Seller_beastlife_sales_flattened
  where lower(Event_Sub_Type) = 'sale'
),

ev as (
  select
    Order_ID,
    Order_Item_ID,
    sum(if(lower(Event_Sub_Type) = 'return',              abs(ifnull(safe_cast(Item_Quantity as float64),0)), 0)) as return_qty,
    sum(if(lower(Event_Sub_Type) = 'return',              abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)), 0)) as return_amount,
    sum(if(lower(Event_Sub_Type) = 'return cancellation', abs(ifnull(safe_cast(Item_Quantity as float64),0)), 0)) as return_cancel_qty,
    sum(if(lower(Event_Sub_Type) = 'return cancellation', abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)), 0)) as return_cancel_amount,
    sum(if(lower(Event_Sub_Type) = 'cancellation',        abs(ifnull(safe_cast(Item_Quantity as float64),0)), 0)) as cancel_qty,
    sum(if(lower(Event_Sub_Type) = 'cancellation',        abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)), 0)) as cancel_amount
  from maplemonk.flipkart_Seller_beastlife_sales_flattened
  where lower(Event_Sub_Type) <> 'sale'
  group by 1, 2
),

base as (
  select
    s.*,
    f.delivery_date            as f_delivery_date,
    f.cancellation_date        as f_cancellation_date,
    f.manifest_date            as f_manifest_date,
    f.dispatch_date            as f_dispatch_date,
    f.return_approval_date     as f_return_approval_date,
    f.return_reason            as f_return_reason,
    f.return_sub_reason        as f_return_sub_reason,
    f.order_service_completion_date as f_order_service_completion_date,
    f.order_item_status        as f_order_item_status,
    f.return_id                as f_return_id,
    f.fulfilment_type          as f_fulfilment_type,
    f.fulfilment_source        as f_fulfilment_source,
    f.cancellation_reason      as f_cancellation_reason,
    f.payment_mode             as f_payment_mode,
    f.courier                  as f_courier,
    f.fk_awb                   as f_fk_awb,
    if(s.item_rn = 1, e.return_qty, 0)            as return_qty,
    if(s.item_rn = 1, e.return_amount, 0)         as return_amount,
    if(s.item_rn = 1, e.return_cancel_qty, 0)     as return_cancel_qty,
    if(s.item_rn = 1, e.return_cancel_amount, 0)  as return_cancel_amount,
    if(s.item_rn = 1, e.cancel_qty, 0)            as cancel_qty,
    if(s.item_rn = 1, e.cancel_amount, 0)         as cancel_amount,

    ifnull(safe_cast(nullif(s.IGST_Amount,'-') as float64),0)
      + ifnull(safe_cast(nullif(s.CGST_Amount,'-') as float64),0)
      + ifnull(safe_cast(nullif(s.SGST_Amount__Or_UTGST_as_applicable,'-') as float64),0) as gst_amount,
    safe_cast(s.Taxable_Value__Final_Invoice_Amount_Taxes as float64) as taxable_value
  from sale s
  left join maplemonk.beastlife_flipkart_order_fulfilment_fact_items f
         on f.order_id = s.order_id and f.order_item_id = s.order_item_id
  left join ev e
         on e.Order_ID = s.Order_ID and e.Order_Item_ID = s.Order_Item_ID
)

select
        case when Fulfilment_Type = 'NON_FBF' then 'Flipkart NON-FBF' else 'Flipkart FBF' end as shop_name,
        order_id,
        order_id as order_name,
        NULL as customer_id,
        NULL as phone,
        HSN_Code,
        order_type as payment_type,
        cast(NULL as string) as tags,
        Order_Item_ID as line_item_id,
        cast(replace(replace(sku,'"',''),'SKU:','') as string) as SKU,
        replace(FSN,'"','') as product_id,

        Event_Type,
        Event_Sub_Type,
        item_rn,
        case when return_amount - return_cancel_amount > 0 then 1 else 0 end as is_refund,
        case when cancel_amount > 0 then 1 else 0 end as is_cancelled,
        return_qty - return_cancel_qty as return_quantity_net,
        return_amount - return_cancel_amount as return_amount_net,
        return_qty, return_amount, return_cancel_qty, return_cancel_amount,
        cancel_qty, cancel_amount,

        case when cancel_amount > 0 then 'CANCELLED' when return_amount - return_cancel_amount > 0 then 'RETURNED' when return_cancel_amount > 0 then 'RETURN CANCELLED (KEPT)' else 'SOLD' end as event_status,

        cast(NULL as string) as city,
        case when Customer_Delivery_State = '-'  then (case when Customer_Billing_State = '-' then null else Customer_Billing_State end) else Customer_Delivery_State end as state,
        case when Customer_Delivery_Pincode = '-'  then (case when Customer_Billing_Pincode = '-' then null else Customer_billing_Pincode end) else Customer_Delivery_Pincode end as pincode,
        replace(Product_Title_Description,'"','') as PRODUCT_NAME,
        cast(Null as string) as category,
        safe_cast(left(order_date,10) as date) order_date,
        safe_cast(left(Buyer_Invoice_Date, 10) as date) invoice_Date,
        f_delivery_date as delivery_date,
        f_cancellation_date as cancellation_date,
        f_manifest_date as manifest_date,
        f_dispatch_date as dispatch_date,
        f_return_approval_date as return_approval_date,
        f_return_reason as return_reason,
        f_return_sub_reason as return_sub_reason,
        f_order_service_completion_date as order_service_completion_date,

        case
          when cancel_amount > 0 then 'CANCELLED'
          when return_amount - return_cancel_amount > 0 then 'RETURNED'
          when f_order_item_status = 'DELIVERED' then 'DELIVERED'
          else cast(null as string)
        end as order_item_status,
        f_order_item_status as orders_table_status,
        f_return_id as return_id,
        f_fulfilment_type as fulfilment_type,
        f_fulfilment_source as fulfilment_source,
        f_cancellation_reason as cancellation_reason,
        f_payment_mode as payment_mode,

        CAST(NULLIF(tds_rate, '-') AS FLOAT64) AS tds_rate,
        CAST(NULLIF(VAT_Rate, '-') AS FLOAT64) AS VAT_Rate,
        CAST(NULLIF(CGST_Rate, '-') AS FLOAT64) AS CGST_Rate,
        CAST(NULLIF(IGST_Rate, '-') AS FLOAT64) AS IGST_Rate,
        CAST(NULLIF(CST_Amount, '-') AS FLOAT64) AS CST_Amount,
        CASE WHEN TDS_Amount NOT IN ('NA', '-') THEN CAST(TDS_Amount AS FLOAT64) ELSE NULL END AS TDS_Amount,
        CAST(NULLIF(VAT_Amount, '-') AS FLOAT64) AS VAT_Amount,
        CAST(NULLIF(CGST_Amount, '-') AS FLOAT64) AS CGST_Amount,
        CAST(NULLIF(IGST_Amount, '-') AS FLOAT64) AS IGST_Amount,
        CAST(NULLIF(Type_of_tax, '-') AS FLOAT64) AS Type_of_tax,

        case when Usual_Price <> 'NA' and Usual_Price <> 'false' then cast(Usual_Price as float64) else null end as Usual_Price,
        Seller_GSTIN,
        abs(ifnull(cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)) as line_item_sales,
        abs(ifnull(cast(Shipping_Charges as float64),0)) as shipping_price,
        abs(ifnull(cast(Item_Quantity as float64),0)) as quantity,

        gst_amount as tax,
        abs(ifnull(safe_cast(Total_TCS_Deducted as float64),0)) as tcs_amount,
        taxable_value,

        safe_divide(gst_amount, taxable_value) as overall_tax_rate,

        abs(ifnull(cast(Total_Discount as float64),0)) as discount,

        safe_divide(abs(ifnull(cast(Total_Discount as float64),0)), 1 + ifnull(safe_divide(gst_amount, taxable_value),0)) as discount_before_tax,
        safe_divide(abs(ifnull(cast(Price_before_discount as float64),0)), 1 + ifnull(safe_divide(gst_amount, taxable_value),0)) as gross_sales_before_tax,

        abs(ifnull(cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)) as total_sales,
        case when Is_Shopsy_Order <> '0.1' and cast(Is_Shopsy_Order as bool) = true then 'Shopsy Order' else 'Flipkart Order' end as Order_Channel,
        Beneficiary_Name as name,
        cast(null as string) as email,
        Order_Shipped_From__State as Order_Shipped_From_State,
        Warehouse_ID,
        Business_Name,
        f_courier as courier,
        f_fk_awb as fk_awb
from base;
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
            