{% set post_hook_sql %}{% raw %}
create or replace table qurez-wh.maplemonk.qurez_flipkart_order_fulfilment_fact_items as
 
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
from qurez-wh.maplemonk.qurez_Flipkart_Seller_orders
qualify row_number() over (partition by order_id,order_item_id order by return_approval_date desc) = 1
;
 
 
 
create or replace table maplemonk.flipkart_Seller_qurez_sales_flattened as
 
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
 
  from
 
  maplemonk._airbyte_raw_qurez_Flipkart_Seller_sales
 
  qualify dense_rank() over(partition by JSON_VALUE(_airbyte_data, '$."Order ID"'), JSON_VALUE(_airbyte_data, '$."Order Item ID"'), JSON_VALUE(_airbyte_data, '$."Event Type"'), JSON_VALUE(_airbyte_data, '$."Event Sub Type"')  order by TIMESTAMP_TRUNC(_airbyte_emitted_at, SECOND) desc) = 1
  ;


create or replace table maplemonk.qurez_flipkart_fact_items as 
 
select  case when s.Fulfilment_Type = 'NON_FBF' then 'Flipkart NON-FBF' else 'Flipkart FBF' end as shop_name,
        s.order_id,
        s.order_id order_name,
        NULL as customer_id,
        NULL as phone,
        HSN_Code,
        s.order_type as payment_type,
        cast(NULL as string) as tags,
        s.Order_Item_ID as line_item_id,
        cast(replace(replace(s.sku,'"',''),'SKU:','') as string) as SKU,
        replace(s.FSN,'"','') as product_id,
        case when s.Event_Type = 'Return' then 1 else 0 end as is_refund,
        case when s.Customer_Delivery_State = '-'  then (case when s.Customer_Billing_State = '-' then null else s.Customer_Billing_State end) else s.Customer_Delivery_State end as state,
        case when s.Customer_Delivery_Pincode = '-'  then (case when s.Customer_Billing_Pincode = '-' then null else s.Customer_billing_Pincode end) else s.Customer_Delivery_Pincode end as pincode,
        replace(Product_Title_Description,'"','') as PRODUCT_NAME,
        cast(Null as string) as category,
        safe_cast(left(s.order_date,10) as date) order_date,
        safe_cast(left(s.Buyer_Invoice_Date, 10) as date) invoice_Date,
        f.delivery_date,
        f.cancellation_date,
        f.manifest_date,
        f.dispatch_date,
        f.return_approval_date,
        f.return_reason,
        f.return_sub_reason,
        f.order_service_completion_date,
        f.order_item_status,
        f.return_id,
        f.fulfilment_type,
        f.fulfilment_source,
        f.cancellation_reason,
        f.payment_mode,
        safe_cast(tds_rate as float64) tds_rate,
        safe_cast(VAT_Rate as float64) VAT_Rate,
        safe_cast(CGST_Rate as float64) CGST_Rate,
        safe_cast(IGST_Rate as float64) IGST_Rate,
        safe_cast(CST_Amount as float64) CST_Amount,
        case when TDS_Amount <> 'NA' then safe_cast(TDS_Amount as float64) else null end TDS_Amount,
        safe_cast(VAT_Amount as float64) VAT_Amount,
        safe_cast(CGST_Amount as float64) CGST_Amount,
        safe_cast(IGST_Amount as float64) IGST_Amount,
        safe_cast(Type_of_tax as float64) Type_of_tax,
        case when Usual_Price <> 'NA' and Usual_Price <> 'false' then safe_cast(Usual_Price as float64) else null end as Usual_Price,
        Seller_GSTIN,
        abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)) as line_item_sales,
        abs(ifnull(safe_cast(Shipping_Charges as float64),0) )as shipping_price,
        abs(ifnull(safe_cast(Item_Quantity as float64),0)) as quantity,
        abs(ifnull(safe_cast(Total_TCS_Deducted as float64),0)) as tax,
 
        abs(safe_divide(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0),(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)+ifnull(safe_cast(Total_TCS_Deducted as float64),0)))) as overall_tax_rate,
 
        abs(ifnull(safe_cast(Total_Discount as float64),0)) as discount,
 
        safe_divide(abs(ifnull(safe_cast(Total_Discount as float64),0)),(1-safe_divide(abs(ifnull(safe_cast(Total_TCS_Deducted as float64),0)),(abs(ifnull(safe_cast(Total_TCS_Deducted as float64),0))+abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)))))) as discount_before_tax,
 
        (abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)) - safe_divide(abs(ifnull(safe_cast(Total_Discount as float64),0)),(1-safe_divide(abs(ifnull(safe_cast(Total_TCS_Deducted as float64),0)),(abs(ifnull(safe_cast(Total_TCS_Deducted as float64),0))+abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0))))))) as gross_sales_before_tax,
 
        abs(ifnull(safe_cast(Price_after_discount__Price_before_discount_Total_discount as float64),0)) as total_sales,
        case when Is_Shopsy_Order <> '0.1' and safe_cast(Is_Shopsy_Order as bool) = true then 'Shopsy Order' else 'Flipkart Order' end as Order_Channel,
        Beneficiary_Name as name,
        cast(null as string) as email,
        Order_Shipped_From__State as Order_Shipped_From_State,
        Warehouse_ID,
        Business_Name,
        f.courier,
        f.fk_awb,
        sk.brand,
        coalesce(sm.product_name,sk.product_name) as SKU_Map_Product_Name,
        sk.category as SKU_Map_Product_Category,
        sk.sku_code,
        coalesce(sm.master_sku,sm.sku_code) as commonsku,
        sm.mrp * abs(ifnull(safe_cast(Item_Quantity as float64),0)) as mrp
       
from ( select * from maplemonk.flipkart_Seller_qurez_sales_flattened
where lower(Event_Sub_Type) = 'sale'
      ) s
 
left join maplemonk.qurez_flipkart_order_fulfilment_fact_items f
on f.order_id = s.order_id and f.order_item_id = s.order_item_id

LEFT JOIN (
  SELECT *
  FROM `qurez-wh.maplemonk.Qurez_SKU_Master`
  WHERE LOWER(final_marketplace) LIKE '%flipkart%'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY UPPER(SKU_CODE)
    ORDER BY SKU_CODE
  ) = 1
) sk
  ON UPPER(sk.sku_code) = UPPER(replace(replace(s.sku,'"',''),'SKU:',''))

left join (select safe_cast(trim(mrp) as float64) as mrp,
                    upper(cast(trim(product_name) as string)) as product_name,
                    upper(cast(trim(sku_code) as string)) as sku_code,
                    upper(cast(trim(master_sku) as string)) as master_sku,
                    upper(cast(trim(channel_sku) as string)) as marketplace_sku,
                    upper(trim(channelname)) as marketplace,
                    upper(trim(product_id)) as marketplace_product_id
              from qurez-wh.MAPLEMONK.google_sheets_sku_master
              where  upper(trim(channelname)) like '%FLIPKART%'
              qualify row_number() over (partition by upper(cast(trim(channel_sku) as string)) order by mrp desc)=1
          ) sm
      on upper(sm.marketplace_sku) = UPPER(replace(replace(s.sku,'"',''),'SKU:',''))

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
            