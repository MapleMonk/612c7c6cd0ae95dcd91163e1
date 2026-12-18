{% set post_hook_sql %}{% raw %}
create or replace table sleepycat_db.maplemonk.Flipkart_sales_fact_items as
 
select  'Flipkart' shop_name,
        s."Order ID" order_id,
        s."Order ID" order_name,
        "Fulfilment Type" fulfilment_type,
        NULL as customer_id,
        NULL as phone,
        "HSN Code" hsn_code,
        s."Event Sub Type" event_type,
        s."Order Type" as payment_type,
        cast(NULL as string) as tags,
        s."Order Item ID" as line_item_id,
        coalesce(b.ee_sku,cast(replace(replace(s.sku,'"',''),'SKU:','') as string)) as SKU,
        replace(s.FSN,'"','') as product_id,
        case when s."Event Sub Type" = 'Return' then 1 else 0 end as is_refund,
        cast(NULL as string) as city,
        case when s."Customer's Delivery State" = '-'  then (case when s."Customer's Billing State" = '-' then null else s."Customer's Billing State"end) else s."Customer's Delivery State" end as state,
        case when s."Customer's Billing State" = '-'  then (case when s."Customer's Billing Pincode" = '-' then null else s."Customer's Billing Pincode"  end) else s."Customer's Delivery State" end as pincode,
        replace("Product Title/Description",'"','') as PRODUCT_NAME,
        cast(Null as string) as category,
        try_Cast(left("Order Date",10) as date) order_Date,
        try_Cast(left("Buyer Invoice Date",10) as date) invoice_Date,
        cast("TDS Rate" as float) tds_rate,
        cast("VAT Rate" as float) VAT_Rate,
        cast("CGST Rate" as float) CGST_Rate,
        cast("IGST Rate" as float) IGST_Rate,
        cast("CST Amount" as float) CST_Amount,
        cast("TDS Amount" as float) TDS_Amount,
        cast("VAT Amount" as float) VAT_Amount,
        cast("CGST Amount" as float) CGST_Amount,
        cast("IGST Amount" as float) IGST_Amount,
        try_cast("Type of tax" as float) Type_of_tax,
        case when "Usual Price" = 'NA' then null else cast("Usual Price" as float) end Usual_Price,
        "Seller GSTIN" Seller_GSTIN,
        abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)) as line_item_sales,
        abs(ifnull(cast("Shipping Charges" as float),0) )as shipping_price,
        abs(ifnull(cast("Item Quantity" as float),0)) as quantity,
        abs(ifnull(cast("Total TCS Deducted" as float),0)) as tax,
 
        abs(div0(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0),(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)+ifnull(cast("Total TCS Deducted" as float),0)))) as overall_tax_rate,
 
        abs(ifnull(cast("Total Discount" as float),0)) as discount,
 
        div0(abs(ifnull(cast("Total Discount" as float),0)),(1-div0(abs(ifnull(cast("Total TCS Deducted" as float),0)),(abs(ifnull(cast("Total TCS Deducted" as float),0))+abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)))))) as discount_before_tax,
 
        (abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)) - div0(abs(ifnull(cast("Total Discount" as float),0)),(1-div0(abs(ifnull(cast("Total TCS Deducted" as float),0)),(abs(ifnull(cast("Total TCS Deducted" as float),0))+abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0))))))) as gross_sales_before_tax,
 
        abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)) as total_sales,
        "Beneficiary Name" as name,
        cast(null as string) as email,
        "Order Shipped From (State)" as Order_Shipped_From_State,
        "Warehouse ID" Warehouse_ID,
        "Business Name" Business_Name,
        p.name mapped_product_name,
        p.category mapped_product_category,
        p.sub_category mapped_product_sub_Category
 
from ( select * from  sleepycat_db.maplemonk.sleepycat_db_flipkart_sales_pl
    where "Order ID" <> ''
        qualify row_number() over (partition by "Order Item ID","Order ID", "Buyer Invoice ID" order by 1) = 1
      ) s

      left join (select * from 
                        (select MARKETPLACE_SKU
                                ,NAME
                                ,CATEGORY
                                ,SUB_CATEGORY
                                ,SKUCODE
                                ,row_number() over (partition by lower(marketplace_sku) order by 1) rw
                        from sleepycat_db.maplemonk.final_sku_master
                        ) where rw = 1
                    
            )    p 
            on p.marketplace_sku = cast(replace(replace(s.sku,'"',''),'SKU:','') as string)
left join
sleepycat_db.maplemonk.google_sheet_fbf_ee_sku_mapping b
on cast(replace(replace(s.sku,'"',''),'SKU:','') as string) = b.fbf_sku

where try_Cast(left("Order Date",10) as date) <= '2025-12-01'

union all

select  'Flipkart' shop_name,
        s."Order ID" order_id,
        s."Order ID" order_name,
        "Fulfilment Type" fulfilment_type,
        NULL as customer_id,
        NULL as phone,
        "HSN Code" hsn_code,
        s."Event Sub Type" event_type,
        s."Order Type" as payment_type,
        cast(NULL as string) as tags,
        s."Order Item ID" as line_item_id,
        coalesce(b.ee_sku,cast(replace(replace(s.sku,'"',''),'SKU:','') as string)) as SKU,
        replace(s.FSN,'"','') as product_id,
        case when s."Event Sub Type" = 'Return' then 1 else 0 end as is_refund,
        cast(NULL as string) as city,
        case when s."Customer's Delivery State" = '-'  then (case when s."Customer's Billing State" = '-' then null else s."Customer's Billing State"end) else s."Customer's Delivery State" end as state,
        case when s."Customer's Billing State" = '-'  then (case when s."Customer's Billing Pincode" = '-' then null else s."Customer's Billing Pincode"  end) else s."Customer's Delivery State" end as pincode,
        replace("Product Title/Description",'"','') as PRODUCT_NAME,
        cast(Null as string) as category,
        try_Cast(left("Order Date",10) as date) order_Date,
        try_Cast(left("Buyer Invoice Date",10) as date) invoice_Date,
        cast("TDS Rate" as float) tds_rate,
        cast("VAT Rate" as float) VAT_Rate,
        cast("CGST Rate" as float) CGST_Rate,
        cast("IGST Rate" as float) IGST_Rate,
        cast("CST Amount" as float) CST_Amount,
        cast("TDS Amount" as float) TDS_Amount,
        cast("VAT Amount" as float) VAT_Amount,
        cast("CGST Amount" as float) CGST_Amount,
        cast("IGST Amount" as float) IGST_Amount,
        try_cast("Type of tax" as float) Type_of_tax,
        case when "Usual Price" = 'NA' then null else cast("Usual Price" as float) end Usual_Price,
        "Seller GSTIN" Seller_GSTIN,
        abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)) as line_item_sales,
        abs(ifnull(cast("Shipping Charges" as float),0) )as shipping_price,
        abs(ifnull(cast("Item Quantity" as float),0)) as quantity,
        abs(ifnull(cast("Total TCS Deducted" as float),0)) as tax,
 
        abs(div0(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0),(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)+ifnull(cast("Total TCS Deducted" as float),0)))) as overall_tax_rate,
 
        abs(ifnull(cast("Total Discount" as float),0)) as discount,
 
        div0(abs(ifnull(cast("Total Discount" as float),0)),(1-div0(abs(ifnull(cast("Total TCS Deducted" as float),0)),(abs(ifnull(cast("Total TCS Deducted" as float),0))+abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)))))) as discount_before_tax,
 
        (abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)) - div0(abs(ifnull(cast("Total Discount" as float),0)),(1-div0(abs(ifnull(cast("Total TCS Deducted" as float),0)),(abs(ifnull(cast("Total TCS Deducted" as float),0))+abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0))))))) as gross_sales_before_tax,
 
        abs(ifnull(cast("Price after discount (Price before discount-Total discount)" as float),0)) as total_sales,
        "Beneficiary Name" as name,
        cast(null as string) as email,
        "Order Shipped From (State)" as Order_Shipped_From_State,
        "Warehouse ID" Warehouse_ID,
        "Business Name" Business_Name,
        p.name mapped_product_name,
        p.category mapped_product_category,
        p.sub_category mapped_product_sub_Category
 
from ( select * from  sleepycat_db.maplemonk.sleepycat_flipkart_sales_scd 
   where "Order ID" <> ''
qualify  row_number() over( partition by "Order ID","Order Item ID","Order Date","Event Type","FSN","Fulfilment Type","Order Type" order by _airbyte_emitted_at desc ,"Buyer Invoice Date" desc) = 1
      ) s

      left join (select * from 
                        (select MARKETPLACE_SKU
                                ,NAME
                                ,CATEGORY
                                ,SUB_CATEGORY
                                ,SKUCODE
                                ,row_number() over (partition by lower(marketplace_sku) order by 1) rw
                        from sleepycat_db.maplemonk.final_sku_master
                        ) where rw = 1
                    
            )    p 
            on p.marketplace_sku = cast(replace(replace(s.sku,'"',''),'SKU:','') as string)
left join
sleepycat_db.maplemonk.google_sheet_fbf_ee_sku_mapping b
on cast(replace(replace(s.sku,'"',''),'SKU:','') as string) = b.fbf_sku

where try_Cast(left("Order Date",10) as date) >= '2025-12-01'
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

                select * from SLEEPYCAT_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            