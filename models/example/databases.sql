{% set post_hook_sql %}{% raw %}
create or replace table goodtribe-wh.maplemonk.easyecom_tax_sales_dedup as

SELECT
    JSON_VALUE(_airbyte_data, '$."Tax Type"') AS tax_type,
    JSON_VALUE(_airbyte_data, '$."Order Invoice Amount"') AS order_invoice_amount,
    JSON_VALUE(_airbyte_data, '$."Component SKU"') AS component_sku,
    JSON_VALUE(_airbyte_data, '$."Product EAN"') AS product_ean,
    JSON_VALUE(_airbyte_data, '$."Payment Transaction Id"') AS payment_transaction_id,
    JSON_VALUE(_airbyte_data, '$."Billing Address Line 2"') AS billing_address_line_2,
    JSON_VALUE(_airbyte_data, '$."Billing Address Line 1"') AS billing_address_line_1,
    JSON_VALUE(_airbyte_data, '$."COD(Excluding Tax)"') AS cod_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."Invoice Date"') AS invoice_date,
    JSON_VALUE(_airbyte_data, '$."Payment Mode"') AS payment_mode,
    JSON_VALUE(_airbyte_data, '$."Eway Bill Number"') AS eway_bill_number,
    JSON_VALUE(_airbyte_data, '$."Tax on Shipping Discount"') AS tax_on_shipping_discount,
    JSON_VALUE(_airbyte_data, '$."Component SKU HSN"') AS component_sku_hsn,
    JSON_VALUE(_airbyte_data, '$."Import Date"') AS import_date,
    JSON_VALUE(_airbyte_data, '$."Parent Quantity"') AS parent_quantity,
    JSON_VALUE(_airbyte_data, '$."Tax on Promotion Discount"') AS tax_on_promotion_discount,
    JSON_VALUE(_airbyte_data, '$."Component SKU Name"') AS component_sku_name,
    JSON_VALUE(_airbyte_data, '$."Product Model Number"') AS product_model_number,
    JSON_VALUE(_airbyte_data, '$."Tax on COD"') AS tax_on_cod,
    JSON_VALUE(_airbyte_data, '$."Taxable Value"') AS taxable_value,
    JSON_VALUE(_airbyte_data, '$."UTGST"') AS utgst,
    JSON_VALUE(_airbyte_data, '$."ERP Customer ID"') AS erp_customer_id,
    JSON_VALUE(_airbyte_data, '$."Item Price(Including Tax)"') AS item_price_including_tax,
    JSON_VALUE(_airbyte_data, '$."External Order Code"') AS external_order_code,
    JSON_VALUE(_airbyte_data, '$."Miscellaneous(Excluding Tax)"') AS miscellaneous_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."Component SKU Brand"') AS component_sku_brand,
    JSON_VALUE(_airbyte_data, '$."Shipping Discount(Excluding Tax)"') AS shipping_discount_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."Tax on Item Price"') AS tax_on_item_price,
    JSON_VALUE(_airbyte_data, '$."Product Config"') AS product_config,
    JSON_VALUE(_airbyte_data, '$."Billing City"') AS billing_city,
    JSON_VALUE(_airbyte_data, '$."COD(Including Tax)"') AS cod_including_tax,
    JSON_VALUE(_airbyte_data, '$."Zip Code"') AS zip_code,
    JSON_VALUE(_airbyte_data, '$."Packing Material"') AS packing_material,
    JSON_VALUE(_airbyte_data, '$."EE Client ID"') AS ee_client_id,
    JSON_VALUE(_airbyte_data, '$."Mobile No"') AS mobile_no,
    JSON_VALUE(_airbyte_data, '$."IRN Number"') AS irn_number,
    JSON_VALUE(_airbyte_data, '$."Component SKU Category"') AS component_sku_category,
    JSON_VALUE(_airbyte_data, '$."Miscellaneous(Including Tax)"') AS miscellaneous_including_tax,
    JSON_VALUE(_airbyte_data, '$."Courier"') AS courier,
    JSON_VALUE(_airbyte_data, '$."CESS"') AS cess,
    JSON_VALUE(_airbyte_data, '$."Promotion Discount(Including Tax)"') AS promotion_discount_including_tax,
    JSON_VALUE(_airbyte_data, '$."Additional cost per unit"') AS additional_cost_per_unit,
    JSON_VALUE(_airbyte_data, '$."Seller GST Num"') AS seller_gst_num,
    JSON_VALUE(_airbyte_data, '$."AWB No"') AS awb_no,
    JSON_VALUE(_airbyte_data, '$."Suborder No"') AS suborder_no,
    JSON_VALUE(_airbyte_data, '$."Promocode Discount(Excluding Tax)"') AS promocode_discount_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."TCS Rate"') AS tcs_rate,
    JSON_VALUE(_airbyte_data, '$."Order Type"') AS order_type,
    JSON_VALUE(_airbyte_data, '$."Order Confirmation Datetime"') AS order_confirmation_datetime,
    JSON_VALUE(_airbyte_data, '$."Billing Customer Name"') AS billing_customer_name,
    JSON_VALUE(_airbyte_data, '$."Buyer GST Num"') AS buyer_gst_num,
    JSON_VALUE(_airbyte_data, '$."Shipping Charge(Excluding Tax)"') AS shipping_charge_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."Invoice ERP Transaction ID"') AS invoice_erp_transaction_id,
    JSON_VALUE(_airbyte_data, '$."Custom Fields"') AS custom_fields,
    JSON_VALUE(_airbyte_data, '$."Invoice Status"') AS invoice_status,
    JSON_VALUE(_airbyte_data, '$."Parent SKU"') AS parent_sku,
    JSON_VALUE(_airbyte_data, '$."A/c Unit"') AS ac_unit,
    JSON_VALUE(_airbyte_data, '$."Eway Bill Date"') AS eway_bill_date,
    JSON_VALUE(_airbyte_data, '$."Cost of Goods Purchased"') AS cost_of_goods_purchased,
    JSON_VALUE(_airbyte_data, '$."Tax on Shipping Charge"') AS tax_on_shipping_charge,
    JSON_VALUE(_airbyte_data, '$."Manifest Date"') AS manifest_date,
    JSON_VALUE(_airbyte_data, '$."Promocode Discount(Including Tax)"') AS promocode_discount_including_tax,
    JSON_VALUE(_airbyte_data, '$."Tax"') AS tax,
    JSON_VALUE(_airbyte_data, '$."Selling Price"') AS selling_price,
    JSON_VALUE(_airbyte_data, '$."Wallet Discount"') AS wallet_discount,
    JSON_VALUE(_airbyte_data, '$."Component SKU Weight"') AS component_sku_weight,
    JSON_VALUE(_airbyte_data, '$."Tax on Miscellaneous"') AS tax_on_miscellaneous,
    JSON_VALUE(_airbyte_data, '$."Acknowledgement Num"') AS acknowledgement_num,
    JSON_VALUE(_airbyte_data, '$."SGST"') AS sgst,
    JSON_VALUE(_airbyte_data, '$."Customer Email"') AS customer_email,
    JSON_VALUE(_airbyte_data, '$."Promotion Discount(Excluding Tax)"') AS promotion_discount_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."Reference Code"') AS reference_code,
    JSON_VALUE(_airbyte_data, '$."Collectible Amount"') AS collectible_amount,
    JSON_VALUE(_airbyte_data, '$."Gift Wrap Charges(Including Tax)"') AS gift_wrap_charges_including_tax,
    JSON_VALUE(_airbyte_data, '$."Billing State"') AS billing_state,
    JSON_VALUE(_airbyte_data, '$."Parent SKU Weight"') AS parent_sku_weight,
    JSON_VALUE(_airbyte_data, '$."Billing Customer Email"') AS billing_customer_email,
    JSON_VALUE(_airbyte_data, '$."Shipping Discount(Including Tax)"') AS shipping_discount_including_tax,
    JSON_VALUE(_airbyte_data, '$."MP Name"') AS mp_name,
    JSON_VALUE(_airbyte_data, '$."Component SKU Description"') AS component_sku_description,
    JSON_VALUE(_airbyte_data, '$."Billing Country"') AS billing_country,
    JSON_VALUE(_airbyte_data, '$."City"') AS city,
    JSON_VALUE(_airbyte_data, '$."Gift Wrap Charges(Excluding Tax)"') AS gift_wrap_charges_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."MP Ref No"') AS mp_ref_no,
    JSON_VALUE(_airbyte_data, '$."Shipping Charge(Including Tax)"') AS shipping_charge_including_tax,
    JSON_VALUE(_airbyte_data, '$."CRN Number"') AS crn_number,
    JSON_VALUE(_airbyte_data, '$."CreditNote Acknowledgement Date"') AS creditnote_acknowledgement_date,
    JSON_VALUE(_airbyte_data, '$."State"') AS state,
    JSON_VALUE(_airbyte_data, '$."Billing Zip Code"') AS billing_zip_code,
    JSON_VALUE(_airbyte_data, '$."A/c SKu"') AS ac_sku,
    JSON_VALUE(_airbyte_data, '$."Tax Rate"') AS tax_rate,
    JSON_VALUE(_airbyte_data, '$."Prepaid Discount(Excluding Tax)"') AS prepaid_discount_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."Item Price(Excluding Tax)"') AS item_price_excluding_tax,
    JSON_VALUE(_airbyte_data, '$."TCS"') AS tcs,
    JSON_VALUE(_airbyte_data, '$."Acknowledgement Date"') AS acknowledgement_date,
    JSON_VALUE(_airbyte_data, '$."Sales Channel"') AS sales_channel,
    JSON_VALUE(_airbyte_data, '$."Item Quantity"') AS item_quantity,
    JSON_VALUE(_airbyte_data, '$."Billing Mobile No"') AS billing_mobile_no,
    JSON_VALUE(_airbyte_data, '$."Tax on Prepaid Discount"') AS tax_on_prepaid_discount,
    JSON_VALUE(_airbyte_data, '$."EE Invoice No"') AS ee_invoice_no,
    JSON_VALUE(_airbyte_data, '$."Order Date"') AS order_date,
    JSON_VALUE(_airbyte_data, '$."CGST"') AS cgst,
    JSON_VALUE(_airbyte_data, '$."Order Status"') AS order_status,
    JSON_VALUE(_airbyte_data, '$."Customer Name"') AS customer_name,
    JSON_VALUE(_airbyte_data, '$."IGST"') AS igst,
    JSON_VALUE(_airbyte_data, '$."Parent Courier Partner"') AS parent_courier_partner,
    JSON_VALUE(_airbyte_data, '$."TDS"') AS tds,
    JSON_VALUE(_airbyte_data, '$."Payment Gateway"') AS payment_gateway,
    JSON_VALUE(_airbyte_data, '$."Tax on Promocode Discount"') AS tax_on_promocode_discount,
    JSON_VALUE(_airbyte_data, '$."Sr No"') AS sr_no,
    JSON_VALUE(_airbyte_data, '$."Component SKU Cost"') AS component_sku_cost,
    JSON_VALUE(_airbyte_data, '$."CreditNote Acknowledgement Num"') AS creditnote_acknowledgement_num,
    JSON_VALUE(_airbyte_data, '$."Shipping Country"') AS shipping_country,
    JSON_VALUE(_airbyte_data, '$."Prepaid Discount(Including Tax)"') AS prepaid_discount_including_tax,
    JSON_VALUE(_airbyte_data, '$."Company Name"') AS company_name,
    JSON_VALUE(_airbyte_data, '$."Tax on Gift Wrap Charges"') AS tax_on_gift_wrap_charges,
    JSON_VALUE(_airbyte_data, '$."Component SKU MRP"') AS component_sku_mrp,
    JSON_VALUE(_airbyte_data, '$."Debit Note Number"') AS debit_note_number,
    JSON_VALUE(_airbyte_data, '$."GRN Cost per unit"') AS grn_cost_per_unit,
    JSON_VALUE(_airbyte_data, '$."Delivery Appointment Date"') AS delivery_appointment_date,
    JSON_VALUE(_airbyte_data, '$."Address Line 1"') AS address_line_1,
    JSON_VALUE(_airbyte_data, '$."Address Line 2"') AS address_line_2
FROM goodtribe-wh.maplemonk._airbyte_raw_easyecom_goodtribe_tax_sales
where not(upper(JSON_VALUE(_airbyte_data, '$."Reference Code"')) like '%SHORTPICKED%')
qualify row_number() over (partition by JSON_VALUE(_airbyte_data, '$."Suborder No"'), JSON_VALUE(_airbyte_data, '$."Reference Code"'), JSON_VALUE(_airbyte_data, '$."Component SKU"'), JSON_VALUE(_airbyte_data, '$."Invoice Date"'), JSON_VALUE(_airbyte_data, '$."EE Invoice No"') order by _airbyte_emitted_at desc) = 1
;

create or replace table goodtribe-wh.maplemonk.easyecom_tax_return_dedup as
SELECT
  JSON_VALUE(_airbyte_data, '$."Tax Type"') AS tax_type,
  JSON_VALUE(_airbyte_data, '$."Order Invoice Amount"') AS order_invoice_amount,
  JSON_VALUE(_airbyte_data, '$."Component SKU"') AS component_sku,
  JSON_VALUE(_airbyte_data, '$."Product EAN"') AS product_ean,
  JSON_VALUE(_airbyte_data, '$."Payment Transaction Id"') AS payment_transaction_id,
  JSON_VALUE(_airbyte_data, '$."Billing Address Line 2"') AS billing_address_line_2,
  JSON_VALUE(_airbyte_data, '$."Billing Address Line 1"') AS billing_address_line_1,
  JSON_VALUE(_airbyte_data, '$."COD(Excluding Tax)"') AS cod_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."Invoice Date"') AS invoice_date,
  JSON_VALUE(_airbyte_data, '$."Payment Mode"') AS payment_mode,
  JSON_VALUE(_airbyte_data, '$."Eway Bill Number"') AS eway_bill_number,
  JSON_VALUE(_airbyte_data, '$."Component SKU HSN"') AS component_sku_hsn,
  JSON_VALUE(_airbyte_data, '$."Import Date"') AS import_date,
  JSON_VALUE(_airbyte_data, '$."Parent Quantity"') AS parent_quantity,
  JSON_VALUE(_airbyte_data, '$."Component SKU Name"') AS component_sku_name,
  JSON_VALUE(_airbyte_data, '$."Product Model Number"') AS product_model_number,
  JSON_VALUE(_airbyte_data, '$."Taxable Value"') AS taxable_value,
  JSON_VALUE(_airbyte_data, '$."UTGST"') AS utgst,
  JSON_VALUE(_airbyte_data, '$."ERP Customer ID"') AS erp_customer_id,
  JSON_VALUE(_airbyte_data, '$."External Order Code"') AS external_order_code,
  JSON_VALUE(_airbyte_data, '$."Miscellaneous(Excluding Tax)"') AS miscellaneous_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."Component SKU Brand"') AS component_sku_brand,
  JSON_VALUE(_airbyte_data, '$."Shipping Discount(Excluding Tax)"') AS shipping_discount_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."Product Config"') AS product_config,
  JSON_VALUE(_airbyte_data, '$."Billing City"') AS billing_city,
  JSON_VALUE(_airbyte_data, '$."Zip Code"') AS zip_code,
  JSON_VALUE(_airbyte_data, '$."EE Client ID"') AS ee_client_id,
  JSON_VALUE(_airbyte_data, '$."Mobile No"') AS mobile_no,
  JSON_VALUE(_airbyte_data, '$."IRN Number"') AS irn_number,
  JSON_VALUE(_airbyte_data, '$."Component SKU Category"') AS component_sku_category,
  JSON_VALUE(_airbyte_data, '$."Courier"') AS courier,
  JSON_VALUE(_airbyte_data, '$."CESS"') AS cess,
  JSON_VALUE(_airbyte_data, '$."CRN Document Number"') AS crn_document_number,
  JSON_VALUE(_airbyte_data, '$."Additional cost per unit"') AS additional_cost_per_unit,
  JSON_VALUE(_airbyte_data, '$."Seller GST Num"') AS seller_gst_num,
  JSON_VALUE(_airbyte_data, '$."AWB No"') AS awb_no,
  JSON_VALUE(_airbyte_data, '$."Suborder No"') AS suborder_no,
  JSON_VALUE(_airbyte_data, '$."Promocode Discount(Excluding Tax)"') AS promocode_discount_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."TCS Rate"') AS tcs_rate,
  JSON_VALUE(_airbyte_data, '$."Order Type"') AS order_type,
  JSON_VALUE(_airbyte_data, '$."Order Confirmation Datetime"') AS order_confirmation_datetime,
  JSON_VALUE(_airbyte_data, '$."Billing Customer Name"') AS billing_customer_name,
  JSON_VALUE(_airbyte_data, '$."Buyer GST Num"') AS buyer_gst_num,
  JSON_VALUE(_airbyte_data, '$."Shipping Charge(Excluding Tax)"') AS shipping_charge_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."Invoice ERP Transaction ID"') AS invoice_erp_transaction_id,
  JSON_VALUE(_airbyte_data, '$."Invoice Status"') AS invoice_status,
  JSON_VALUE(_airbyte_data, '$."Parent SKU"') AS parent_sku,
  JSON_VALUE(_airbyte_data, '$."A/c Unit"') AS ac_unit,
  JSON_VALUE(_airbyte_data, '$."Eway Bill Date"') AS eway_bill_date,
  JSON_VALUE(_airbyte_data, '$."Cost of Goods Purchased"') AS cost_of_goods_purchased,
  JSON_VALUE(_airbyte_data, '$."Manifest Date"') AS manifest_date,
  JSON_VALUE(_airbyte_data, '$."Tax"') AS tax,
  JSON_VALUE(_airbyte_data, '$."Selling Price"') AS selling_price,
  JSON_VALUE(_airbyte_data, '$."Wallet Discount"') AS wallet_discount,
  JSON_VALUE(_airbyte_data, '$."Component SKU Weight"') AS component_sku_weight,
  JSON_VALUE(_airbyte_data, '$."Acknowledgement Num"') AS acknowledgement_num,
  JSON_VALUE(_airbyte_data, '$."SGST"') AS sgst,
  JSON_VALUE(_airbyte_data, '$."Customer Email"') AS customer_email,
  JSON_VALUE(_airbyte_data, '$."Promotion Discount(Excluding Tax)"') AS promotion_discount_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."Reference Code"') AS reference_code,
  JSON_VALUE(_airbyte_data, '$."Collectible Amount"') AS collectible_amount,
  JSON_VALUE(_airbyte_data, '$."Billing State"') AS billing_state,
  JSON_VALUE(_airbyte_data, '$."Parent SKU Weight"') AS parent_sku_weight,
  JSON_VALUE(_airbyte_data, '$."Billing Customer Email"') AS billing_customer_email,
  JSON_VALUE(_airbyte_data, '$."MP Name"') AS mp_name,
  JSON_VALUE(_airbyte_data, '$."Component SKU Description"') AS component_sku_description,
  JSON_VALUE(_airbyte_data, '$."Billing Country"') AS billing_country,
  JSON_VALUE(_airbyte_data, '$."City"') AS city,
  JSON_VALUE(_airbyte_data, '$."Gift Wrap Charges(Excluding Tax)"') AS gift_wrap_charges_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."MP Ref No"') AS mp_ref_no,
  JSON_VALUE(_airbyte_data, '$."CRN Number"') AS crn_number,
  JSON_VALUE(_airbyte_data, '$."CreditNote Acknowledgement Date"') AS creditnote_acknowledgement_date,
  JSON_VALUE(_airbyte_data, '$."State"') AS state,
  JSON_VALUE(_airbyte_data, '$."Billing Zip Code"') AS billing_zip_code,
  JSON_VALUE(_airbyte_data, '$."A/c SKu"') AS ac_sku,
  JSON_VALUE(_airbyte_data, '$."Tax Rate"') AS tax_rate,
  JSON_VALUE(_airbyte_data, '$."Prepaid Discount(Excluding Tax)"') AS prepaid_discount_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."Item Price(Excluding Tax)"') AS item_price_excluding_tax,
  JSON_VALUE(_airbyte_data, '$."TCS"') AS tcs,
  JSON_VALUE(_airbyte_data, '$."Acknowledgement Date"') AS acknowledgement_date,
  JSON_VALUE(_airbyte_data, '$."Sales Channel"') AS sales_channel,
  JSON_VALUE(_airbyte_data, '$."CR Voucher Num"') AS cr_voucher_num,
  JSON_VALUE(_airbyte_data, '$."Item Quantity"') AS item_quantity,
  JSON_VALUE(_airbyte_data, '$."Billing Mobile No"') AS billing_mobile_no,
  JSON_VALUE(_airbyte_data, '$."EE Invoice No"') AS ee_invoice_no,
  JSON_VALUE(_airbyte_data, '$."Order Date"') AS order_date,
  JSON_VALUE(_airbyte_data, '$."CGST"') AS cgst,
  JSON_VALUE(_airbyte_data, '$."Credit Note ID"') AS credit_note_id,
  JSON_VALUE(_airbyte_data, '$."Return Date"') AS return_date,
  JSON_VALUE(_airbyte_data, '$."Order Status"') AS order_status,
  JSON_VALUE(_airbyte_data, '$."Customer Name"') AS customer_name,
  JSON_VALUE(_airbyte_data, '$."IGST"') AS igst,
  JSON_VALUE(_airbyte_data, '$."Parent Courier Partner"') AS parent_courier_partner,
  JSON_VALUE(_airbyte_data, '$."TDS"') AS tds,
  JSON_VALUE(_airbyte_data, '$."Payment Gateway"') AS payment_gateway,
  JSON_VALUE(_airbyte_data, '$."Sr No"') AS sr_no,
  JSON_VALUE(_airbyte_data, '$."Component SKU Cost"') AS component_sku_cost,
  JSON_VALUE(_airbyte_data, '$."CreditNote Acknowledgement Num"') AS creditnote_acknowledgement_num,
  JSON_VALUE(_airbyte_data, '$."Shipping Country"') AS shipping_country,
  JSON_VALUE(_airbyte_data, '$."Company Name"') AS company_name,
  JSON_VALUE(_airbyte_data, '$."Component SKU MRP"') AS component_sku_mrp,
  JSON_VALUE(_airbyte_data, '$."Debit Note Number"') AS debit_note_number,
  JSON_VALUE(_airbyte_data, '$."GRN Cost per unit"') AS grn_cost_per_unit,
  JSON_VALUE(_airbyte_data, '$."Delivery Appointment Date"') AS delivery_appointment_date,
  JSON_VALUE(_airbyte_data, '$."Address Line 1"') AS address_line_1,
  JSON_VALUE(_airbyte_data, '$."Address Line 2"') AS address_line_2

FROM goodtribe-wh.maplemonk._airbyte_raw_easyecom_goodtribe_tax_returns
qualify row_number() over (partition by JSON_VALUE(_airbyte_data, '$."Suborder No"') order by _airbyte_emitted_at desc) = 1
;


create or replace table goodtribe-wh.maplemonk.pandl_summary as

with sales as
(

select
reference_Code,
ee_invoice_no invoice_number,
safe_cast(left(ordeR_Date,10) as date) ordeR_Date,
safe_cast(left(invoice_Date,10) as date) invoice_Date,
replace(parent_sku,'`','') sku,
ordeR_Status as oms_order_Status,
suborder_no SALEORDERITEMCODE,
safE_cast(selling_price as float64) selling_price,
safE_cast(item_quantity as float64) quantity,
safe_cast (Shipping_Charge_excluding_Tax as float64) * (1+ safe_cast(tax_rate as float64)/100)  shipping_price,
safe_cast(promotion_discount_excluding_tax as float64) * (1+ safe_cast(tax_rate as float64)/100) discount,
safe_cast(tax as float64) tax,
safe_cast(cost_of_goods_purchased as float64) cogs,
safe_divide(mc.spend, count(*) over (partition by a.invoice_date order by 1))  spend

from (select * from goodtribe-wh.maplemonk.easyecom_tax_sales_dedup where MP_Name = 'Shopify') a

left join (
    select date, sum(spend) spend from goodtribe-wh.maplemonk.goodtribe_wh_MARKETING_CONSOLIDATED
    group by 1
) mc
on safe_cast(left(a.invoice_Date,10) as date)= mc.date


),


customer_returns as

(
select 

replace(c.reference_code,'`','') ordeR_name,
safe_cast(c.return_date as date) return_date,
 b.sku,
SALEORDERITEMCODE order_item_id,
b.selling_price returned_producT_price,
b.quantity returned_quantity,
 b.tax,
 b.cogs

from 
(select  reference_code, replace(parent_sku,'`','') sku,subordeR_no, return_Date from goodtribe-wh.maplemonk.easyecom_tax_return_dedup
qualify row_number() over (partition by reference_code, replace(parent_sku,'`',''), subordeR_no) = 1
) c

left join
(select * FROM goodtribe-wh.maplemonk.goodtribe_wh_sales_consolidated 
where upper(oms_order_Status) = 'RETURNED' and upper(shipping_Status) = 'DELIVERED') b


on b.subordeR_num = replace(c.subordeR_no,'`','')
),

rto_returns as

(
select 

replace(c.reference_code,'`','') ordeR_name,
safe_cast(c.return_date as date) rto_date,
 b.sku,
SALEORDERITEMCODE order_item_id,
b.selling_price returned_producT_price,
b.quantity return_quantity,
 b.tax,
 b.cogs

from 
(select  reference_code, replace(parent_sku,'`','') sku,subordeR_no, return_Date from goodtribe-wh.maplemonk.easyecom_tax_return_dedup
qualify row_number() over (partition by reference_code, replace(parent_sku,'`',''), subordeR_no) = 1
) c

left join
(select * FROM goodtribe-wh.maplemonk.goodtribe_wh_sales_consolidated 
where upper(oms_order_Status) = 'RETURNED' and upper(shipping_Status) <> 'DELIVERED') b
on b.subordeR_num = replace(c.subordeR_no,'`','')
)

select 

reference_Code,
invoice_number,
ordeR_Date,
invoice_Date,
s1.sku,
SALEORDERITEMCODE,
selling_price,
quantity,
oms_order_status,
shipping_price,
discount,
tax,
cogs,
spend,
null as returned_ordeR_name,
null as returned_date,
null as returned_sku,
null as return_order_item_id,
null as returned_product_price,
null as returned_quantity,

null as returned_total_tax,
null as returned_cogs,
null as rto_ordeR_name,
null as rto_date,
null as rto_sku,
null as rto_order_item_id,
null as rto_product_price,
null as rto_quantity,
null as rto_total_tax,
null as rto_cogs,
s2.product_category as product_category

from sales s1

left join (select upper(sku) as sku, 
                  upper(category_name) as product_category, 
                 row_number() over(partition by sku order by created_at desc) as rnk 
           from goodtribe-wh.maplemonk.easyecom_goodtribe_easyecom_product_master 
           qualify rnk = 1) s2
on upper(trim(s1.sku)) = upper(trim(s2.sku))

union all

select 

null as reference_Code,
null as invoice_number,
return_date as ordeR_Date,
return_date as invoice_Date,
null as sku,
null as SALEORDERITEMCODE,
null as selling_price,
null as quantity,
null as oms_order_status,
null as shipping_price,
null as discount,

null as tax,
null as cogs,
null as spend,
ordeR_name,
return_date,
c.sku,
order_item_id,
returned_product_price,
returned_quantity,

tax,
cogs,
null as rto_ordeR_name,
null as rto_date,
null as rto_sku,
null as rto_order_item_id,
null as rto_product_price,
null as rto_quantity,
null as rto_total_tax,
null as rto_cogs,
s2.product_category

from customer_returns c

left join (select upper(sku) as sku, 
                  upper(category_name) as product_category, 
                 row_number() over(partition by sku order by created_at desc) as rnk 
           from goodtribe-wh.maplemonk.easyecom_goodtribe_easyecom_product_master 
           qualify rnk = 1) s2 
on upper(trim(c.sku)) = upper(trim(s2.sku))

union all

select

null as reference_Code,
null as invoice_number,
rto_date as ordeR_Date,
rto_date as invoice_Date,
null as sku,
null as SALEORDERITEMCODE,
null as selling_price,
null as quantity,
null as oms_order_status,
null as shipping_price,
null as discount,
null as tax,
null as cogs,
null as spend,
null as returned_ordeR_name,
null as returned_date,
null as returned_sku,
null as return_order_item_id,
null as returned_product_price,
null as returned_quantity,

null as returned_total_tax,
null as returned_cogs,
ordeR_name as rto_ordeR_name,
rto_date,
r.sku rto_sku,
order_item_id as rto_order_item_id,
returned_producT_price as rto_product_price,
return_quantity as rto_quantity,
tax as rto_total_tax,
cogs as rto_cogs,
s2.product_category

from rto_returns r

left join (select upper(sku) as sku, 
                  upper(category_name) as product_category, 
                 row_number() over(partition by sku order by created_at desc) as rnk 
           from goodtribe-wh.maplemonk.easyecom_goodtribe_easyecom_product_master 
           qualify rnk = 1) s2
on upper(trim(r.sku)) = upper(trim(s2.sku))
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
            