{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE JLT_DB.MAPLEMONK.JLT_flipkart_order_fulfilment_fact_items AS

SELECT
  TRY_TO_TIMESTAMP(order_date::VARCHAR) AS order_date,
  TRY_TO_TIMESTAMP(NULLIF(REPLACE(order_approval_date, '"', ''), '')) AS order_approval_date,
  REPLACE(REPLACE(sku, '"', ''), 'sku:', '') AS sku,
  order_id AS reference_code,
  order_id,
  TRY_TO_TIMESTAMP(NULLIF(order_cancellation_date, '')) AS cancellation_date,
  REPLACE(cancellation_reason, '_', ' ') AS cancellation_reason,
  TRY_TO_TIMESTAMP(NULLIF(order_ready_for_dispatch_on_date, '')) AS order_ready_for_dispatch_on_date,
  TRY_TO_TIMESTAMP(NULLIF(dispatch_after_date, '')) AS manifest_date,
  TRY_TO_TIMESTAMP(NULLIF(dispatch_by_date, '')) AS dispatch_date,
  CASE WHEN deliver_by_date IN ('N', '') THEN NULL
       ELSE TRY_TO_DATE(deliver_by_date::VARCHAR) END AS delivery_date,
  CASE WHEN UPPER(pickup_logistics_partner) LIKE '%cod%' THEN 'cod'
       ELSE 'prepaid' END AS payment_mode,
  TRY_TO_TIMESTAMP(NULLIF(order_return_approval_date, '')) AS return_approval_date,
  TRY_TO_TIMESTAMP(NULLIF(order_service_completion_date, '')) AS order_service_completion_date,
  return_id,
  REPLACE(return_reason, '_', ' ') AS return_reason,
  REPLACE(return_sub_reason, '_', ' ') AS return_sub_reason,
  REPLACE(order_item_id, 'OI:', '') AS order_item_id,
  REPLACE(product_title, '"', '') AS product_name,
  fulfilment_type,
  fulfilment_source,
  REPLACE(order_item_status, '_', ' ') AS order_item_status,
  REPLACE(delivery_tracking_id, 'DTr:', '') AS fk_awb,
  REPLACE(REPLACE(pickup_logistics_partner, '-cod', ''), '-prepaid', '') AS courier
FROM JLT_DB.MAPLEMONK.JLT_Flipkart_Seller_orders
QUALIFY ROW_NUMBER() OVER (
          PARTITION BY order_id, order_item_id
          ORDER BY TRY_TO_TIMESTAMP(NULLIF(order_return_approval_date, '')) DESC NULLS LAST
        ) = 1;


CREATE OR REPLACE TABLE JLT_DB.MAPLEMONK.flipkart_Seller_JLT_sales_flattened AS

SELECT
  _airbyte_data:"Customer_s Billing State"::VARCHAR AS Customer_Billing_State,
  _airbyte_data:"CGST Amount"::VARCHAR AS CGST_Amount,
  _airbyte_data:"Customer_s Delivery State"::VARCHAR AS Customer_Delivery_State,
  _airbyte_data:"CST Amount"::VARCHAR AS CST_Amount,
  _airbyte_data:"Total TCS Deducted"::VARCHAR AS Total_TCS_Deducted,
  _airbyte_data:"Product Title/Description"::VARCHAR AS Product_Title_Description,
  _airbyte_data:"Price before discount"::VARCHAR AS Price_before_discount,
  _airbyte_data:"Price after discount (Price before discount-Total discount)"::VARCHAR AS Price_after_discount__Price_before_discount_Total_discount,
  _airbyte_data:"TCS IGST Rate"::VARCHAR AS TCS_IGST_Rate,
  _airbyte_data:"Warehouse ID"::VARCHAR AS Warehouse_ID,
  _airbyte_data:"TDS Rate"::VARCHAR AS TDS_Rate,
  _airbyte_data:"Shipping Charges"::VARCHAR AS Shipping_Charges,
  _airbyte_data:"TCS CGST Rate"::VARCHAR AS TCS_CGST_Rate,
  _airbyte_data:"Type of tax"::VARCHAR AS Type_of_tax,
  _airbyte_data:"TCS IGST Amount"::VARCHAR AS TCS_IGST_Amount,
  _airbyte_data:"Buyer Invoice Date"::VARCHAR AS Buyer_Invoice_Date,
  _airbyte_data:"Is Shopsy Order?"::VARCHAR AS Is_Shopsy_Order,
  _airbyte_data:"Seller Share"::VARCHAR AS Seller_Share,
  _airbyte_data:"Taxable Value (Final Invoice Amount -Taxes)"::VARCHAR AS Taxable_Value__Final_Invoice_Amount_Taxes,
  _airbyte_data:"HSN Code"::VARCHAR AS HSN_Code,
  _airbyte_data:"Luxury Cess Amount"::VARCHAR AS Luxury_Cess_Amount,
  _airbyte_data:"FSN"::VARCHAR AS FSN,
  _airbyte_data:"Customer_s Billing Pincode"::VARCHAR AS Customer_Billing_Pincode,
  _airbyte_data:"Order ID"::VARCHAR AS Order_ID,
  _airbyte_data:"Fulfilment Type"::VARCHAR AS Fulfilment_Type,
  _airbyte_data:"Total Discount"::VARCHAR AS Total_Discount,
  _airbyte_data:"Usual Price"::VARCHAR AS Usual_Price,
  _airbyte_data:"Event Type"::VARCHAR AS Event_Type,
  _airbyte_data:"IGST Amount"::VARCHAR AS IGST_Amount,
  _airbyte_data:"CGST Rate"::VARCHAR AS CGST_Rate,
  _airbyte_data:"VAT Amount"::VARCHAR AS VAT_Amount,
  _airbyte_data:"TCS CGST Amount"::VARCHAR AS TCS_CGST_Amount,
  _airbyte_data:"IRN"::VARCHAR AS IRN,
  _airbyte_data:"Buyer Invoice Amount"::VARCHAR AS Buyer_Invoice_Amount,
  _airbyte_data:"Order Shipped From (State)"::VARCHAR AS Order_Shipped_From__State,
  _airbyte_data:"Bank Offer Share"::VARCHAR AS Bank_Offer_Share,
  _airbyte_data:"Business Name"::VARCHAR AS Business_Name,
  _airbyte_data:"Customer_s Delivery Pincode"::VARCHAR AS Customer_Delivery_Pincode,
  _airbyte_data:"Item Quantity"::VARCHAR AS Item_Quantity,
  _airbyte_data:"Beneficiary Name"::VARCHAR AS Beneficiary_Name,
  _airbyte_data:"SGST Rate (or UTGST as applicable)"::VARCHAR AS SGST_Rate__or_UTGST_as_applicable,
  _airbyte_data:"Order Date"::VARCHAR AS Order_Date,
  _airbyte_data:"Buyer Invoice ID"::VARCHAR AS Buyer_Invoice_ID,
  _airbyte_data:"Business GST Number"::VARCHAR AS Business_GST_Number,
  _airbyte_data:"IGST Rate"::VARCHAR AS IGST_Rate,
  _airbyte_data:"Final Invoice Amount (Price after discount+Shipping Charges)"::VARCHAR AS Final_Invoice_Amount__Price_after_discount_Shipping_Charges,
  _airbyte_data:"TCS SGST Amount"::VARCHAR AS TCS_SGST_Amount,
  _airbyte_data:"SGST Amount (Or UTGST as applicable)"::VARCHAR AS SGST_Amount__Or_UTGST_as_applicable,
  _airbyte_data:"Order Item ID"::VARCHAR AS Order_Item_ID,
  _airbyte_data:"CST Rate"::VARCHAR AS CST_Rate,
  _airbyte_data:"Luxury Cess Rate"::VARCHAR AS Luxury_Cess_Rate,
  _airbyte_data:"IMEI"::VARCHAR AS IMEI,
  _airbyte_data:"Order Type"::VARCHAR AS Order_Type,
  _airbyte_data:"VAT Rate"::VARCHAR AS VAT_Rate,
  _airbyte_data:"TCS SGST Rate"::VARCHAR AS TCS_SGST_Rate,
  _airbyte_data:"Seller GSTIN"::VARCHAR AS Seller_GSTIN,
  _airbyte_data:"Order Approval Date"::VARCHAR AS Order_Approval_Date,
  _airbyte_data:"TDS Amount"::VARCHAR AS TDS_Amount,
  _airbyte_data:"SKU"::VARCHAR AS SKU,
  _airbyte_data:"Event Sub Type"::VARCHAR AS Event_Sub_Type
FROM JLT_DB.MAPLEMONK._airbyte_raw_JLT_Flipkart_Seller_sales
QUALIFY DENSE_RANK() OVER (
          PARTITION BY _airbyte_data:"Order ID"::VARCHAR,
                       _airbyte_data:"Order Item ID"::VARCHAR,
                       _airbyte_data:"Event Type"::VARCHAR,
                       _airbyte_data:"Event Sub Type"::VARCHAR
          ORDER BY DATE_TRUNC('SECOND', _airbyte_emitted_at) DESC
        ) = 1;


CREATE OR REPLACE TABLE JLT_DB.MAPLEMONK.JLT_flipkart_fact_items AS

SELECT
    CASE WHEN s.Fulfilment_Type = 'NON_FBF' THEN 'Flipkart NON-FBF' ELSE 'Flipkart FBF' END AS shop_name,
    s.order_id,
    s.order_id AS order_name,
    NULL::VARCHAR AS customer_id,
    NULL::VARCHAR AS phone,
    s.HSN_Code,
    s.order_type AS payment_type,
    NULL::VARCHAR AS tags,
    s.Order_Item_ID AS line_item_id,
    REPLACE(REPLACE(s.sku, '"', ''), 'SKU:', '')::VARCHAR AS SKU,
    REPLACE(s.FSN, '"', '') AS product_id,
    CASE WHEN s.Event_Type = 'Return' THEN 1 ELSE 0 END AS is_refund,
    CASE WHEN s.Customer_Delivery_State = '-'
         THEN (CASE WHEN s.Customer_Billing_State = '-' THEN NULL ELSE s.Customer_Billing_State END)
         ELSE s.Customer_Delivery_State END AS state,
    CASE WHEN s.Customer_Delivery_Pincode = '-'
         THEN (CASE WHEN s.Customer_Billing_Pincode = '-' THEN NULL ELSE s.Customer_Billing_Pincode END)
         ELSE s.Customer_Delivery_Pincode END AS pincode,
    REPLACE(s.Product_Title_Description, '"', '') AS PRODUCT_NAME,
    NULL::VARCHAR AS category,
    TRY_TO_DATE(LEFT(s.order_date, 10)) AS order_date,
    TRY_TO_DATE(LEFT(s.Buyer_Invoice_Date, 10)) AS invoice_Date,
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
    TRY_TO_DOUBLE(s.tds_rate) AS tds_rate,
    TRY_TO_DOUBLE(s.VAT_Rate) AS VAT_Rate,
    TRY_TO_DOUBLE(s.CGST_Rate) AS CGST_Rate,
    TRY_TO_DOUBLE(s.IGST_Rate) AS IGST_Rate,
    TRY_TO_DOUBLE(s.CST_Amount) AS CST_Amount,
    CASE WHEN s.TDS_Amount <> 'NA' THEN TRY_TO_DOUBLE(s.TDS_Amount) ELSE NULL END AS TDS_Amount,
    TRY_TO_DOUBLE(s.VAT_Amount) AS VAT_Amount,
    TRY_TO_DOUBLE(s.CGST_Amount) AS CGST_Amount,
    TRY_TO_DOUBLE(s.IGST_Amount) AS IGST_Amount,
    TRY_TO_DOUBLE(s.Type_of_tax) AS Type_of_tax,
    CASE WHEN s.Usual_Price <> 'NA' AND s.Usual_Price <> 'false'
         THEN TRY_TO_DOUBLE(s.Usual_Price) ELSE NULL END AS Usual_Price,
    s.Seller_GSTIN,
    ABS(IFNULL(s.pad_n, 0)) AS line_item_sales,
    ABS(IFNULL(s.ship_n, 0)) AS shipping_price,
    ABS(IFNULL(s.qty_n, 0)) AS quantity,
    ABS(IFNULL(s.tcs_n, 0)) AS tax,
    ABS(IFNULL(s.pad_n, 0) / NULLIF(IFNULL(s.pad_n, 0) + IFNULL(s.tcs_n, 0), 0)) AS overall_tax_rate,
    ABS(IFNULL(s.disc_n, 0)) AS discount,
    s.disc_before_tax_n AS discount_before_tax,
    ABS(IFNULL(s.pad_n, 0)) - s.disc_before_tax_n AS gross_sales_before_tax,
    ABS(IFNULL(s.pad_n, 0)) AS total_sales,
    CASE WHEN s.Is_Shopsy_Order <> '0.1' AND TRY_TO_BOOLEAN(s.Is_Shopsy_Order) = TRUE
         THEN 'Shopsy Order' ELSE 'Flipkart Order' END AS Order_Channel,
    s.Beneficiary_Name AS name,
    NULL::VARCHAR AS email,
    s.Order_Shipped_From__State AS Order_Shipped_From_State,
    s.Warehouse_ID,
    s.Business_Name,
    f.courier,
    f.fk_awb,
    NULL as brand,
    sm.product_name AS SKU_Map_Product_Name,
    sm.category AS SKU_Map_Product_Category,
    sm.commonsku as sku_code,
    sm.commonsku,
    sm.mrp * qty_n as mrp,
    sm.product_image_url,
    sm.size,
    sm.color,
    sm.cost as cogs
    
FROM (
    SELECT t.*,
           TRY_TO_DOUBLE(t.Price_after_discount__Price_before_discount_Total_discount) AS pad_n,
           TRY_TO_DOUBLE(t.Total_TCS_Deducted) AS tcs_n,
           TRY_TO_DOUBLE(t.Total_Discount)     AS disc_n,
           TRY_TO_DOUBLE(t.Item_Quantity)      AS qty_n,
           TRY_TO_DOUBLE(t.Shipping_Charges)   AS ship_n,
           ABS(IFNULL(TRY_TO_DOUBLE(t.Total_Discount), 0))
             / NULLIF(
                 1 - ABS(IFNULL(TRY_TO_DOUBLE(t.Total_TCS_Deducted), 0))
                     / NULLIF(ABS(IFNULL(TRY_TO_DOUBLE(t.Total_TCS_Deducted), 0))
                              + ABS(IFNULL(TRY_TO_DOUBLE(t.Price_after_discount__Price_before_discount_Total_discount), 0)), 0),
                 0) AS disc_before_tax_n
    FROM JLT_DB.MAPLEMONK.flipkart_Seller_JLT_sales_flattened t
    WHERE LOWER(t.Event_Sub_Type) = 'sale'
) s

LEFT JOIN JLT_DB.MAPLEMONK.JLT_flipkart_order_fulfilment_fact_items f
    ON f.order_id = s.order_id
   AND f.order_item_id = s.order_item_id

left join (select * from jlt_db.maplemonk.jlt_db_sku_master
           where upper(marketplace) like '%FLIPKART%'
           qualify row_number() over (partition by upper(product_id) order by 1 desc) = 1
           ) sm
    on upper(replace(s.fsn,'"','')) = upper(sm.product_id)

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
            