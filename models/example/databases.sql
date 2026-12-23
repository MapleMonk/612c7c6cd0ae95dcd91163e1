{% set post_hook_sql %}{% raw %}
Create or replace Table DEEBACO_DB.MAPLEMONK.DEEBACO_DB_UNICOMMERCE_FACT_ITEMS AS

SELECT *
FROM (
    SELECT 
        "Shipping Address Pincode" AS shipping_pincode,
        "Billing Address Pincode" AS billing_pincode,
        upper("Channel Name") AS marketplace,
        upper("Channel Name") AS source,
        "Display Order Code" AS order_id,
        "Display Order Code" AS reference_code,
        "Shipping Address Phone" AS phone,
        "Billing Address Name" AS name,
        "Notification Email" AS email,
        UPPER(category) AS category,

        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF(UPDATED, '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS SHIPPING_LAST_UPDATE_DATE,

        "Shipping Provider" AS Shipping_Provider,
        "Item SKU Code" AS sku,
        "Seller SKU Code" AS Marketplace_sku,
        case when upper(marketplace) like '%PHARMEASY%' then LTRIM("Channel Product Id", '0') 
             else "Channel Product Id" end AS product_id,
        COALESCE("Item Type Name", "SKU Name") AS product_name,
        CURRENCY,

        COALESCE("Shipping Address City", "Billing Address City") AS city,
        COALESCE("Shipping Address State", "Billing Address State") AS state,

        CASE
            WHEN "Sale Order Item Status" NOT IN ('COMPLETE','CANCELLED')
                 AND "Shipping Package Status Code" IS NULL
            THEN 'UNFULFILLABLE'
            ELSE "Sale Order Item Status"
        END AS order_status,

        "Invoice Code" AS invoice_code,

        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Invoice Created", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS invoice_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("CREATED", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS order_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Shipping Package Creation Date", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS shipping_package_creation_date,

        TRY_TO_DOUBLE("Shipping Charges") AS shipping_price,
        1 AS suborder_quantity,
        TRY_TO_DOUBLE(discount) AS discount,
        TRY_TO_DOUBLE("Tax Value") AS tax,
        TRY_TO_DOUBLE("Selling Price") AS selling_price,

        "Shipping Package Code" AS shippingPackageCode,
        "Shipping Package Status Code" AS shippingPackageStatus,
        "Sale Order Item Code" AS SaleOrderItemCode,
        "Sale Order Item Code" AS Sales_Order_Item_ID,
        "Tracking Number" AS AWB,

        FACILITY AS Warehouse_Name,

        CASE
            WHEN COD = '0' THEN 'Prepaid'
            ELSE 'COD'
        END AS Payment_Mode,

        CASE
            WHEN COD = '0' THEN 'Prepaid'
            ELSE 'COD'
        END AS Payment_Method,

        "Shipping Courier" AS Courier,
        "Shipping Courier Status" AS shipping_status,
        "Shipping Tracking Status" AS shipping_tracking_status,

        1 AS shippedQuantity,

        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Dispatch Date", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS dispatch_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("EWayBill Date", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS ewaybill_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Delivery Time", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS delivery_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Returned Date", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS return_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Reverse Pickup Created Date", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS reverse_pickup_date,
        TO_VARCHAR(TRY_TO_TIMESTAMP(NULLIF("Fulfillment TAT", '')), 'YYYY-MM-DD"T"HH24:MI:SS') AS fulfillment_tat,

        "Reverse Pickup Code" AS reverse_pickup_code,
        "Return Remarks" AS return_remarks,
        "Reverse Pickup Reason" AS reverse_pickup_reason,

        CASE
            WHEN "Returned Date" IS NOT NULL
                 AND TRIM("Returned Date") <> ''
                 AND LOWER(TRIM("Returned Date")) <> 'null'
            THEN 1
            ELSE 0
        END AS return_flag,

        CASE
            WHEN "Returned Date" IS NOT NULL
                 AND TRIM("Returned Date") <> ''
                 AND LOWER(TRIM("Returned Date")) <> 'null'
            THEN 1
            ELSE 0
        END AS return_quantity,

        CASE
            WHEN "Returned Date" IS NOT NULL
                 AND TRIM("Returned Date") <> ''
                 AND LOWER(TRIM("Returned Date")) <> 'null'
            THEN TRY_TO_DOUBLE("Selling Price")
            ELSE 0
        END AS return_sales,

        CASE
            WHEN LOWER("Sale Order Item Status") LIKE '%cancel%'
              OR LOWER("Shipping Courier Status") LIKE '%cancel%'
            THEN 1
            ELSE 0
        END AS cancelled_quantity,
        Upper(fi."Item Type Name") as mapped_product_name, 
        UPPER(category) as mapped_category, 
        NULL as mapped_sub_category,
        Upper(fi."Item SKU Code") as commonsku, 
        NULL AS cogs,
        NULL AS BUCKET_1,
        NULL AS BUCKET_2,
        TRY_CAST(fi.mrp as INT) as sku_mrp, 
        Fi."Item Type Brand" as brand,
        NULL as tax_rate, 
        NULL as packaging_cost,
        NULL AS ean_code,
        NULL AS hsn_code,
        ROW_NUMBER() OVER (
            PARTITION BY "Display Order Code", "Sale Order Item Code"
            ORDER BY TRY_TO_TIMESTAMP(NULLIF(updated, '')) DESC
        ) AS rw 
  
FROM DEEBACO_DB.MAPLEMONK.unicommerce_get_sale_orders fi 


)


where rw = 1;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from DEEBACO_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            