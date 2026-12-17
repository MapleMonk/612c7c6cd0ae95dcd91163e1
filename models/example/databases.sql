{% set post_hook_sql %}{% raw %}
Create Or Replace table SLEEPYCAT_DB.MAPLEMONK.sleepycat_s3_sales_fact_items AS 

SELECT

    "_AIRBYTE_AB_ID" AS FACT_ITEM_ID,
    "Invoice No." AS INVOICE_NO,
    "EE Inv no" AS EE_INVOICE_NO,
    "Order Ref No." AS ORDER_REF_NO,
    "Sub Ref No." AS SUB_REF_NO,

    TRY_TO_DATE("Order Date", 'DD-MM-YYYY') AS ORDER_DATE,
    TRY_TO_DATE("Invoice Date", 'DD-MM-YYYY') AS INVOICE_DATE,
    "MONTH" AS MONTH,
    "YEAR" AS FINANCIAL_YEAR,
    "Sale Month" AS SALE_MONTH,

    "Sku Code" AS SKU_CODE,
    "New Sku Code" AS NEW_SKU_CODE,
    "DESCRIPTION" AS PRODUCT_DESCRIPTION,
    "SIZE" AS SIZE,
    "CATEGORY" AS CATEGORY,
    "Sub-Category" AS SUB_CATEGORY,
    "Group" AS PRODUCT_GROUP,
    "Stock Type2" AS STOCK_TYPE,
    "Stock Type3" AS STOCK_TYPE_3,
    "HSN Code" AS HSN_CODE,
    "Product Tax Code" AS PRODUCT_TAX_CODE,

    TRY_TO_NUMBER("QTY") AS QUANTITY,
    TRY_TO_DECIMAL("MRP", 18, 2) AS MRP,
    TRY_TO_DECIMAL("RATE", 18, 2) AS RATE,
    TRY_TO_DECIMAL("CSP", 18, 2) AS CSP,
    TRY_TO_DECIMAL("Total CSP", 18, 2) AS TOTAL_CSP,
    TRY_TO_DECIMAL("INVOICE", 18, 2) AS INVOICE_AMOUNT,
    TRY_TO_DECIMAL("DISCOUNT", 18, 2) AS DISCOUNT_AMOUNT,
    "Discount rate" AS DISCOUNT_RATE,

    TRY_TO_DECIMAL(replace(replace("Cost Price",',',''),' ',''), 18, 2) AS COST_PRICE,
    TRY_TO_DECIMAL(replace(replace("Total Cost Price",',',''),' ',''), 18, 2) AS TOTAL_COST_PRICE,
    TRY_TO_DECIMAL(replace(replace("TAXABLE",',',''),' ',''), 18, 2) AS TAXABLE_AMOUNT,
    TRY_TO_DECIMAL("TOTAL GST", 18, 2) AS TOTAL_GST,
    TRY_TO_DECIMAL(replace(replace("Gross Profit",',',''),' ',''), 18, 2) AS GROSS_PROFIT, 
    "GP %" AS GP_PERCENTAGE,
    "Cost to MRP" AS COST_TO_MRP,

    "Buyer Name" AS CUSTOMER_NAME,
    "Buyer GSTIN" AS CUSTOMER_GSTIN,
    "CHANNEL" AS CHANNEL,
    "Channel name" AS CHANNEL_NAME,
    "TYPE" AS ORDER_TYPE,
    "SOURCE" AS SOURCE,
    upper(trim("MIS grouping")) AS MIS_GROUPING,

    "GST LOCATION" AS GST_LOCATION,
    "Delivery State" AS DELIVERY_STATE,
    "State Code" AS STATE_CODE,
    "Seller GST Num" AS SELLER_GST_NUMBER
    
 from sleepycat_db.maplemonk.sleepycat_s3_sales_data;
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
            