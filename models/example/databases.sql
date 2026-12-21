{% set post_hook_sql %}{% raw %}
create or replace table daniel_klein_DB.MAPLEMONK.DK_S3_AmazonOR_Sales_Fact_Items as 
SELECT
     NULL AS customer_id,
     'AMAZON OR' AS SHOP_NAME,
     'AMAZON OR' AS marketplace,
     'AMAZON OR' AS CHANNEL,
     a.Remark AS SOURCE,
     NULL AS Final_UTM_Campaign,
     NULL AS ORDER_ID,
     NULL AS reference_code,
     NULL AS PHONE,
     NULL AS NAME,
     NULL AS EMAIL,
     NULL AS SHIPPING_LAST_UPDATE_DATE,
     a.sku AS SKU,
     NULL AS PRODUCT_ID,
     NULL AS PRODUCT_NAME,
     NULL AS CURRENCY,
     NULL AS CITY,
     NULL AS STATE,
     NULL AS ORDER_STATUS,

TO_CHAR(
    CASE
        WHEN REGEXP_LIKE(TRIM(ORDER_DATE), '^[0-9]{2}-[A-Za-z]{3}-[0-9]{2}$')
            THEN TRY_TO_DATE(LEFT(TRIM(ORDER_DATE), 7) || '20' || RIGHT(TRIM(ORDER_DATE), 2), 'DD-MON-YYYY')

                WHEN REGEXP_LIKE(TRIM(ORDER_DATE), '^[0-9]{2}-[A-Za-z]{3}$')
            THEN TRY_TO_DATE(TRIM(ORDER_DATE) || '-2026', 'DD-MON-YYYY')

        ELSE COALESCE(
            TRY_TO_DATE(TRIM(ORDER_DATE), 'DD-MON-YYYY'),
            TRY_TO_DATE(TRIM(ORDER_DATE), 'YYYY-MM-DD'),
            TRY_TO_DATE(TRIM(ORDER_DATE), 'MM/DD/YYYY'),
            TRY_TO_DATE(TRIM(ORDER_DATE), 'DD/MM/YYYY'),  
            TRY_TO_DATE(TRIM(ORDER_DATE), 'DD-MM-YYYY')
        )
    END,
    'YYYY-MM-DD'
) AS ORDER_DATE,

     Cast(a."Sold Qty" as INT) AS QUANTITY,
     TRY_TO_DOUBLE(REPLACE(a.gmv, ',', '')) AS GROSS_SALES_BEFORE_TAX,
     NULL AS DISCOUNT,
     NULL AS TAX,
     NULL AS SHIPPING_PRICE,
     TRY_TO_DOUBLE(REPLACE(a.gmv, ',', '')) AS SELLING_PRICE,
     NULL AS OMS_order_status,
     NULL AS SHIPPING_STATUS,
     NULL AS FINAL_SHIPPING_STATUS,
     NULL AS SALEORDERITEMCODE,
     NULL AS SALES_ORDER_ITEM_ID,
     NULL AS AWB,
     NULL AS PAYMENT_GATEWAY,
     NULL AS Payment_Mode,
     NULL AS COURIER,
     NULL AS DISPATCH_DATE,
     NULL AS DELIVERED_DATE,
     NULL AS DELIVERED_STATUS,
     NULL AS RETURN_FLAG,
     NULL AS returned_quantity,
     NULL AS returned_sales,
     NULL AS cancelled_quantity,
     NULL AS NEW_CUSTOMER_FLAG,
     NULL AS acquisition_product,
     NULL AS Days_in_Shipment,
     NULL AS ACQUISITION_DATE,
     a.sku AS SKU_CODE,
     gs.Catalog_Name AS PRODUCT_NAME_FINAL,
     gs.product_category AS PRODUCT_CATEGORY,
     gs.product_sub_category AS PRODUCT_SUB_CATEGORY,
     NULL AS WAREHOUSE,
     COALESCE(gs.Master_sku, a.sku) as commonsku,
     gs.MRP as MRP

FROM daniel_klein_DB.maplemonk.DK_S3_AmazonOR_Sales a

  LEFT JOIN (
     SELECT *
     FROM DANIEL_KLEIN_DB.MAPLEMONK.Google_Sheet_SKU_MASTER
     QUALIFY ROW_NUMBER() OVER (
         PARTITION BY MASTER_SKU
         ORDER BY MASTER_SKU
     ) = 1
 ) gs
     ON TRIM(UPPER(a.sku)) = TRIM(UPPER(gs.MASTER_SKU))
     
    Qualify row_number() over (partition by TO_CHAR(CASE WHEN REGEXP_LIKE(TRIM(ORDER_DATE), '^[0-9]{2}-[A-Za-z]{3}-[0-9]{2}$')
                                                            THEN TRY_TO_DATE(LEFT(TRIM(ORDER_DATE), 7) || '20' || RIGHT(TRIM(ORDER_DATE), 2), 'DD-MON-YYYY')
                                                         WHEN REGEXP_LIKE(TRIM(ORDER_DATE), '^[0-9]{2}-[A-Za-z]{3}$')
                                                            THEN TRY_TO_DATE(TRIM(ORDER_DATE) || '-2026', 'DD-MON-YYYY')
                                                         ELSE COALESCE(
                                                            TRY_TO_DATE(TRIM(ORDER_DATE), 'DD-MON-YYYY'),
                                                            TRY_TO_DATE(TRIM(ORDER_DATE), 'YYYY-MM-DD'),
                                                            TRY_TO_DATE(TRIM(ORDER_DATE), 'MM/DD/YYYY'),
                                                            TRY_TO_DATE(TRIM(ORDER_DATE), 'DD/MM/YYYY'),  
                                                            TRY_TO_DATE(TRIM(ORDER_DATE), 'DD-MM-YYYY')
                                                        )
                                                    END,
                                                    'YYYY-MM-DD'
                                                   ),a.sku order by 1 desc) = 1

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

                select * from DANIEL_KLEIN_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            