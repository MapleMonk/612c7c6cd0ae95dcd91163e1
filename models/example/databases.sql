{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE IFB_DB.MAPLEMONK.IFB_FLIPKART_VENDOR_HUB_SALES_FACTITEMS AS SELECT CAST(EAN AS VARCHAR) AS EAN, CAST(z.FSN AS VARCHAR) AS FSN, CAST(HSN AS VARCHAR) AS HSN, CAST(ISBN AS VARCHAR) AS ISBN, TO_DATE(DATE) AS ORDER_DATE, CAST(BRAND AS VARCHAR) AS BRAND, TRY_TO_NUMBER(SALES) AS SALES_QTY, CAST(z.CATEGORY AS VARCHAR) AS CATEGORY, CAST(\"Model ID\" AS VARCHAR) AS MODEL_ID, CAST(VERTICAL AS VARCHAR) AS VERTICAL, CAST(\"Tenant ID\" AS VARCHAR) AS TENANT_ID, CAST(PUBLISHER AS VARCHAR) AS PUBLISHER, CAST(\"Style Code\" AS VARCHAR) AS STYLE_CODE, CAST(\"Retailer ID\" AS VARCHAR) AS RETAILER_ID, CAST(\"Product Title\" AS VARCHAR) AS PRODUCT_TITLE, CAST(\"Retailer Name\" AS VARCHAR) AS RETAILER_NAME, gs.\"PRODUCT TITLE\" as product_name_final, gs.category as product_category, gs.sub_category as sub_category, gs.\"SAP Code\" as commonsku FROM IFB_DB.MAPLEMONK.IFB_FLIPKART_VENDOR_New_SALES_REPORT z Left join ( Select * from ifb_db.maplemonk.ifb_gsheet_sku_master ) gs ON TRIM(UPPER(gs.\"FLIPKART FSN\")) = TRIM(UPPER(z.fsn)) ;",
                    "transaction": true
                }
            ) }}
            with sample_data as (

                select * from IFB_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            