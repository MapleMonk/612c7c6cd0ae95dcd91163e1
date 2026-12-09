{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE IFB_DB.MAPLEMONK.ifb_DB_AMAZON_VENDOR_PARTNER_SALES AS SELECT \'AMAZON VC\' AS MARKETPLACE, \'AMAZON VC\' AS CHANNEL, \'AMAZON VC\' AS SOURCE, CONCAT( FI.ASIN, TO_DATE(FI.STARTDATE), MA.ORDEREDUNITS, TRY_TO_DOUBLE(MA.ORDEREDREVENUE:amount::STRING), TO_DATE(FI.ENDDATE) ) AS ORDER_ID, CONCAT( FI.ASIN, TO_DATE(FI.STARTDATE), MA.ORDEREDUNITS, TRY_TO_DOUBLE(MA.ORDEREDREVENUE:amount::STRING), TO_DATE(FI.ENDDATE) ) AS REFERENCE_CODE, CONCAT( FI.ASIN, TO_DATE(FI.STARTDATE), MA.ORDEREDUNITS, TRY_TO_DOUBLE(MA.ORDEREDREVENUE:amount::STRING), TO_DATE(FI.ENDDATE) ) AS SALEORDERITEMCODE, CONCAT( FI.ASIN, TO_DATE(FI.STARTDATE), MA.ORDEREDUNITS, TRY_TO_DOUBLE(MA.ORDEREDREVENUE:amount::STRING), TO_DATE(FI.ENDDATE) ) AS SALES_ORDER_ITEM_ID, FI.ASIN::STRING AS ASIN, FI.STARTDATE::TIMESTAMP AS STARTTIME, FI.ENDDATE::TIMESTAMP AS ENDTIME, MA.ORDEREDUNITS::NUMBER AS ORDERED_UNITS, TRY_TO_DOUBLE(MA.ORDEREDREVENUE:amount::STRING) AS ORDERED_REVENUE, TRY_TO_DOUBLE(FI.SHIPPEDREVENUE:amount::STRING) AS SHIPPED_REVENUE, FI.SHIPPEDUNITS::NUMBER AS SHIPPEDUNITS, FI.CUSTOMERRETURNS::NUMBER AS CUSTOMERRETURNS, TRY_TO_DOUBLE(MA.ORDEREDREVENUE:amount::STRING) / NULLIF(MA.ORDEREDUNITS::NUMBER, 0) * FI.CUSTOMERRETURNS::NUMBER AS RETURNED_REVENUE, gs.asn AS AMAZON_VC_SKU, gs.\"SAP Code\" AS MASTER_SKU, gs.\"PRODUCT TITLE\" AS PRODUCT_NAME, gs.category AS CATEGORY, NULL AS BRAND, NULL AS PRODUCT, NULL AS PACK_TYPE, gs.\"PRODUCT TITLE\" as mapped_product_name, gs.category as mapped_category, gs.sub_category as mapped_sub_category, gs.\"SAP Code\" as commonsku, NULL as bucket_1, NULL as bucket_2, NULL as sku_mrp FROM IFB_DB.MAPLEMONK.IFB_AmazonVC_GET_VENDOR_SALES_REPORT FI LEFT JOIN ( Select * from ifb_db.maplemonk.ifb_amazonvc_manufacturing_get_vendor_sales_report ) ma ON ma.startdate = fi.startdate and ma.asin = fi.asin LEFT JOIN ( Select * from ifb_db.maplemonk.ifb_gsheet_sku_master ) gs ON TRIM(UPPER(gs.asn)) = TRIM(UPPER(fi.asin)) ;",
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
            