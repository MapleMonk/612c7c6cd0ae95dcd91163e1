{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE snitch_db.maplemonk.plus_inventory_health_long AS WITH loc AS ( SELECT SNAPSHOT_DATE, SKU_GROUP, CATEGORY, AGE_BUCKET, DOI, IS_DEAD, MRP, COGS, \'Store\' AS LOCATION, STORE_QTY AS QTY, STORE_CUT_QTY AS CUT_QTY FROM snitch_db.maplemonk.plus_inventory_sku UNION ALL SELECT SNAPSHOT_DATE, SKU_GROUP, CATEGORY, AGE_BUCKET, DOI, IS_DEAD, MRP, COGS, \'Warehouse\', WAREHOUSE_QTY, WH_CUT_QTY FROM snitch_db.maplemonk.plus_inventory_sku UNION ALL SELECT SNAPSHOT_DATE, SKU_GROUP, CATEGORY, AGE_BUCKET, DOI, IS_DEAD, MRP, COGS, \'In Transit\', IN_TRANSIT_QTY, TRANSIT_CUT_QTY FROM snitch_db.maplemonk.plus_inventory_sku ), b AS ( SELECT *, \'Dead\' AS BUCKET, IFF(IS_DEAD = 1, QTY, 0) AS BQTY FROM loc UNION ALL SELECT *, \'Cut Size\' AS BUCKET, IFF(IS_DEAD = 0, CUT_QTY, 0) AS BQTY FROM loc UNION ALL SELECT *, \'Sellable\' AS BUCKET, IFF(IS_DEAD = 0, QTY - CUT_QTY, 0) AS BQTY FROM loc ) SELECT SNAPSHOT_DATE, SKU_GROUP, CATEGORY, AGE_BUCKET, DOI, LOCATION, BUCKET, BQTY AS QTY, BQTY * MRP AS MRP_VALUE, BQTY * COGS AS COGS_VALUE FROM b WHERE BQTY > 0;",
                    "transaction": true
                }
            ) }}
            with sample_data as (

                select * from SNITCH_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            