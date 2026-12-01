{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE VIEW snitch_db.maplemonk.tru_cart_split_daily AS SELECT DATE, COALESCE(CHANNEL, \'All Channels\') AS CHANNEL, SUM(IFF(BUCKET = \'TRU Only\', ORDERS, 0)) AS TRU_ONLY_ORDERS, SUM(IFF(BUCKET <> \'TRU Only\', ORDERS, 0)) AS MIXED_ORDERS, SUM(ORDERS) AS ALL_TRU_ORDERS, SUM(IFF(BUCKET = \'TRU Only\', TRU_SALES, 0)) AS TRU_ONLY_SALES, SUM(IFF(BUCKET <> \'TRU Only\', TRU_SALES, 0)) AS MIXED_SALES, SUM(TRU_SALES) AS ALL_TRU_SALES, SUM(IFF(BUCKET = \'TRU Only\', TRU_UNITS, 0)) AS TRU_ONLY_QTY, SUM(IFF(BUCKET <> \'TRU Only\', TRU_UNITS, 0)) AS MIXED_QTY, SUM(TRU_UNITS) AS ALL_TRU_QTY, ROUND(100.0 * SUM(IFF(BUCKET = \'TRU Only\', TRU_SALES, 0)) / NULLIF(SUM(TRU_SALES), 0), 2) AS TRU_ONLY_SALES_PCT, ROUND(100.0 * SUM(IFF(BUCKET <> \'TRU Only\', TRU_SALES, 0)) / NULLIF(SUM(TRU_SALES), 0), 2) AS MIXED_SALES_PCT, ROUND(100.0 * SUM(IFF(BUCKET = \'TRU Only\', TRU_UNITS, 0)) / NULLIF(SUM(TRU_UNITS), 0), 2) AS TRU_ONLY_QTY_PCT, ROUND(100.0 * SUM(IFF(BUCKET <> \'TRU Only\', TRU_UNITS, 0)) / NULLIF(SUM(TRU_UNITS), 0), 2) AS MIXED_QTY_PCT FROM snitch_db.maplemonk.tru_cart_aov_upt WHERE BUCKET <> \'All TRU\' GROUP BY GROUPING SETS ( (DATE, CHANNEL), (DATE) );",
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
            