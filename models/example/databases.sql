{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE VIEW snitch_db.maplemonk.tru_cart_split_mtd_mom AS WITH base AS ( SELECT DATE, DATE_TRUNC(\'month\', DATE) AS MONTH, CHANNEL, IFF(BUCKET = \'TRU Only\', \'TRU Only\', \'Mixed Cart\') AS CART_TYPE, ORDERS, TRU_SALES, TRU_UNITS FROM snitch_db.maplemonk.tru_cart_aov_upt WHERE BUCKET <> \'All TRU\' ), cutoff AS ( SELECT DAY(MAX(DATE)) AS CUT_DAY FROM base ), mtd AS ( SELECT b.MONTH, COALESCE(b.CHANNEL, \'All Channels\') AS CHANNEL, b.CART_TYPE, SUM(b.ORDERS) AS ORDERS, SUM(b.TRU_SALES) AS TRU_SALES, SUM(b.TRU_UNITS) AS TRU_UNITS FROM base b CROSS JOIN cutoff c WHERE DAY(b.DATE) <= c.CUT_DAY GROUP BY GROUPING SETS ( (b.MONTH, b.CHANNEL, b.CART_TYPE), (b.MONTH, b.CART_TYPE) ) ), shares AS ( SELECT *, ROUND(100.0 * TRU_SALES / NULLIF(SUM(TRU_SALES) OVER (PARTITION BY MONTH, CHANNEL), 0), 2) AS SALES_SHARE_PCT, ROUND(100.0 * TRU_UNITS / NULLIF(SUM(TRU_UNITS) OVER (PARTITION BY MONTH, CHANNEL), 0), 2) AS QTY_SHARE_PCT, ROUND(100.0 * ORDERS / NULLIF(SUM(ORDERS) OVER (PARTITION BY MONTH, CHANNEL), 0), 2) AS ORDERS_SHARE_PCT FROM mtd ) SELECT MONTH, CHANNEL, CART_TYPE, ORDERS, TRU_SALES, TRU_UNITS, SALES_SHARE_PCT, QTY_SHARE_PCT, ORDERS_SHARE_PCT, ROUND(SALES_SHARE_PCT - LAG(SALES_SHARE_PCT) OVER (PARTITION BY CHANNEL, CART_TYPE ORDER BY MONTH), 2) AS SALES_SHARE_MOM_PP, ROUND(QTY_SHARE_PCT - LAG(QTY_SHARE_PCT) OVER (PARTITION BY CHANNEL, CART_TYPE ORDER BY MONTH), 2) AS QTY_SHARE_MOM_PP, ROUND(100.0 * (TRU_SALES / NULLIF(LAG(TRU_SALES) OVER (PARTITION BY CHANNEL, CART_TYPE ORDER BY MONTH), 0) - 1), 2) AS TRU_SALES_MOM_PCT, ROUND(100.0 * (TRU_UNITS / NULLIF(LAG(TRU_UNITS) OVER (PARTITION BY CHANNEL, CART_TYPE ORDER BY MONTH), 0) - 1), 2) AS TRU_UNITS_MOM_PCT FROM shares;",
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
            