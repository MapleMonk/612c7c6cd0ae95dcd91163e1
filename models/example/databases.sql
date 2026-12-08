{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE TABLE IF NOT EXISTS snitch_db.maplemonk.production_pipeline_logs_2 ( date DATE, design VARCHAR, incharge_name VARCHAR, sku_group_og VARCHAR, normalized_sku VARCHAR, mp_remarks VARCHAR, l1_category VARCHAR, category VARCHAR, meta1 VARCHAR, meta2 VARCHAR, meta3 VARCHAR, order_type VARCHAR, mrp NUMBER(18,2), status VARCHAR, fdd DATE, fdd_month DATE, qty NUMBER(18,2), value NUMBER(18,2), cogs NUMBER(18,2), color VARCHAR, sleeve VARCHAR, ss_27_status VARCHAR, winterwear VARCHAR, log_date DATE DEFAULT CURRENT_DATE() ); INSERT INTO snitch_db.maplemonk.production_pipeline_logs_2 ( date, design, incharge_name, sku_group_og, normalized_sku, mp_remarks, l1_category, category, meta1, meta2, meta3, order_type, mrp, status, fdd, fdd_month, qty, value, cogs, color, sleeve, ss_27_status, winterwear, log_date ) SELECT date, design, incharge_name, sku_group_og, normalized_sku, mp_remarks, l1_category, category, meta1, meta2, meta3, order_type, mrp, status, fdd, fdd_month, qty, value, cogs, color, sleeve, ss_27_status, winterwear, CURRENT_DATE() FROM snitch_db.maplemonk.production_pipeline_data_v2;",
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
            