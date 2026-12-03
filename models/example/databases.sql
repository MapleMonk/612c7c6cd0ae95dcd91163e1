{{ config(
            materialized='table',
                post_hook={
                    "sql": "create or replace table jlt_db.maplemonk.justlilthings_ecoreturns_fact_items as select order_id, request_type, refund_to as refund_type, status as return_status, refund_status, exchange_order_number, to_timestamp_ntz(created_at) as return_requested_at, to_timestamp_ntz(refunded_date) as refund_date, to_timestamp_ntz(pickup_date) as return_pickup_date, exchange_item_sku, sku as ordered_sku, awb as return_awb, return_reasons, sum(ifnull(quantity,0)) as return_quantity, sum(ifnull(cast(credit_amount as float),0)) as credit_amount, sum(ifnull(cast(refund_amount as float),0)) as refund_amount, sum(ifnull(refundable_amount,0)) as refundable_amount from jlt_db.maplemonk.jlt_ecoreturns_returns group by 1,2,3,4,5,6,7,8,9,10,11,12,13",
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
            