{{ config(
            materialized='table',
                post_hook={
                    "sql": "CREATE OR REPLACE TABLE JLT_DB.maplemonk.jlt_flipkart_seller_pla_pca_fact_items AS SELECT ACCOUNT_ID, \"Campaign Name\" as CAMPAIGN_NAME, \"Campaign ID\" as CAMPAIGN_ID, \"Campaign Type\" as CAMPAIGN_TYPE, \"Budgeting Type\" AS CAMPAIGN_BUDGETING_TYPE, \"Campaign Budget\" AS CAMPAIGN_BUDGET, \"Campaign Status\" as CAMPAIGN_STATUS, TO_DATE(START_TIME::TIMESTAMP) AS DATE, \'FLIPKART\' AS CHANNEL, \'FLIPKART SELLER PLA\' AS ACCOUNT, CAST(CLICKS AS INTEGER) AS CLICKS, CAST(\"Ad Spend\" AS FLOAT) AS SPEND, CAST(VIEWS AS INTEGER) AS VIEWS, ROI, CAST(\"Total converted units\" AS INTEGER) AS TOTAL_CONVERTED_UNITS, CAST(\"Total Revenue (Rs.)\" AS FLOAT) AS TOTAL_REVENUE FROM JLT_DB.maplemonk.JLT_FLIPKART_SELLER_PORTAL_PLA UNION ALL SELECT ACCOUNT_ID, CAMPAIGN_NAME, CAMPAIGN_ID, CAST(NULL AS VARCHAR) AS CAMPAIGN_TYPE, \"Campaign Budget Type\" as CAMPAIGN_BUDGET_TYPE, CAMPAIGN_BUDGET, CAMPAIGN_STATUS, TO_DATE(START_TIME::TIMESTAMP) AS DATE, \'FLIPKART\' AS CHANNEL, \'FLIPKART SELLER PCA\' AS ACCOUNT, CAST(CLICKS AS INTEGER) AS CLICKS, CAST(CAMPAIGN_SPEND AS FLOAT) AS SPEND, CAST(VIEWS AS INTEGER) AS VIEWS, \"Direct ROI\" AS ROI, ( CAST(\"DIRECT UNITS\" AS INTEGER) + CAST(\"INDIRECT UNITS\" AS INTEGER) ) AS TOTAL_CONVERTED_UNITS, ( CAST(\"DIRECT REVENUE\" AS FLOAT) + CAST(\"INDIRECT REVENUE\" AS FLOAT) ) AS TOTAL_REVENUE FROM JLT_DB.maplemonk.JLT_FLIPKART_SELLER_PORTAL_PCA ;",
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
            