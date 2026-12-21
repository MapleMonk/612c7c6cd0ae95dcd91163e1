{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE eggozdb.maplemonk.my_sql_COCO_DATA AS

WITH base_orders AS (
    SELECT
        oc1.customer_id,
        oc1.retailer_id,
        rc.phone_no,
        rr.retailer_type,
        DATE_TRUNC('MONTH', TIMESTAMPADD(MINUTE, 330, oc1.created_at)) AS order_month
    FROM eggozdb.maplemonk.my_sql_order_cmsorder oc1
    LEFT JOIN eggozdb.maplemonk.my_sql_retailer_cmscustomer rc
        ON oc1.customer_id = rc.id
    LEFT JOIN eggozdb.maplemonk.my_sql_retailer_retailer rr
        ON oc1.retailer_id = rr.id
    WHERE rr.retailer_type = 'Coco'
),

customer_cohort AS (
    SELECT
        customer_id,
        retailer_id,
        phone_no,
        MIN(order_month) AS cohort_month
    FROM base_orders
    GROUP BY customer_id, retailer_id, phone_no
),

cohort_size AS (
    SELECT
        cohort_month,
        retailer_id,
        COUNT(DISTINCT customer_id) AS cohort_customers
    FROM customer_cohort
    GROUP BY cohort_month, retailer_id
),

retention_calc AS (
    SELECT
        cc.cohort_month,
        cc.retailer_id,
        DATEDIFF(MONTH, cc.cohort_month, bo.order_month) AS month_number,
        TO_CHAR(bo.order_month, 'Mon YYYY') AS month_name,
        COUNT(DISTINCT cc.customer_id) AS retained_customers
    FROM customer_cohort cc
    LEFT JOIN base_orders bo
        ON cc.customer_id = bo.customer_id
        AND cc.retailer_id = bo.retailer_id
    GROUP BY
        cc.cohort_month,
        cc.retailer_id,
        month_number,
        month_name
),

final_retention AS (
    SELECT
        r.cohort_month,
        r.retailer_id,
        r.month_number,
        r.month_name,
        r.retained_customers,
        cs.cohort_customers,
        ROUND(
            r.retained_customers * 100.0
            / NULLIF(cs.cohort_customers, 0),
            2
        ) AS retention_rate
    FROM retention_calc r
    LEFT JOIN cohort_size cs
        ON r.cohort_month = cs.cohort_month
        AND r.retailer_id = cs.retailer_id
),

customer_month_producttype AS (
    SELECT
        o.customer_id,
        o.retailer_id,
        DATE_TRUNC(
            'MONTH',
            TIMESTAMPADD(MINUTE, 330, o.created_at)
        ) AS order_month,
        CASE
            WHEN UPPER(p.short_name) LIKE '%HG%'
                THEN 'Bread'
            WHEN UPPER(CONCAT(p.sku_count, p.short_name)) LIKE '%B%'
             AND UPPER(CONCAT(p.sku_count, p.short_name)) NOT LIKE '%W%'
                THEN 'Brown'
            WHEN UPPER(CONCAT(p.sku_count, p.short_name)) LIKE '%W%'
             AND UPPER(CONCAT(p.sku_count, p.short_name)) NOT LIKE '%B%'
                THEN 'White'
            ELSE 'Mixed'
        END AS product_type_grain,
        COUNT(DISTINCT o.customer_id) AS unique_customers_in_month
    FROM eggozdb.maplemonk.my_sql_order_cmsorder o
    LEFT JOIN eggozdb.maplemonk.my_sql_order_cmsorderline ol
        ON ol.cms_order_id = o.id
    LEFT JOIN eggozdb.maplemonk.my_sql_product_product p
        ON p.id = ol.product_id
    LEFT JOIN eggozdb.maplemonk.my_sql_retailer_retailer rr
        ON o.retailer_id = rr.id
    WHERE rr.retailer_type = 'Coco'
    GROUP BY
        o.customer_id,
        o.retailer_id,
        order_month,
        product_type_grain
),

customer_product_type AS (
    SELECT
        o.customer_id,
        o.retailer_id,
        DATE_TRUNC(
            'MONTH',
            TIMESTAMPADD(MINUTE, 330, o.created_at)
        ) AS order_month,
        CASE
            WHEN MAX(
                CASE
                    WHEN UPPER(p.short_name) LIKE '%HG%'
                        THEN 'Bread'
                END
            ) = 'Bread'
                THEN 'Bread'
            WHEN COUNT(DISTINCT
                CASE
                    WHEN UPPER(CONCAT(p.sku_count, p.short_name)) LIKE '%B%'
                     AND UPPER(CONCAT(p.sku_count, p.short_name)) NOT LIKE '%W%'
                        THEN 'Brown'
                    WHEN UPPER(CONCAT(p.sku_count, p.short_name)) LIKE '%W%'
                     AND UPPER(CONCAT(p.sku_count, p.short_name)) NOT LIKE '%B%'
                        THEN 'White'
                END
            ) > 1
                THEN 'Mixed'
            WHEN MAX(
                CASE
                    WHEN UPPER(CONCAT(p.sku_count, p.short_name)) LIKE '%B%'
                     AND UPPER(CONCAT(p.sku_count, p.short_name)) NOT LIKE '%W%'
                        THEN 'Brown'
                END
            ) = 'Brown'
                THEN 'Brown'
            WHEN MAX(
                CASE
                    WHEN UPPER(CONCAT(p.sku_count, p.short_name)) LIKE '%W%'
                     AND UPPER(CONCAT(p.sku_count, p.short_name)) NOT LIKE '%B%'
                        THEN 'White'
                END
            ) = 'White'
                THEN 'White'
            ELSE 'Mixed'
        END AS customer_product_type
    FROM eggozdb.maplemonk.my_sql_order_cmsorder o
    LEFT JOIN eggozdb.maplemonk.my_sql_order_cmsorderline ol
        ON ol.cms_order_id = o.id
    LEFT JOIN eggozdb.maplemonk.my_sql_product_product p
        ON p.id = ol.product_id
    LEFT JOIN eggozdb.maplemonk.my_sql_retailer_retailer rr
        ON o.retailer_id = rr.id
    WHERE rr.retailer_type = 'Coco'
    GROUP BY
        o.customer_id,
        o.retailer_id,
        order_month
),

customer_last_order AS (
    SELECT
        oc1.customer_id,
        oc1.retailer_id,
        MAX(
            CAST(
                TIMESTAMPADD(MINUTE, 330, oc1.created_at)
                AS DATE
            )
        ) AS last_order_date
    FROM eggozdb.maplemonk.my_sql_order_cmsorder oc1
    LEFT JOIN eggozdb.maplemonk.my_sql_retailer_retailer rr
        ON oc1.retailer_id = rr.id
    WHERE rr.retailer_type = 'Coco'
    GROUP BY
        oc1.customer_id,
        oc1.retailer_id
),

customer_churn_profile AS (
    SELECT
        clo.customer_id,
        clo.retailer_id,
        clo.last_order_date,
        DATE_TRUNC('MONTH', clo.last_order_date) AS last_order_month,
        DATEDIFF(
            DAY,
            clo.last_order_date,
            CURRENT_DATE()
        ) AS days_since_last_order,
        CASE
            WHEN DATEDIFF(DAY, clo.last_order_date, CURRENT_DATE()) BETWEEN 31 AND 89
                THEN '30-90 Day Churn'
            WHEN DATEDIFF(DAY, clo.last_order_date, CURRENT_DATE()) >= 90
                THEN '90+ Day Churn'
            ELSE 'Active'
        END AS churn_bucket,
        CASE
            WHEN DATEDIFF(DAY, clo.last_order_date, CURRENT_DATE()) BETWEEN 31 AND 89
                THEN 'Yes'
            ELSE 'No'
        END AS churn_gt_30_lt_90_days,
        CASE
            WHEN DATEDIFF(DAY, clo.last_order_date, CURRENT_DATE()) >= 90
                THEN 'Yes'
            ELSE 'No'
        END AS churn_gt_90_days
    FROM customer_last_order clo
),

monthly_churn_stats AS (
    SELECT
        ccp.retailer_id,
        ccp.last_order_month AS churn_month,
        COUNT(DISTINCT ccp.customer_id) AS monthly_active_customers,
        COUNT(
            DISTINCT CASE
                WHEN ccp.churn_gt_30_lt_90_days = 'Yes'
                    THEN ccp.customer_id
            END
        ) AS monthly_churn_30_90_customers,
        COUNT(
            DISTINCT CASE
                WHEN ccp.churn_gt_90_days = 'Yes'
                    THEN ccp.customer_id
            END
        ) AS monthly_churn_90plus_customers,
        COUNT(
            DISTINCT CASE
                WHEN ccp.churn_bucket IN ('30-90 Day Churn', '90+ Day Churn')
                    THEN ccp.customer_id
            END
        ) AS monthly_total_churn_customers
    FROM customer_churn_profile ccp
    GROUP BY
        ccp.retailer_id,
        ccp.last_order_month
)

SELECT
    oc1.customer_id,
    oc1.retailer_id,
    rr.billing_name_of_shop,
    oc.mrp,
    oc.quantity * oc.mrp AS MRP_VALUE,
    oc.quantity,
    oc.single_sku_rate,
    oc1.total_amount,
    oc.single_sku_rate * oc.quantity AS sku_value,
    oc1.discount_amount,
    oc1.discount_id,
    oc1.referral_source,
    oc1.fulfillment_type,
    rc.name,
    rc.phone_no,
    oc1.id,
    CONCAT('ord-', oc1.id) AS "Invoice No",
    CONCAT(pp.sku_count, pp.short_name) AS sku_name,
    oc1.created_at,
    pp.sku_count * oc.quantity AS egg_count,
    CAST(
        TIMESTAMPADD(MINUTE, 330, oc1.created_at)
        AS DATE
    ) AS Date,
    TIMESTAMPADD(
        MINUTE,
        330,
        oc1.created_at
    ) AS Time_stamp,
    bn.rate,
    bn.city_name,
    fr.cohort_month,
    fr.month_number,
    fr.month_name,
    fr.retained_customers,
    fr.cohort_customers,
    fr.retention_rate,
    rr.retailer_type,
    CASE
        WHEN (oc.single_sku_rate * oc.quantity) = 0
            THEN 'Promo'
        ELSE 'Sales'
    END AS order_type,
    CASE
        WHEN DATE_TRUNC(
            'MONTH',
            TIMESTAMPADD(MINUTE, 330, oc1.created_at)
        ) <= DATE_TRUNC('MONTH', CURRENT_DATE())
            THEN 'Yes'
        ELSE 'No'
    END AS active_customer_last_30_days,
    CASE
        WHEN DATE_TRUNC(
            'MONTH',
            TIMESTAMPADD(MINUTE, 330, oc1.created_at)
        ) = cc.cohort_month
            THEN 'New'
        ELSE 'Repeating'
    END AS customer_type,
    CONCAT(
        oc1.customer_id,
        '_',
        DATE_TRUNC(
            'MONTH',
            TIMESTAMPADD(MINUTE, 330, oc1.created_at)
        )
    ) AS unique_customer_month_key,
    oc1.customer_id AS total_unique_customer,
    ccp.last_order_date,
    ccp.last_order_month,
    ccp.days_since_last_order,
    ccp.churn_bucket,
    ccp.churn_gt_30_lt_90_days,
    ccp.churn_gt_90_days,
    mcs.monthly_active_customers,
    mcs.monthly_churn_30_90_customers,
    mcs.monthly_churn_90plus_customers,
    mcs.monthly_total_churn_customers,
    ROUND(
        mcs.monthly_total_churn_customers * 100.0
        / NULLIF(mcs.monthly_active_customers, 0),
        2
    ) AS monthly_churn_percentage,
    CASE
        WHEN UPPER(CONCAT(pp.sku_count, pp.short_name)) LIKE '%OIL%'
            THEN 'Oil'
        WHEN UPPER(pp.short_name) LIKE '%HG%'
            THEN 'Bread'
        WHEN UPPER(CONCAT(pp.sku_count, pp.short_name)) LIKE '%B%'
         AND UPPER(CONCAT(pp.sku_count, pp.short_name)) NOT LIKE '%W%'
            THEN 'Brown Egg'
        WHEN UPPER(CONCAT(pp.sku_count, pp.short_name)) LIKE '%W%'
         AND UPPER(CONCAT(pp.sku_count, pp.short_name)) NOT LIKE '%B%'
            THEN 'White Egg'
        ELSE 'White Egg'
    END AS Product_Type,
    CASE
        WHEN pp.sku_count > 10
            THEN 'Big'
        ELSE 'Small'
    END AS pack_size,
    cpt.customer_product_type
FROM eggozdb.maplemonk.my_sql_order_cmsorderline oc
LEFT JOIN eggozdb.maplemonk.my_sql_order_cmsorder oc1
    ON oc.cms_order_id = oc1.id
LEFT JOIN eggozdb.maplemonk.my_sql_product_product pp
    ON pp.id = oc.product_id
LEFT JOIN eggozdb.maplemonk.my_sql_retailer_cmscustomer rc
    ON oc1.customer_id = rc.id
LEFT JOIN eggozdb.maplemonk.my_sql_retailer_retailer rr
    ON oc1.retailer_id = rr.id
LEFT JOIN customer_cohort cc
    ON oc1.customer_id = cc.customer_id
    AND oc1.retailer_id = cc.retailer_id
LEFT JOIN final_retention fr
    ON cc.cohort_month = fr.cohort_month
    AND cc.retailer_id = fr.retailer_id
    AND DATEDIFF(
        MONTH,
        cc.cohort_month,
        DATE_TRUNC(
            'MONTH',
            TIMESTAMPADD(MINUTE, 330, oc1.created_at)
        )
    ) = fr.month_number
LEFT JOIN eggozdb.maplemonk.my_sql_base_neccrates bn
    ON CAST(
        TIMESTAMPADD(MINUTE, 330, oc1.created_at)
        AS DATE
    ) = bn.date
    AND bn.city_name = 'Barwala'
LEFT JOIN customer_churn_profile ccp
    ON oc1.customer_id = ccp.customer_id
    AND oc1.retailer_id = ccp.retailer_id
LEFT JOIN monthly_churn_stats mcs
    ON oc1.retailer_id = mcs.retailer_id
    AND DATE_TRUNC(
        'MONTH',
        TIMESTAMPADD(MINUTE, 330, oc1.created_at)
    ) = mcs.churn_month
LEFT JOIN customer_product_type cpt
    ON oc1.customer_id = cpt.customer_id
    AND oc1.retailer_id = cpt.retailer_id
    AND DATE_TRUNC(
        'MONTH',
        TIMESTAMPADD(MINUTE, 330, oc1.created_at)
    ) = cpt.order_month
WHERE rr.retailer_type = 'Coco';
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from EGGOZDB.MAPLEMONK.My_Sql_coco_recievevendorproduct
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            