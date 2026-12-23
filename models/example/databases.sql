{% set post_hook_sql %}{% raw %}
create or replace table snitch_db.maplemonk.cluster_category_size_depth as 

WITH unique_pincode_mapping AS (
    SELECT 
        UPPER(state) AS state,
        pincode
     FROM snitch_db.maplemonk.gs_pincode_mapping_lat_long_tier 
QUALIFY ROW_NUMBER() OVER (PARTITION BY pincode ORDER BY state DESC) = 1  
),

online_data AS (
    SELECT 
        upper(a.sku) as sku,
        upper(a.sku_group) as sku_group,
        case when upper(category) like '%DENIM%' then 'JEANS' else upper(category) end as category,
        b.state,
        sum(a.quantity) as online_sales
    FROM snitch_db.maplemonk.fact_items_snitch a
    left join unique_pincode_mapping b
    on a.pincode::varchar = b.pincode::varchar
    
WHERE LOWER(IFNULL(discount_code, 'n')) NOT LIKE '%eco%'
     AND LOWER(IFNULL(discount_code, 'n')) NOT LIKE '%influ%'
     AND LOWER(IFNULL(discount_code, 'n')) NOT LIKE '%snitch_rms%'
     AND order_name NOT IN ('2431093','2422140','2425364','2430652','2422237','2420623','2429832','2422378','2428311','2429064','2428204','2421343','2431206','2430491','2426682','2426487','2426458','2423575','2422431','2423612','2426625','2428117','2426894','2425461','2426570','2423455','2430777','2426009','2428245','2427269','2430946','2425821','2429986','2429085','2422047','2430789','2420219','2428341','2430444','2426866','2431230','2425839','2430980','2427048','2430597','2420499','2431050','2420271','2426684','2428747','2423523','2431171','2430830','2425325','2428414','2429054','2423596')
     AND tags NOT IN ('FLITS_LOGICERP') and lower(tags) not like '%creator%'
group by 1,2,3,4
),

online_size_table AS (
    SELECT
        SKU,
        STATE,
        CATEGORY,
        online_sales as sales,
        CASE
    WHEN SKU LIKE 'SN%' OR SKU LIKE '4MSFR%' OR SKU LIKE 'BP%' THEN 'NA'
    WHEN SKU LIKE 'SH%' THEN
        CASE
            WHEN SKU LIKE '%-39' THEN 'XS'
            WHEN SKU LIKE '%-40' THEN 'S'
            WHEN SKU LIKE '%-41' THEN 'M'
            WHEN SKU LIKE '%-42' THEN 'L'
            WHEN SKU LIKE '%-43' THEN 'XL'
            WHEN SKU LIKE '%-44' THEN 'XXL'
            WHEN SKU LIKE '%-45' THEN '3XL'
        END
    WHEN SKU LIKE '4M%' THEN
        CASE
            WHEN SKU LIKE '%-XS' OR SKU LIKE '%-28' THEN 'XS'
            WHEN SKU LIKE '%-S' OR SKU LIKE '%-30' THEN 'S'
            WHEN SKU LIKE '%-M' OR SKU LIKE '%-32' THEN 'M'
            WHEN SKU LIKE '%-L' OR SKU LIKE '%-34' THEN 'L'
            WHEN SKU LIKE '%-XL' OR SKU LIKE '%-36' THEN 'XL'
            WHEN SKU LIKE '%-XXL' OR SKU LIKE '%-38' THEN 'XXL'
            WHEN SKU LIKE '%-3XL' OR SKU LIKE '%-40' THEN '3XL'
            WHEN SKU LIKE '%-4XL' OR SKU LIKE '%-42' THEN '4XL'
            WHEN SKU LIKE '%-5XL' OR SKU LIKE '%-44' THEN '5XL'
            WHEN SKU LIKE '%-6XL' OR SKU LIKE '%-46' THEN '6XL'
            WHEN SKU LIKE '%-7XL' OR SKU LIKE '%-48' THEN '7XL'
            WHEN SKU LIKE '%-8XL' OR SKU LIKE '%-50' THEN '8XL'
            ELSE
                CASE
                    WHEN POSITION('-' IN SKU) > 0 THEN
                        UPPER(TRIM(SUBSTRING(SKU, LEN(SKU) - CHARINDEX('-', REVERSE(SKU)) + 2)))
                    ELSE 'NA'
                END
        END
    ELSE
    CASE
        WHEN POSITION('-' IN SKU) > 0 THEN
            UPPER(TRIM(SUBSTRING(SKU, LEN(SKU) - CHARINDEX('-', REVERSE(SKU)) + 2)))
        ELSE 'NA'
    END
END AS SIZE
    FROM
        online_data
),

 unique_branch_mapping AS (
    SELECT
        a."STORE CODE" AS BRANCH_CODE,
        UPPER(a."END BILLING") AS STATE,
        ROW_NUMBER() OVER (PARTITION BY a."STORE CODE" ORDER BY UPPER(a."END BILLING")) AS rn
    FROM snitch_db.maplemonk.MASTER_FILE AS a
),

offline_sales AS (
    SELECT
        UPPER(a.SKU) AS SKU,
        upper(a.sku_group) as sku_group,
        b.STATE as state,
        sum(a.SHIPPING_QUANTITY) - sum(a.RETURN_QUANTITY) - sum(a.CANCELLED_QUANTITY) as offline_sales
        
    FROM SNITCH_DB.MAPLEMONK.STORE_FACT_ITEMS_OFFLINE AS a
    LEFT JOIN unique_branch_mapping AS b
    ON b.BRANCH_CODE = a.BRANCH_CODE
    WHERE b.rn = 1
    group by 1,2,3
),

offline_Data AS (
    SELECT
        a.sku as sku,
        a.sku_group as sku_group,
        a.state as state,
        a.offline_sales as offline_sales,
        upper(b.category) as category
    from offline_sales a
    left join snitch_db.maplemonk.category_journey b
    on a.sku_group = upper(b.sku_group)
    WHERE b.CATEGORY IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY a.sku_group ORDER BY category DESC) = 1 
),

offline_size_table AS (
    SELECT
        SKU,
        STATE,
        CATEGORY,
        OFFLINE_SALES AS SALES,
        CASE
            WHEN SKU LIKE 'SN%' OR SKU LIKE '4MSFR%' OR SKU LIKE 'BP%' THEN 'NA'
            WHEN SKU LIKE 'SH%' THEN
                CASE
                    WHEN SKU LIKE '%-39' THEN 'XS'
                    WHEN SKU LIKE '%-40' THEN 'S'
                    WHEN SKU LIKE '%-41' THEN 'M'
                    WHEN SKU LIKE '%-42' THEN 'L'
                    WHEN SKU LIKE '%-43' THEN 'XL'
                    WHEN SKU LIKE '%-44' THEN 'XXL'
                    WHEN SKU LIKE '%-45' THEN '3XL'
                END
            WHEN SKU LIKE '4M%' THEN
                CASE
                    WHEN SKU LIKE '%-XS' OR SKU LIKE '%-28' THEN 'XS'
                    WHEN SKU LIKE '%-S' OR SKU LIKE '%-30' THEN 'S'
                    WHEN SKU LIKE '%-M' OR SKU LIKE '%-32' THEN 'M'
                    WHEN SKU LIKE '%-L' OR SKU LIKE '%-34' THEN 'L'
                    WHEN SKU LIKE '%-XL' OR SKU LIKE '%-36' THEN 'XL'
                    WHEN SKU LIKE '%-XXL' OR SKU LIKE '%-38' THEN 'XXL'
                    WHEN SKU LIKE '%-3XL' OR SKU LIKE '%-40' THEN '3XL'
                    WHEN SKU LIKE '%-4XL' OR SKU LIKE '%-42' THEN '4XL'
                    WHEN SKU LIKE '%-5XL' OR SKU LIKE '%-44' THEN '5XL'
                    WHEN SKU LIKE '%-6XL' OR SKU LIKE '%-46' THEN '6XL'
                    WHEN SKU LIKE '%-7XL' OR SKU LIKE '%-48' THEN '7XL'
                    WHEN SKU LIKE '%-8XL' OR SKU LIKE '%-50' THEN '8XL'
                    ELSE
                        CASE
                            WHEN POSITION('-' IN SKU) > 0 THEN UPPER(TRIM(SPLIT_PART(SKU, '-', -1)))
                            ELSE 'NA'
                        END
                END
            ELSE
                CASE
                    WHEN POSITION('-' IN SKU) > 0 THEN UPPER(TRIM(SPLIT_PART(SKU, '-', -1)))
                    ELSE 'NA'
                END
        END AS SIZE
    FROM
        offline_data
),

Combined_Size AS (
    SELECT state, category, size, sales
    FROM online_size_table
    UNION ALL
    SELECT state, category, size, sales
    FROM offline_size_table
),

final_size_table AS (
    SELECT
        STATE,
        CATEGORY,
        SALES,
        CASE
            WHEN SIZE IN ('28', 'XS') THEN 'XS'
            WHEN SIZE IN ('30', 'S') THEN 'S'
            WHEN SIZE IN ('32', 'M') THEN 'M'
            WHEN SIZE IN ('34', 'L') THEN 'L'
            WHEN SIZE IN ('36', 'XL') THEN 'XL'
            WHEN SIZE IN ('38', 'XXL') THEN 'XXL'
            WHEN SIZE IN ('40', '3XL', 'XXXL') THEN '3XL'
            WHEN SIZE IN ('42', 'XXXXL', '4XL') THEN '4XL'
            WHEN SIZE IN ('44', '5XL') THEN '5XL'
            WHEN SIZE IN ('46', '6XL') THEN '6XL'
            WHEN SIZE IN ('48', '7XL') THEN '7XL'
            WHEN SIZE IN ('50', '8XL') THEN '8XL'
            ELSE 'NA'
        END AS SIZE
    FROM combined_size
),

size_sum as (
SELECT
    state,
    category,
    size,
    SUM(sales) AS total_sales
FROM final_size_table
GROUP BY state, category, size
),

total_size_sum as (
select
state, category,
sum(total_sales) as total
from size_sum
group by state, category
),

size_perc_table AS (
    SELECT
        a.total,
        a.state,
        a.category,
        b.total_sales,
        b.size,
        b.total_sales / NULLIF(COALESCE(a.total, 0), 0) AS size_perc
    FROM size_sum AS b
    JOIN total_size_sum AS a
      ON a.state = b.state AND a.category = b.category
),

final_data AS (
SELECT
    p.state,
    p.category,
    p.XS_PERC,
    p.S_PERC,
    p.M_PERC,
    p.L_PERC,
    p.XL_PERC,
    p.XXL_PERC,
    p."3XL_PERC",
    p."4XL_PERC",
    p."5XL_PERC",
    p."6XL_PERC",
    p."7XL_PERC",
    p."8XL_PERC",
    p.NA_PERC,
    s."STORE CODE" AS BRANCH_CODE,
    s."STORE NAME",
    s.DEPT_IDEAL
FROM (
    SELECT
        state,
        category,
        SUM(CASE WHEN size = 'XS' THEN size_perc ELSE 0 END) AS XS_PERC,
        SUM(CASE WHEN size = 'S' THEN size_perc ELSE 0 END) AS S_PERC,
        SUM(CASE WHEN size = 'M' THEN size_perc ELSE 0 END) AS M_PERC,
        SUM(CASE WHEN size = 'L' THEN size_perc ELSE 0 END) AS L_PERC,
        SUM(CASE WHEN size = 'XL' THEN size_perc ELSE 0 END) AS XL_PERC,
        SUM(CASE WHEN size = 'XXL' THEN size_perc ELSE 0 END) AS XXL_PERC,
        SUM(CASE WHEN size = '3XL' THEN size_perc ELSE 0 END) AS "3XL_PERC",
        SUM(CASE WHEN size = '4XL' THEN size_perc ELSE 0 END) AS "4XL_PERC",
        SUM(CASE WHEN size = '5XL' THEN size_perc ELSE 0 END) AS "5XL_PERC",
        SUM(CASE WHEN size = '6XL' THEN size_perc ELSE 0 END) AS "6XL_PERC",
        SUM(CASE WHEN size = '7XL' THEN size_perc ELSE 0 END) AS "7XL_PERC",
        SUM(CASE WHEN size = '8XL' THEN size_perc ELSE 0 END) AS "8XL_PERC",
        SUM(CASE WHEN size = 'NA' THEN size_perc ELSE 0 END) AS NA_PERC
    FROM size_perc_table
    GROUP BY state, category
) AS p
JOIN (
    SELECT
        a."STORE CODE",
        a."STORE NAME",
        UPPER(TRIM(a."END BILLING")) AS STATE,
        a."DOI BOH"  AS DEPT_IDEAL
    FROM snitch_db.maplemonk.master_file AS a
) AS s
ON UPPER(p.state) = UPPER(s.state)
)
    SELECT 
        BRANCH_CODE,
        STATE, 
        CATEGORY, 
        "STORE NAME",
        DEPT_IDEAL,
        XS_PERC,
        S_PERC,
        M_PERC,
        L_PERC,
        XL_PERC,
        XXL_PERC,
        "3XL_PERC",
        "4XL_PERC",
        "5XL_PERC",
        "6XL_PERC",
        "7XL_PERC",
        "8XL_PERC",
        ROUND(XS_PERC * DEPT_IDEAL) AS XS_DEPTH,
        ROUND(S_PERC * DEPT_IDEAL) AS S_DEPTH,
        ROUND(M_PERC * DEPT_IDEAL) AS M_DEPTH,
        ROUND(L_PERC * DEPT_IDEAL) AS L_DEPTH,
        ROUND(XL_PERC * DEPT_IDEAL) AS XL_DEPTH,
        ROUND(XXL_PERC * DEPT_IDEAL) AS XXL_DEPTH,
        ROUND("3XL_PERC" * DEPT_IDEAL) AS "3XL_DEPTH",
        ROUND("4XL_PERC" * DEPT_IDEAL) AS "4XL_DEPTH",
        ROUND("5XL_PERC" * DEPT_IDEAL) AS "5XL_DEPTH",
        ROUND("6XL_PERC" * DEPT_IDEAL) AS "6XL_DEPTH",
        ROUND("7XL_PERC" * DEPT_IDEAL) AS "7XL_DEPTH",
        ROUND("8XL_PERC" * DEPT_IDEAL) AS "8XL_DEPTH"
    FROM FINAL_DATA
    where category != 'NA'
    ;

create or replace table snitch_db.maplemonk.STORE_METAFIELD_DELTA2 as 
WITH base AS (
    SELECT
          BRANCH_CODE AS BRANCH_CODE
        , NEW_CATEGORY AS NEW_CATEGORY
        , COLLAR_NEW
        , MATERIAL_NEW
        , SLEEVE_TYPE
        , FIT
        , DESIGNS
        , COALESCE(INVENTORY, 0) + COALESCE(JIT_QTY, 0) AS stock
        , COALESCE(TOTAL_SALES, 0)                     AS sales
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER
),
totals AS (
    SELECT
          BRANCH_CODE                     AS BRANCH_CODE
        , NEW_CATEGORY                    AS NEW_CATEGORY
        , SUM(stock)                     AS cat_stock_total
        , SUM(sales)                     AS cat_sales_total
    FROM base
    GROUP BY
          BRANCH_CODE
        , NEW_CATEGORY
)
SELECT
      b.BRANCH_CODE                                          AS BRANCH_CODE
    , b.NEW_CATEGORY                                         AS NEW_CATEGORY
    , b.COLLAR_NEW                                           AS COLLAR_NEW
    , b.MATERIAL_NEW                                         AS MATERIAL_NEW
    , b.SLEEVE_TYPE                                          AS SLEEVE_TYPE
    , b.FIT                                                  AS FIT
    , b.DESIGNS                                              AS DESIGNS
    , SUM(b.stock)                                           AS "Inventory+JIT_Qty"
    , SUM(b.stock)                                           AS "Stock"
    , SUM(b.sales)                                           AS "Sales"
    , CASE 
          WHEN t.cat_stock_total = 0 THEN 0
          ELSE (SUM(b.stock) / t.cat_stock_total)
      END                                                   AS "Stock% at category level"
    , CASE 
          WHEN t.cat_sales_total = 0 THEN 0
          ELSE (SUM(b.sales) / t.cat_sales_total)
      END                                                   AS "Sales% at category level"
    , CASE
        WHEN t.cat_stock_total = 0
             OR t.cat_sales_total = 0
             OR SUM(b.stock) = 0
        THEN 0
        ELSE 
          GREATEST(
            0,
            (
              ( SUM(b.sales) / NULLIF(t.cat_sales_total, 0) ) 
              / 
              ( SUM(b.stock) / NULLIF(t.cat_stock_total, 0) )
            )
            * SUM(b.stock)
            - SUM(b.stock)
          )
      END                                                   AS "meta_delta"
FROM base b
JOIN totals t
  ON  b.BRANCH_CODE  = t.BRANCH_CODE
  AND b.NEW_CATEGORY = t.NEW_CATEGORY
GROUP BY
      b.BRANCH_CODE
    , b.NEW_CATEGORY
    , b.COLLAR_NEW
    , b.MATERIAL_NEW
    , b.SLEEVE_TYPE
    , b.FIT
    , b.DESIGNS
    , t.cat_stock_total
    , t.cat_sales_total
ORDER BY
      b.BRANCH_CODE
    , b.NEW_CATEGORY
    , b.COLLAR_NEW
    , b.MATERIAL_NEW
    , b.SLEEVE_TYPE
    , b.FIT
    , b.DESIGNS
;
create or replace table snitch_db.maplemonk.ist_summary_v1 as
WITH ist AS (
  SELECT
    donor_store,
    donor_branch_code,
    receiver_store,
    receiver_branch_code,
    sku_code,
    SUM(qty) AS given_qty
  FROM snitch_db.maplemonk.OFFLINE_IST_NEW
  WHERE TRY_TO_DATE(date, 'DD-MM-YYYY') = (
    SELECT MAX(TRY_TO_DATE(date, 'DD-MM-YYYY')) FROM snitch_db.maplemonk.OFFLINE_IST_NEW
  )
  GROUP BY 1, 2, 3, 4, 5
),

ist_max_date AS (
  SELECT MAX(TRY_TO_DATE(date, 'DD-MM-YYYY')) AS max_date
  FROM snitch_db.maplemonk.OFFLINE_IST_NEW
),

sto AS (
  SELECT
    FROM_PARTY AS donor_store,
    TO_PARTY AS receiver_store,
    sku_dummy AS sku_code,
    MIN(TRY_TO_DATE(bill_date, 'DD/MM/YYYY')) AS earliest_bill_date,
    SUM(ITEM_QUANTITY) AS sto_qty
  FROM snitch_db.maplemonk.logic_final_sto
  WHERE origin = 'STORE-STORE'
    AND TRY_TO_DATE(bill_date, 'DD/MM/YYYY') > (SELECT max_date FROM ist_max_date)
  GROUP BY 1, 2, 3
),

sti_raw AS (
  SELECT
    TRIM(LEFT(FROM_PARTY, LEN(FROM_PARTY) - CHARINDEX('-', REVERSE(FROM_PARTY)))) AS donor_store,
    TO_PARTY AS receiver_store,
    sku_dummy AS sku_code,
    vouch_date AS vouch_date,
    ITEM_QUANTITY AS sti_qty
  FROM snitch_db.maplemonk.logic_final_sti
  WHERE origin = 'STORE-STORE'
),
sti AS (
  SELECT
    r.donor_store,
    r.receiver_store,
    r.sku_code,
    SUM(r.sti_qty) AS sti_qty
  FROM sti_raw r
  INNER JOIN sto o
    ON r.donor_store = o.donor_store
    AND r.receiver_store = o.receiver_store
    AND r.sku_code = o.sku_code
  WHERE r.vouch_date >= o.earliest_bill_date
  GROUP BY 1, 2, 3
),

donor_receiver_totals AS (
  SELECT
    donor_store,
    receiver_store,
    SUM(given_qty) AS total_given_qty
  FROM ist
  GROUP BY 1, 2
),

donor_receiver_sto_totals AS (
  SELECT
    donor_store,
    receiver_store,
    SUM(sto_qty) AS total_sto_qty
  FROM sto
  GROUP BY 1, 2
),

donor_receiver_sti_totals AS (
  SELECT
    donor_store,
    receiver_store,
    SUM(sti_qty) AS total_sti_qty
  FROM sti
  GROUP BY 1, 2
),

donor_receiver_sto_flag AS (
  SELECT
    d.donor_store,
    d.receiver_store,
    CASE WHEN COALESCE(s.total_sto_qty, 0) >= d.total_given_qty * 0.5 THEN TRUE ELSE FALSE END AS is_sto_done
  FROM donor_receiver_totals d
  LEFT JOIN donor_receiver_sto_totals s
    ON d.donor_store = s.donor_store
    AND d.receiver_store = s.receiver_store
),

donor_receiver_sti_flag AS (
  SELECT
    d.donor_store,
    d.receiver_store,
    CASE WHEN COALESCE(s.total_sti_qty, 0) >= d.total_given_qty * 0.5 THEN TRUE ELSE FALSE END AS is_sti_done
  FROM donor_receiver_totals d
  LEFT JOIN donor_receiver_sti_totals s
    ON d.donor_store = s.donor_store
    AND d.receiver_store = s.receiver_store
),

combined AS (
  SELECT
    i.donor_store,
    i.donor_branch_code,
    i.receiver_store,
    i.receiver_branch_code,
    i.sku_code,
    i.given_qty,
    COALESCE(o.sto_qty, 0) AS sto_qty,
    COALESCE(s.sti_qty, 0) AS sti_qty,
    f.is_sto_done,
    sf.is_sti_done
  FROM ist i
  LEFT JOIN sto o ON i.donor_store = o.donor_store
                  AND i.receiver_store = o.receiver_store
                  AND i.sku_code = o.sku_code
  LEFT JOIN sti s ON i.donor_store = s.donor_store
                  AND i.receiver_store = s.receiver_store
                  AND i.sku_code = s.sku_code
  LEFT JOIN donor_receiver_sto_flag f
    ON i.donor_store = f.donor_store
    AND i.receiver_store = f.receiver_store
  LEFT JOIN donor_receiver_sti_flag sf
    ON i.donor_store = sf.donor_store
    AND i.receiver_store = sf.receiver_store
),

donor_summary AS (
  SELECT
    donor_store AS store,
    donor_branch_code AS branch_code,
    SUM(given_qty) AS total_donor_qty,
    SUM(CASE WHEN NOT is_sto_done THEN given_qty - sto_qty ELSE 0 END) AS donor_pending_qty
  FROM combined
  GROUP BY 1, 2
),

receiver_summary AS (
  SELECT
    receiver_store AS store,
    receiver_branch_code AS branch_code,
    SUM(given_qty) AS total_receiver_qty,
    SUM(CASE WHEN NOT is_sti_done THEN given_qty - sti_qty ELSE 0 END) AS receiver_pending_qty
  FROM combined
  GROUP BY 1, 2
),
all_stores AS (
  SELECT store, branch_code FROM donor_summary
  UNION
  SELECT store, branch_code FROM receiver_summary
)

SELECT
  s.store,
  COALESCE(d.branch_code, r.branch_code)                                    AS branch_code,
  COALESCE(d.total_donor_qty, 0)                                             AS total_donor_qty,
  COALESCE(d.total_donor_qty, 0) - COALESCE(d.donor_pending_qty, 0)         AS qty_left_donor_inventory,
  COALESCE(d.donor_pending_qty, 0)                                           AS donor_pending_qty,
  COALESCE(r.total_receiver_qty, 0)                                          AS total_receiver_qty,
  COALESCE(r.total_receiver_qty, 0) - COALESCE(r.receiver_pending_qty, 0)   AS in_transit_qty,
  COALESCE(r.total_receiver_qty, 0) - COALESCE(r.receiver_pending_qty, 0)   AS received_into_inventory,
  COALESCE(r.receiver_pending_qty, 0)                                        AS receiver_pending_qty
FROM all_stores s
LEFT JOIN donor_summary d ON s.store = d.store AND s.branch_code = d.branch_code
LEFT JOIN receiver_summary r ON s.store = r.store AND s.branch_code = r.branch_code
ORDER BY s.store;

create or replace table snitch_db.maplemonk.store_category_delta as
WITH
south_rule AS (
    SELECT
        "STORE NAME" AS store_name,
        UPPER(TRIM("Fresh Order Day")) AS south_fresh,
        UPPER(TRIM("RPL Order Day"))   AS south_rpl
    FROM snitch_db.maplemonk.final_southrulebook
),
north_rule AS (
    SELECT
        "STORE NAME" AS store_name,
        UPPER(TRIM("Fresh Order Day")) AS north_fresh,
        UPPER(TRIM("RPL Order Day"))   AS north_rpl
    FROM snitch_db.maplemonk.north_rule_merch
),
rulebook AS (
    SELECT
        s.store_name,                       
        s.south_fresh,
        s.south_rpl,
        n.north_fresh,
        n.north_rpl
    FROM south_rule s
    LEFT JOIN north_rule n
        ON UPPER(TRIM(s.store_name)) = UPPER(TRIM(n.store_name))
),

branch_details AS (
    SELECT a.store AS branch_name,
           a.store_code::varchar AS branch_code,
           a.category,
           a.CLUSTER,
           b."BASE STOCK" AS base_stock,
           CAST(NULLIF(TRIM(a.category_mix), '') AS DECIMAL(10,4)) AS category_mix,
           CAST(NULLIF(TRIM(a.category_mix), '') AS DECIMAL(10,4)) * b."BASE STOCK" AS category_base_stock
    FROM snitch_db.maplemonk.gs_sheet3 a
    LEFT JOIN snitch_db.maplemonk.master_file b 
        ON upper(TRIM(a.store)) = upper(TRIM(b."STORE NAME")) 
       AND upper(TRIM(a.store_code))::varchar = upper(TRIM(b."STORE CODE"))::varchar
),

inventory AS ( 
    SELECT branch_code::varchar AS branch_code,
           new_category AS category,
           SUM(inventory) AS inventory,
           SUM(jit_qty) AS jit_qty,
           SUM(fresh_inventory) AS fresh_inv,
           SUM(sales_last_7_days) AS sales_7d,
           ROUND(SUM(sales_last_7_days)/7,0) AS ros_7d,
           ROUND(SUM(sales_last_30_days)/30,0) AS ros_30d
    FROM snitch_db.maplemonk.offline_master om
    GROUP BY 1,2
),

lead_time AS (
SELECT
  g.FINAL_STORE,
  m.branch_code as branch_code,
  SUM(g.QTY) AS total_qty,
  ROUND(
    SUM(g.QTY * CASE
      WHEN g.FINAL_STATUS = 'Inward Pending' THEN 0
      WHEN COALESCE(g.EDD, CURRENT_DATE) <= CURRENT_DATE THEN 1
      ELSE DATEDIFF('day', CURRENT_DATE, g.EDD)
    END) / NULLIF(SUM(g.QTY), 0), 0
  ) AS lead_time
FROM snitch_db.maplemonk.offline_git_summary g
LEFT JOIN (
  SELECT DISTINCT branch_code, marketplace_mapped
  FROM snitch_db.maplemonk.offline_master
  WHERE branch_code IS NOT NULL
) m ON g.FINAL_STORE = m.marketplace_mapped
WHERE g.sku_group NOT LIKE '4MSFR%'
  AND g.sku_group NOT LIKE 'SH0%'
  AND g.SKU_GROUP NOT LIKE 'SN%'
  AND g.SKU_GROUP NOT LIKE '4MBL%'
  AND g.SKU_GROUP NOT LIKE 'BP%'
  AND g.SKU_GROUP NOT LIKE '%HANGERS%'
  AND g.SKU_GROUP NOT LIKE '%UNIFORM%'
  AND g.SKU_GROUP NOT LIKE '4MCP%'
GROUP BY 1, 2
),

outward AS (
    SELECT STORE_CODE, 
           CATEGORY,
           sum(OUTWARD_QTY) as outward_qty
    FROM snitch_db.maplemonk.category_level_outward_outward_data
    group by 1,2
),

fresh_in_jit AS (
    SELECT category,
           final_store, 
           SUM(qty) AS fresh_qty_jit
    FROM snitch_db.maplemonk.b2b_journey
    WHERE FINAL_STATUS NOT IN ('INWARDED') 
      AND TYPE like '%FRESH%'
    GROUP BY 1,2
),




ist_plan_sku AS (
    SELECT
        TRIM(donor_branch_code::varchar) AS donor_branch_code,
        TRIM(receiver_branch_code::varchar) AS receiver_branch_code,
        UPPER(TRIM(donor_store))          AS donor_store,
        UPPER(TRIM(receiver_store))       AS receiver_store,
        UPPER(TRIM(sku_code))             AS sku_code,
        REGEXP_REPLACE(
            UPPER(TRIM(sku_code)),
            '-[^-]+$',
            ''
        )                                 AS sku_group,
        SUM(qty)                          AS given_qty
    FROM snitch_db.maplemonk.OFFLINE_IST_NEW
    GROUP BY 1,2,3,4,5,6
),

ist_sto_sku AS (
    SELECT
        UPPER(TRIM(from_party)) AS donor_store,
        UPPER(TRIM(to_party))   AS receiver_store,
        UPPER(TRIM(sku_dummy))  AS sku_code,
        MIN(TRY_TO_DATE(bill_date, 'DD/MM/YYYY')) AS earliest_bill_date,
        SUM(item_quantity)      AS sto_qty
    FROM snitch_db.maplemonk.logic_final_sto
    WHERE origin = 'STORE-STORE'
      AND TRY_TO_DATE(bill_date, 'DD/MM/YYYY') >= DATEADD('day', -30, CURRENT_DATE)
    GROUP BY 1,2,3
),

ist_sti_sku AS (
    SELECT
        UPPER(TRIM(
            LEFT(from_party, LEN(from_party) - CHARINDEX('-', REVERSE(from_party)))
        )) AS donor_store,
        UPPER(TRIM(to_party))  AS receiver_store,
        UPPER(TRIM(sku_dummy)) AS sku_code,
        SUM(item_quantity)     AS sti_qty
    FROM snitch_db.maplemonk.logic_final_sti i
    INNER JOIN ist_sto_sku s
      ON UPPER(TRIM(
             LEFT(i.from_party, LEN(i.from_party) - CHARINDEX('-', REVERSE(i.from_party)))
         )) = s.donor_store
     AND UPPER(TRIM(i.to_party))   = s.receiver_store
     AND UPPER(TRIM(i.sku_dummy))  = s.sku_code
     AND i.vouch_date >= s.earliest_bill_date
    WHERE i.origin = 'STORE-STORE'
    GROUP BY 1,2,3
),

sku_category_map AS (
    SELECT
        UPPER(TRIM(sku_group))    AS sku_group,
        UPPER(TRIM(new_category)) AS category
    FROM snitch_db.maplemonk.offline_master
    WHERE NULLIF(TRIM(sku_group), '') IS NOT NULL
      AND NULLIF(TRIM(new_category), '') IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY UPPER(TRIM(sku_group))
        ORDER BY UPPER(TRIM(new_category))
    ) = 1
),

ist_donor_given AS (
    SELECT
        p.donor_branch_code AS branch_code,
        m.category,
        SUM(
            CASE
                WHEN COALESCE(s.sto_qty, 0) >= p.given_qty * 0.5 THEN 0
                ELSE p.given_qty
            END
        ) AS ist_given_qty
    FROM ist_plan_sku p
    LEFT JOIN ist_sto_sku s
      ON p.donor_store    = s.donor_store
     AND p.receiver_store = s.receiver_store
     AND p.sku_code       = s.sku_code
    LEFT JOIN sku_category_map m
      ON p.sku_group = m.sku_group
    WHERE m.category IS NOT NULL
    GROUP BY 1,2
),

ist_jit_plan AS (

    SELECT
        p.receiver_branch_code AS branch_code,
        m.category,
        SUM(p.given_qty) AS ist_jit_qty
    FROM ist_plan_sku p
    LEFT JOIN ist_sto_sku s
      ON p.donor_store    = s.donor_store
     AND p.receiver_store = s.receiver_store
     AND p.sku_code       = s.sku_code
    LEFT JOIN sku_category_map m
      ON p.sku_group = m.sku_group
    WHERE s.sku_code IS NULL
      AND m.category IS NOT NULL
    GROUP BY 1,2
),

ist_jit_actual AS (
    SELECT
        bm.branch_code,
        m.category,
        SUM(
            GREATEST(
                s.sto_qty - COALESCE(i.sti_qty, 0),
                0
            )
        ) AS ist_jit_qty
    FROM ist_sto_sku s
    LEFT JOIN ist_sti_sku i
      ON s.donor_store    = i.donor_store
     AND s.receiver_store = i.receiver_store
     AND s.sku_code       = i.sku_code
    INNER JOIN (
        SELECT DISTINCT
            UPPER(TRIM(marketplace_mapped)) AS store_name,
            TRIM(branch_code::varchar)      AS branch_code
        FROM snitch_db.maplemonk.offline_master
        WHERE branch_code IS NOT NULL
    ) bm ON s.receiver_store = bm.store_name
    LEFT JOIN sku_category_map m
      ON REGEXP_REPLACE(s.sku_code, '-[^-]+$', '') = m.sku_group
    WHERE m.category IS NOT NULL
    GROUP BY 1,2
),

ist_jit AS (
    SELECT
        COALESCE(a.branch_code, p.branch_code) AS branch_code,
        COALESCE(a.category, p.category)        AS category,
        COALESCE(a.ist_jit_qty, 0) + COALESCE(p.ist_jit_qty, 0) AS ist_jit_qty
    FROM ist_jit_actual a
    FULL OUTER JOIN ist_jit_plan p
      ON a.branch_code = p.branch_code
     AND a.category    = p.category
),

cut_sizes AS (
select branch_code,
new_category as category,

count_if( COALESCE(inventory, 0) + COALESCE(jit_qty, 0) > 0
    AND new_category IS NOT NULL) as total_skus,
    
COUNT_IF(
    COALESCE(inventory, 0) + COALESCE(jit_qty, 0) > 0
    AND new_category IS NOT NULL
    AND CASE
        WHEN UPPER(SKU_GROUP) LIKE '4MBG%'  OR UPPER(SKU_GROUP) LIKE '4BRN%'
          OR UPPER(SKU_GROUP) LIKE '4BPL%'  OR UPPER(SKU_GROUP) LIKE '4BTR%'
          OR UPPER(SKU_GROUP) LIKE '4BCH%'  OR UPPER(SKU_GROUP) LIKE '4BJE%'
          OR UPPER(SKU_GROUP) LIKE '4BJK%'  OR UPPER(SKU_GROUP) LIKE '4BSW%'
          OR UPPER(SKU_GROUP) LIKE '4BHD%'  OR UPPER(SKU_GROUP) LIKE '4BOS%'
          OR UPPER(SKU_GROUP) LIKE '4BSHS%' OR UPPER(SKU_GROUP) LIKE '4BSFS%'
          OR UPPER(SKU_GROUP) LIKE '4BSH%'  OR UPPER(SKU_GROUP) LIKE '4BBL%'
          OR UPPER(SKU_GROUP) LIKE '4BCA%'  OR UPPER(SKU_GROUP) LIKE '4BSWT%'
          OR UPPER(SKU_GROUP) LIKE '4BCD%'  OR UPPER(SKU_GROUP) LIKE '4BJO%'
        THEN (
            (CASE WHEN COALESCE(xl3_units, 0) + COALESCE(jit_3xl_units, 0) > 0 THEN 1 ELSE 0 END) +
            (CASE WHEN COALESCE(xl4_units, 0) + COALESCE(jit_4xl_units, 0) > 0 THEN 1 ELSE 0 END) +
            (CASE WHEN COALESCE(xl5_units, 0) + COALESCE(jit_5xl_units, 0) > 0 THEN 1 ELSE 0 END) +
            (CASE WHEN COALESCE(xl6_units, 0) + COALESCE(jit_6xl_units, 0) > 0 THEN 1 ELSE 0 END)
        ) < 3
        ELSE (
            (
                (CASE WHEN COALESCE(s_units, 0)   + COALESCE(jit_s_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(m_units, 0)   + COALESCE(jit_m_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(l_units, 0)   + COALESCE(jit_l_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(xl_units, 0)  + COALESCE(jit_xl_units, 0) > 0 THEN 1 ELSE 0 END)
            ) < 3
            OR (
                (CASE WHEN COALESCE(xs_units, 0)  + COALESCE(jit_xs_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(s_units, 0)   + COALESCE(jit_s_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(m_units, 0)   + COALESCE(jit_m_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(l_units, 0)   + COALESCE(jit_l_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(xl_units, 0)  + COALESCE(jit_xl_units, 0) > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN COALESCE(xxl_units, 0) + COALESCE(jit_2xl_units, 0) > 0 THEN 1 ELSE 0 END)
            ) < 4
        )
    END
) AS cut_size_skus,

COUNT_IF(
    COALESCE(inventory, 0) + COALESCE(jit_qty, 0) > 0
    AND new_category IS NOT NULL
    AND CASE
        WHEN UPPER(SKU_GROUP) LIKE '4MBG%'  OR UPPER(SKU_GROUP) LIKE '4BRN%'
          OR UPPER(SKU_GROUP) LIKE '4BPL%'  OR UPPER(SKU_GROUP) LIKE '4BTR%'
          OR UPPER(SKU_GROUP) LIKE '4BCH%'  OR UPPER(SKU_GROUP) LIKE '4BJE%'
          OR UPPER(SKU_GROUP) LIKE '4BJK%'  OR UPPER(SKU_GROUP) LIKE '4BSW%'
          OR UPPER(SKU_GROUP) LIKE '4BHD%'  OR UPPER(SKU_GROUP) LIKE '4BOS%'
          OR UPPER(SKU_GROUP) LIKE '4BSHS%' OR UPPER(SKU_GROUP) LIKE '4BSFS%'
          OR UPPER(SKU_GROUP) LIKE '4BSH%'  OR UPPER(SKU_GROUP) LIKE '4BBL%'
          OR UPPER(SKU_GROUP) LIKE '4BCA%'  OR UPPER(SKU_GROUP) LIKE '4BSWT%'
          OR UPPER(SKU_GROUP) LIKE '4BCD%'  OR UPPER(SKU_GROUP) LIKE '4BJO%'
        THEN NOT (
                (
                    COALESCE(xl3_units, 0) + COALESCE(jit_3xl_units, 0) > 0
                    AND COALESCE(xl4_units, 0) + COALESCE(jit_4xl_units, 0) > 0
                    AND COALESCE(xl5_units, 0) + COALESCE(jit_5xl_units, 0) > 0
                )
                OR
                (
                    COALESCE(xl4_units, 0) + COALESCE(jit_4xl_units, 0) > 0
                    AND COALESCE(xl5_units, 0) + COALESCE(jit_5xl_units, 0) > 0
                    AND COALESCE(xl6_units, 0) + COALESCE(jit_6xl_units, 0) > 0
                )
            )
        ELSE NOT (
                (
                    COALESCE(xs_units, 0)  + COALESCE(jit_xs_units, 0)  > 0
                    AND COALESCE(s_units, 0)   + COALESCE(jit_s_units, 0)   > 0
                    AND COALESCE(m_units, 0)   + COALESCE(jit_m_units, 0)   > 0
                    AND COALESCE(l_units, 0)   + COALESCE(jit_l_units, 0)   > 0
                )
                OR
                (
                    COALESCE(s_units, 0)   + COALESCE(jit_s_units, 0)   > 0
                    AND COALESCE(m_units, 0)   + COALESCE(jit_m_units, 0)   > 0
                    AND COALESCE(l_units, 0)   + COALESCE(jit_l_units, 0)   > 0
                    AND COALESCE(xl_units, 0)  + COALESCE(jit_xl_units, 0)  > 0
                )
                OR
                (
                    COALESCE(m_units, 0)   + COALESCE(jit_m_units, 0)   > 0
                    AND COALESCE(l_units, 0)   + COALESCE(jit_l_units, 0)   > 0
                    AND COALESCE(xl_units, 0)  + COALESCE(jit_xl_units, 0)  > 0
                    AND COALESCE(xxl_units, 0) + COALESCE(jit_2xl_units, 0) > 0
                )
            )
    END
) AS cut_size_new_with_jit_skus

FROM snitch_db.maplemonk.offline_master om
GROUP BY 1,2
),

depth_ideal AS (
    SELECT branch_code::varchar AS branch_code,
           MAX(dept_ideal)      AS dept_ideal 
    FROM snitch_db.maplemonk.offline_master
    GROUP BY 1
),


main_data AS (
    SELECT
        a.*,
        IFNULL(b.inventory,0) AS inventory,
        IFNULL(b.jit_qty,0) AS jit_qty,
        IFNULL(b.sales_7d,0) AS sales_7d,
        IFNULL(b.ros_7d,0) AS ros_7d,
        IFNULL(b.ros_30d,0) as ros_30d,
        IFNULL(b.fresh_inv,0) AS fresh_inv,
        IFNULL(c.lead_time,3) AS lead_time,
        IFNULL(d.outward_qty,0) AS outward_qty,
        IFNULL(e.fresh_qty_jit,0) AS fresh_qty_jit,
        IFNULL(dg.ist_given_qty,0) AS ist_given_qty,
        IFNULL(h.ist_jit_qty,0) AS ist_jit_qty,
        IFNULL(f.cut_size_skus,0) AS cut_size_skus,
        IFNULL(f.cut_size_new_with_jit_skus,0)   AS cut_size_skus_new,
        IFNULL(g.dept_ideal,0) AS dept_ideal,
        IFNULL(f.total_skus,0) AS total_skus,
        

        rb.south_fresh,
        rb.south_rpl,
        rb.north_fresh,
        rb.north_rpl

    FROM branch_details a
    LEFT JOIN inventory b
        ON a.branch_code = b.branch_code AND a.category = b.category
    LEFT JOIN lead_time c
        ON a.branch_code = c.branch_code
    LEFT JOIN outward d 
        ON a.branch_code = d.store_code AND a.category = d.category
    LEFT JOIN fresh_in_jit e 
        ON a.branch_name = e.final_store AND a.category = e.category
    LEFT JOIN ist_donor_given dg
        ON TRIM(a.branch_code) = TRIM(dg.branch_code)
       AND UPPER(TRIM(a.category)) = dg.category
    LEFT JOIN ist_jit h
        ON TRIM(a.branch_code) = TRIM(h.branch_code)
       AND UPPER(TRIM(a.category)) = h.category
    LEFT JOIN cut_sizes f 
        ON a.branch_code = f.branch_code and a.category=f.category
    LEFT JOIN depth_ideal g
        ON a.branch_code = g.branch_code
    LEFT JOIN rulebook rb
        ON UPPER(TRIM(a.branch_name)) = UPPER(TRIM(rb.store_name))

)

SELECT *,
       IFNULL((inventory+jit_qty+ist_jit_qty-(ros_7d*lead_time)-outward_qty-ist_given_qty),0) AS total_inventory,
       IFNULL(
           ROUND(
               GREATEST(
                    category_base_stock - (inventory+jit_qty+ist_jit_qty-(ros_7d*lead_time)-outward_qty-ist_given_qty),
                   0
               ),
           0),
       0) AS delta,
       CASE
           WHEN BRANCH_CODE IN ('120','123','139','154','155','157', '146', '104') THEN 'Srushti'
           WHEN UPPER(CLUSTER) IN ('ASSAM','BIHAR','CHHATTISGARH','ODISHA','PUNJAB','RAJASTHAN', 'WEST BENGAL', 'NAGALAND', 'TRIPURA') THEN 'Anisha'
           WHEN UPPER(CLUSTER) IN ('BANGALORE','KARNATAKA','MANGALORE') THEN 'Priyanka'
            WHEN UPPER(TRIM(BRANCH_NAME)) = 'SNITCH - COFO - NAGPUR' THEN 'Aparna'
            WHEN UPPER(CLUSTER) IN ('MAHARASHTRA') THEN 'Rashmi'
           WHEN UPPER(CLUSTER) IN ('DELHI','HARYANA','UTTAR PRADESH','UTTARAKHAND') THEN 'Yuvraj'
           WHEN UPPER(CLUSTER) IN ('AP','HYDERABAD') THEN 'Prekshya'
           WHEN UPPER(CLUSTER) IN ('GUJARAT','MP') THEN 'Aparna'
           WHEN UPPER(CLUSTER) IN ('KERALA','TAMIL NADU') THEN 'P Rawat'
           ELSE 'Unknown'
       END AS CLUSTER_POC,


    CASE
    WHEN UPPER(CLUSTER) IN ('PUNJAB', 'UTTAR PRADESH', 'DELHI','MP','UTTARAKHAND', 'HARYANA', 'RAJASTHAN','GUJARAT', 'BIHAR', 'ASSAM', 'WEST BENGAL', 'NAGALAND', 'TRIPURA') THEN 'North'

    WHEN UPPER(CLUSTER) IN (
        'BANGALORE', 'MANGALORE', 'KERALA', 'KARNATAKA','TAMIL NADU', 'HYDERABAD', 'AP', 'MAHARASHTRA','ODISHA','CHHATTISGARH') THEN 'South'

    ELSE 'OTHERS'
END AS ZONE,   
       ROUND((base_stock * category_mix) / NULLIF(dept_ideal, 0), 0) AS ideal_option_count
FROM main_data;


create or replace table snitch_db.maplemonk.offline_plus_store_delta as 
WITH params AS (
    SELECT
        DATE_TRUNC('MONTH', CURRENT_DATE()) AS month_start,
        DATEADD(MONTH, 1, DATE_TRUNC('MONTH', CURRENT_DATE())) AS next_month_start,
        DATEADD(DAY, -30, CURRENT_DATE()) AS opening_date
),

exclusive_stores AS (
    SELECT UPPER(TRIM(column1)) AS store_key
    FROM VALUES
   ('SNITCH - COFO - VIZAG'),
    ('SNITCH - COCO - VIJAYWADA'),
    ('SNITCH - COFO - RAJAHMUNDRY'),
    ('SNITCH - COCO - BANASHANKARI'),
    ('SNITCH - COCO - BEL ROAD'),
    ('SNITCH - COCO - INDIRANAGAR'),
    ('SNITCH - COFO - KALYAN NAGAR'),
    ('SNITCH - COFO - BRIGADE ROAD'),
    ('SNITCH - COCO - JAYANAGAR'),
    ('SNITCH - COCO - HSR LAYOUT'),
    ('SNITCH - COCO - AIRPORT ROAD BNG'),
    ('SNITCH - COFO - RAJAJINAGAR'),
    ('SNITCH - COCO - HENNUR'),
    ('SNITCH - COCO - RR NAGAR'),
    ('SNITCH - COFO - BILASPUR'),
    ('SNITCH - COCO - JANAKPURI'),
    ('SNITCH - COCO - ROHINI'),
    ('SNITCH - COCO - MOTI NAGAR'),
    ('SNITCH - COCO - LAJPAT NAGAR'),
    ('SNITCH - COCO - KAMLANAGAR'),
    ('SNITCH - COCO - CG ROAD'),
    ('SNITCH - FOCO - TRION'),
    ('SNITCH - FOCO - SHYAMAL'),
    ('SNITCH - FOCO - SINDHUBHAVAN'),
    ('SNITCH - FOCO - YAGNIK'),
    ('SNITCH - FOCO - POLARIS VIP ROAD'),
    ('SNITCH - COCO - FARIDABAD'),
    ('SNITCH - COCO - SECTOR-29'),
    ('SNITCH - COCO - AIRIA MALL'),
    ('SNITCH - COCO - DLF CYBERHUB'),
    ('SNITCH - COFO - TOLICHOWKI'),
    ('SNITCH - COFO - HIMAYAT NAGAR'),
    ('SNITCH - COFO - KUKATPALLY'),
    ('SNITCH - COFO - SARATH CITY'),
    ('SNITCH - COFO - KOTHAPET'),
    ('SNITCH - COFO - BANJARA HILLS'),
    ('SNITCH - COFO - GATEWAY MALL'),
    ('SNITCH - COFO - MYSURU'),
    ('SNITCH - COFO - HUBLI'),
    ('SNITCH - COCO - SAHAKARNAGAR'),
    ('SNITCH - COCO - LULU MALL TVM'),
    ('SNITCH - COFO - NASHIK'),
    ('SNITCH - COFO - DAHISAR'),
    ('SNITCH - COFO - VIVIANA THANE'),
    ('SNITCH - COFO - SKY CITY OBEROI'),
    ('SNITCH - COFO - INORBIT VASHI'),
    ('SNITCH - COFO - COLABA'),
    ('SNITCH - COFO - LODHA XPERIA'),
    ('SNITCH - COFO - BANER'),
    ('SNITCH - COFO - PMC KURLA'),
    ('SNITCH - COCO - HINJAWADI PHASE -1'),
    ('SNITCH - COFO - AMANORA'),
    ('SNITCH - FOCO - PHOENIX PRIDE OF INDIA'),
    ('SNITCH - FOCO - DB MALL'),
    ('SNITCH - COCO - ESPLANADE MALL'),
    ('SNITCH - COCO - HLP MOHALI MALL'),
    ('SNITCH - COCO - BRS DOWNTOWN'),
    ('SNITCH - FOCO - VAISHALI NAGAR'),
    ('SNITCH - COFO - PALLADIUM CHENNAI'),
    ('SNITCH - COFO - PONDY BAZAAR'),
    ('SNITCH - COFO - EXPRESS AVENUE'),
    ('SNITCH - COCO - PROZONE MALL CMBT'),
    ('SNITCH - COCO - SECTOR-50'),
    ('SNITCH - COCO - MALL OF INDIA'),
    ('SNITCH - FOCO - PALASSIO MALL'),
    ('SNITCH - FOCO - LULU LUCKNOW'),
    ('SNITCH - COCO - INDIA EXPO PLAZA'),
    ('SNITCH - FOCO - PRAYAGRAJ'),
    ('SNITCH - COFO - RAJPURA ROAD'),
    ('SNITCH - COCO - PARK STREET'),
    ('SNITCH - COFO - SGS MALL'),
    ('SNITCH - COFO - MAGNETO MALL'),
    ('SNITCH - COCO - HILITE'),
    ('SNITCH - COCO - KARNAL'),
    ('SNITCH - COFO - INFINITI ANDHERI'),
    ('SNITCH - COCO - HESARAGHATTA'),
    ('SNITCH - COCO - LAJPAT NAGAR -2'),
    ('SNITCH - COFO - KANKARBAGH'),
    ('SNITCH - COCO - ELAN MIRACLE'),
    ('SNITCH - COCO - YELAHANKA')
),

category_mix AS (
    SELECT
        column1::VARCHAR AS store_type,
        UPPER(TRIM(column2::VARCHAR)) AS category_key,
        column3::NUMBER(10,4) AS mix_ratio
    FROM VALUES
        ('EXCLUSIVE', 'JEANS',     0.15),
        ('EXCLUSIVE', 'SHIRTS',    0.50),
        ('EXCLUSIVE', 'TROUSERS',  0.15),
        ('EXCLUSIVE', 'T-SHIRTS',  0.20),
        ('REGULAR',   'SHIRTS',    0.80),
        ('REGULAR',   'T-SHIRTS',  0.20)
),

plus_base_agg AS (
    SELECT
        UPPER(TRIM(TO_VARCHAR(store))) AS store_key,
        SUM(
            COALESCE(
                TRY_TO_NUMBER(
                    REPLACE(
                        TRIM(TO_VARCHAR("Plus_Size_(Options)")),
                        ',',
                        ''
                    )
                ),
                0
            )
        ) AS plus_size_options
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_LONG_TAIL_SHEET1
    WHERE LOWER(TRIM(TO_VARCHAR(plus_size))) = 'yes'
    GROUP BY 1
),

plus_base AS (
    SELECT
        p.store_key,
        p.plus_size_options,
        p.plus_size_options * CASE
            WHEN e.store_key IS NOT NULL THEN 12
            ELSE 8
        END AS plus_base_stock,
        IFF(
            e.store_key IS NOT NULL,
            'EXCLUSIVE',
            'REGULAR'
        ) AS store_type
    FROM plus_base_agg p
    LEFT JOIN exclusive_stores e
        ON p.store_key = e.store_key
),

branch_code_map AS (
    SELECT
        UPPER(TRIM(marketplace_mapped)) AS store_key,
        MAX(NULLIF(TRIM(branch_code), '')) AS branch_code
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_PLUS_STORE_DELTA
    WHERE NULLIF(TRIM(branch_code), '') IS NOT NULL
    GROUP BY 1
),

metafields_sku AS (
    SELECT
        UPPER(TRIM(sku_group)) AS sku_group,

        MAX(
            NULLIF(
                UPPER(TRIM(designs)),
                ''
            )
        ) AS designs,

        MAX(
            NULLIF(
                UPPER(TRIM(collar)),
                ''
            )
        ) AS collar,

        MAX(
            NULLIF(
                UPPER(TRIM(fit)),
                ''
            )
        ) AS fit

    FROM SNITCH_DB.MAPLEMONK.METAFIELDS_DATA

    WHERE
        LEFT(UPPER(TRIM(sku_group)),4) IN (
            '4BBL','4BCA','4BCD','4BCH','4BHD',
            '4BJE','4BJK','4BJO','4BOS','4BPL',
            '4BRN','4BSH','4BSW','4BTR','4MBG'
        )
        OR LEFT(UPPER(TRIM(sku_group)),5) IN (
            '4BSFS','4BSHS','4BSWT'
        )

    GROUP BY 1
),

requirement_raw AS (
    SELECT
        UPPER(TRIM(TO_VARCHAR(category))) AS category_key,

        CASE
            WHEN UPPER(TRIM(TO_VARCHAR(category))) = 'SHIRTS'
            THEN
                CASE
                    WHEN NULLIF(
                        UPPER(TRIM(TO_VARCHAR(meta))),
                        ''
                    ) IS NULL
                    THEN NULL

                    WHEN UPPER(TRIM(TO_VARCHAR(meta))) = 'SOLID'
                    THEN 'SOLID'

                    WHEN UPPER(TRIM(TO_VARCHAR(meta))) IN ('CHECK','CHECKS')
                    THEN 'CHECKS'

                    WHEN UPPER(TRIM(TO_VARCHAR(meta))) IN ('STRIPE','STRIPES')
                    THEN 'STRIPES'

                    ELSE 'OTHERS'
                END

            WHEN UPPER(TRIM(TO_VARCHAR(category))) IN (
                'T-SHIRTS',
                'JEANS',
                'TROUSERS'
            )
            THEN NULLIF(
                UPPER(TRIM(TO_VARCHAR(meta))),
                ''
            )

            ELSE 'ALL'
        END AS meta_key,

        NULLIF(
            TRIM(TO_VARCHAR("META_MIX%")),
            ''
        ) AS meta_mix_pct_raw,

        COALESCE(
            TRY_TO_DATE(TRIM(TO_VARCHAR("DATE")), 'DD/MM/YYYY'),
            TRY_TO_DATE(TRIM(TO_VARCHAR("DATE")), 'DD-MM-YYYY'),
            TRY_TO_DATE(TRIM(TO_VARCHAR("DATE")), 'YYYY-MM-DD'),
            TRY_TO_DATE(TRIM(TO_VARCHAR("DATE")))
        ) AS plan_date,

        COALESCE(
            TRY_TO_NUMBER(
                REPLACE(
                    TRIM(TO_VARCHAR(opening)),
                    ',',
                    ''
                )
            ),
            0
        ) AS req_base,

        COALESCE(
            TRY_TO_NUMBER(
                REPLACE(
                    TRIM(TO_VARCHAR(target)),
                    ',',
                    ''
                )
            ),
            0
        ) AS target

    FROM SNITCH_DB.MAPLEMONK.GS_OFFLINE_PLUS_REQ

    WHERE UPPER(TRIM(TO_VARCHAR(style))) = 'PLUS'
),

requirement_clean AS (
    SELECT
        r.*,

        CASE
            WHEN category_key NOT IN (
                'SHIRTS',
                'T-SHIRTS',
                'JEANS',
                'TROUSERS'
            )
            THEN 1

            WHEN meta_key IS NULL
            THEN 1

            WHEN meta_mix_pct_raw IS NULL
            THEN 0

            WHEN POSITION('%' IN meta_mix_pct_raw) > 0
            THEN
                COALESCE(
                    TRY_TO_NUMBER(
                        REPLACE(meta_mix_pct_raw,'%','')
                    ),
                    0
                ) / 100

            WHEN COALESCE(
                TRY_TO_NUMBER(meta_mix_pct_raw),
                0
            ) > 1
            THEN
                COALESCE(
                    TRY_TO_NUMBER(meta_mix_pct_raw),
                    0
                ) / 100

            ELSE
                COALESCE(
                    TRY_TO_NUMBER(meta_mix_pct_raw),
                    0
                )
        END AS meta_mix_ratio

    FROM requirement_raw r
),

current_month_requirement AS (
    SELECT
        r.category_key,
        r.meta_key,

        CASE
            WHEN r.category_key IN (
                'SHIRTS',
                'T-SHIRTS',
                'JEANS',
                'TROUSERS'
            )
            THEN SUM(r.meta_mix_ratio)
            ELSE 1
        END AS meta_mix_ratio,

        SUM(r.req_base) AS required_base_stock,
        MAX(r.target) AS current_month_target

    FROM requirement_clean r

    CROSS JOIN params p

    WHERE r.plan_date >= p.month_start
      AND r.plan_date < p.next_month_start

    GROUP BY
        r.category_key,
        r.meta_key
),

opening_base AS (
    SELECT
        UPPER(TRIM(d.marketplace_mapped)) AS store_key,
        UPPER(TRIM(d.new_category)) AS category_key,

        CASE
            WHEN UPPER(TRIM(d.new_category)) = 'SHIRTS'
            THEN
                CASE
                    WHEN NULLIF(
                        UPPER(TRIM(d.designs)),
                        ''
                    ) IS NULL
                    THEN NULL

                    WHEN UPPER(TRIM(d.designs)) = 'SOLID'
                    THEN 'SOLID'

                    WHEN UPPER(TRIM(d.designs)) IN ('CHECK','CHECKS')
                    THEN 'CHECKS'

                    WHEN UPPER(TRIM(d.designs)) IN ('STRIPE','STRIPES')
                    THEN 'STRIPES'

                    ELSE 'OTHERS'
                END

            WHEN UPPER(TRIM(d.new_category)) = 'T-SHIRTS'
            THEN NULLIF(
                UPPER(TRIM(d.collar_new)),
                ''
            )

            WHEN UPPER(TRIM(d.new_category)) IN (
                'JEANS',
                'TROUSERS'
            )
            THEN mf.fit

            ELSE 'ALL'
        END AS meta_key,

        SUM(
            COALESCE(d.inventory,0)
        ) AS opening_inventory

    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER_DAILY_REPORT_1 d

    INNER JOIN plus_base p
        ON UPPER(TRIM(d.marketplace_mapped)) = p.store_key

    LEFT JOIN metafields_sku mf
        ON UPPER(TRIM(d.sku_group)) = mf.sku_group

    CROSS JOIN params pr

    WHERE d."DATE" = pr.opening_date

      AND d.marketplace_mapped NOT ILIKE '%WH - %'

      AND (
            LEFT(UPPER(TRIM(d.sku_group)),4) IN (
                '4BBL','4BCA','4BCD','4BCH','4BHD',
                '4BJE','4BJK','4BJO','4BOS','4BPL',
                '4BRN','4BSH','4BSW','4BTR','4MBG'
            )
            OR LEFT(UPPER(TRIM(d.sku_group)),5) IN (
                '4BSFS','4BSHS','4BSWT'
            )
          )

    GROUP BY 1,2,3
),

current_sku_stock AS (
    SELECT
        COALESCE(
            NULLIF(TRIM(o.branch_code),''),
            bm.branch_code
        ) AS branch_code,

        TRIM(o.marketplace_mapped) AS marketplace_mapped,
        UPPER(TRIM(o.marketplace_mapped)) AS store_key,

        o.cluster,

        TRIM(o.new_category) AS category,
        UPPER(TRIM(o.new_category)) AS category_key,

        UPPER(TRIM(o.sku_group)) AS sku_group,

        CASE
            WHEN UPPER(TRIM(o.new_category)) = 'SHIRTS'
            THEN
                CASE
                    WHEN NULLIF(
                        UPPER(TRIM(o.designs)),
                        ''
                    ) IS NULL
                    THEN NULL

                    WHEN UPPER(TRIM(o.designs)) = 'SOLID'
                    THEN 'SOLID'

                    WHEN UPPER(TRIM(o.designs)) IN ('CHECK','CHECKS')
                    THEN 'CHECKS'

                    WHEN UPPER(TRIM(o.designs)) IN ('STRIPE','STRIPES')
                    THEN 'STRIPES'

                    ELSE 'OTHERS'
                END

            WHEN UPPER(TRIM(o.new_category)) = 'T-SHIRTS'
            THEN NULLIF(
                UPPER(TRIM(o.collar_new)),
                ''
            )

            WHEN UPPER(TRIM(o.new_category)) IN (
                'JEANS',
                'TROUSERS'
            )
            THEN COALESCE(
                mf.fit,
                NULLIF(
                    UPPER(TRIM(o.fit)),
                    ''
                )
            )

            ELSE 'ALL'
        END AS meta_key,

        SUM(COALESCE(o.inventory,0)) AS inventory,
        SUM(COALESCE(o.jit_qty,0)) AS jit_qty,
        SUM(COALESCE(o.fresh_inventory,0)) AS fresh_inventory,
        SUM(COALESCE(o.sales_last_30_days,0)) AS sales_l30d,
        SUM(COALESCE(o.sales_last_15_days,0)) AS sales_l15d,
        SUM(COALESCE(o.sales_last_7_days,0)) AS sales_l7d,

        SUM(
            COALESCE(o.xl3_units,0)
            + COALESCE(o.jit_3xl_units,0)
        ) AS size_3xl,

        SUM(
            COALESCE(o.xl4_units,0)
            + COALESCE(o.jit_4xl_units,0)
        ) AS size_4xl,

        SUM(
            COALESCE(o.xl5_units,0)
            + COALESCE(o.jit_5xl_units,0)
        ) AS size_5xl,

        SUM(
            COALESCE(o.xl6_units,0)
            + COALESCE(o.jit_6xl_units,0)
        ) AS size_6xl

    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER o

    INNER JOIN plus_base p
        ON UPPER(TRIM(o.marketplace_mapped)) = p.store_key

    LEFT JOIN branch_code_map bm
        ON UPPER(TRIM(o.marketplace_mapped)) = bm.store_key

    LEFT JOIN metafields_sku mf
        ON UPPER(TRIM(o.sku_group)) = mf.sku_group

    WHERE o.marketplace_mapped NOT ILIKE '%WH - %'

      AND NULLIF(TRIM(o.new_category),'') IS NOT NULL

      AND (
            LEFT(UPPER(TRIM(o.sku_group)),4) IN (
                '4BBL','4BCA','4BCD','4BCH','4BHD',
                '4BJE','4BJK','4BJO','4BOS','4BPL',
                '4BRN','4BSH','4BSW','4BTR','4MBG'
            )
            OR LEFT(UPPER(TRIM(o.sku_group)),5) IN (
                '4BSFS','4BSHS','4BSWT'
            )
          )

    GROUP BY
        1,2,3,4,5,6,7,8
),

current_sku_enriched AS (
    SELECT
        c.*,

        IFF(size_3xl > 0,1,0)
        + IFF(size_4xl > 0,1,0)
        + IFF(size_5xl > 0,1,0)
        + IFF(size_6xl > 0,1,0)
            AS available_sizes

    FROM current_sku_stock c
),

current_base AS (
    SELECT
        branch_code,
        marketplace_mapped,
        store_key,
        cluster,
        category,
        category_key,
        meta_key,

        SUM(inventory) AS inventory,
        SUM(jit_qty) AS jit_qty,
        SUM(fresh_inventory) AS fresh_inventory,

        SUM(inventory + jit_qty) AS total_inventory,

        SUM(size_3xl) AS size_3xl,
        SUM(size_4xl) AS size_4xl,
        SUM(size_5xl) AS size_5xl,
        SUM(size_6xl) AS size_6xl,

        SUM(
            IFF(
                available_sizes >= 3,
                inventory + jit_qty,
                0
            )
        ) AS full_size_inventory,

        SUM(sales_l30d) AS sales_l30d,
        SUM(sales_l15d) AS sales_l15d,
        SUM(sales_l7d) AS sales_l7d,

        COUNT(
            DISTINCT IFF(
                inventory + jit_qty > 0,
                sku_group,
                NULL
            )
        ) AS total_skus,

        COUNT(
            DISTINCT IFF(
                inventory + jit_qty > 0
                AND available_sizes < 3,
                sku_group,
                NULL
            )
        ) AS cut_size_skus,

        COUNT(
            DISTINCT IFF(
                inventory + jit_qty > 0
                AND available_sizes >= 3,
                sku_group,
                NULL
            )
        ) AS current_meta_options

    FROM current_sku_enriched

    GROUP BY
        branch_code,
        marketplace_mapped,
        store_key,
        cluster,
        category,
        category_key,
        meta_key
),

category_options AS (
    SELECT
        store_key,
        category_key,

        SUM(current_meta_options)
            AS current_category_options

    FROM current_base

    GROUP BY 1,2
),

store_category_master AS (
    SELECT DISTINCT
        branch_code,
        marketplace_mapped,
        store_key,
        cluster,
        category,
        category_key

    FROM current_base
),

meta_master AS (
    SELECT DISTINCT
        category_key,
        meta_key

    FROM current_month_requirement

    WHERE category_key IN (
        'SHIRTS',
        'T-SHIRTS',
        'JEANS',
        'TROUSERS'
    )

    UNION

    SELECT DISTINCT
        category_key,
        meta_key

    FROM current_base

    WHERE category_key IN (
        'SHIRTS',
        'T-SHIRTS',
        'JEANS',
        'TROUSERS'
    )

    UNION

    SELECT DISTINCT
        category_key,
        meta_key

    FROM opening_base

    WHERE category_key IN (
        'SHIRTS',
        'T-SHIRTS',
        'JEANS',
        'TROUSERS'
    )
),

row_keys AS (
    SELECT
        s.branch_code,
        s.marketplace_mapped,
        s.store_key,
        s.cluster,
        s.category,
        s.category_key,
        m.meta_key

    FROM store_category_master s

    INNER JOIN meta_master m
        ON s.category_key = m.category_key

    WHERE s.category_key IN (
        'SHIRTS',
        'T-SHIRTS',
        'JEANS',
        'TROUSERS'
    )

    UNION ALL

    SELECT
        s.branch_code,
        s.marketplace_mapped,
        s.store_key,
        s.cluster,
        s.category,
        s.category_key,
        'ALL'

    FROM store_category_master s

    WHERE s.category_key NOT IN (
        'SHIRTS',
        'T-SHIRTS',
        'JEANS',
        'TROUSERS'
    )
),

base AS (
    SELECT
        r.branch_code,
        r.marketplace_mapped,
        r.store_key,
        r.cluster,
        r.category,
        r.category_key,
        r.meta_key,

        COALESCE(o.opening_inventory,0) AS opening_inventory,
        COALESCE(c.inventory,0) AS inventory,
        COALESCE(c.jit_qty,0) AS jit_qty,
        COALESCE(c.fresh_inventory,0) AS fresh_inventory,
        COALESCE(c.total_inventory,0) AS total_inventory,
        COALESCE(c.full_size_inventory,0) AS full_size_inventory,
        COALESCE(c.size_3xl,0) AS size_3xl,
        COALESCE(c.size_4xl,0) AS size_4xl,
        COALESCE(c.size_5xl,0) AS size_5xl,
        COALESCE(c.size_6xl,0) AS size_6xl,
        COALESCE(c.sales_l30d,0) AS sales_l30d,
        COALESCE(c.sales_l15d,0) AS sales_l15d,
        COALESCE(c.sales_l7d,0) AS sales_l7d,
        COALESCE(c.total_skus,0) AS total_skus,
        COALESCE(c.cut_size_skus,0) AS cut_size_skus,
        COALESCE(c.current_meta_options,0) AS current_meta_options,
        COALESCE(co.current_category_options,0) AS current_category_options

    FROM row_keys r

    LEFT JOIN current_base c
        ON r.store_key = c.store_key
       AND r.category_key = c.category_key
       AND EQUAL_NULL(r.meta_key,c.meta_key)

    LEFT JOIN opening_base o
        ON r.store_key = o.store_key
       AND r.category_key = o.category_key
       AND EQUAL_NULL(r.meta_key,o.meta_key)

    LEFT JOIN category_options co
        ON r.store_key = co.store_key
       AND r.category_key = co.category_key
),

b2b AS (
    SELECT
        UPPER(TRIM(j.final_store)) AS store_key,
        UPPER(TRIM(j.category)) AS category_key,

        CASE
            WHEN UPPER(TRIM(j.category)) = 'SHIRTS'
            THEN
                CASE
                    WHEN mf.designs IS NULL
                    THEN NULL

                    WHEN mf.designs = 'SOLID'
                    THEN 'SOLID'

                    WHEN mf.designs IN ('CHECK','CHECKS')
                    THEN 'CHECKS'

                    WHEN mf.designs IN ('STRIPE','STRIPES')
                    THEN 'STRIPES'

                    ELSE 'OTHERS'
                END

            WHEN UPPER(TRIM(j.category)) = 'T-SHIRTS'
            THEN mf.collar

            WHEN UPPER(TRIM(j.category)) IN (
                'JEANS',
                'TROUSERS'
            )
            THEN mf.fit

            ELSE 'ALL'
        END AS meta_key,

        SUM(
            COALESCE(j.qty,0)
        ) AS fresh_in_jit

    FROM SNITCH_DB.MAPLEMONK.B2B_JOURNEY j

    INNER JOIN plus_base p
        ON UPPER(TRIM(j.final_store)) = p.store_key

    LEFT JOIN metafields_sku mf
        ON UPPER(TRIM(j.sku)) = mf.sku_group

    WHERE COALESCE(
        UPPER(TRIM(j.final_status)),
        ''
    ) <> 'INWARDED'

      AND UPPER(TRIM(j.type)) LIKE '%FRESH%'

      AND (
            LEFT(UPPER(TRIM(j.sku)),4) IN (
                '4BBL','4BCA','4BCD','4BCH','4BHD',
                '4BJE','4BJK','4BJO','4BOS','4BPL',
                '4BRN','4BSH','4BSW','4BTR','4MBG'
            )
            OR LEFT(UPPER(TRIM(j.sku)),5) IN (
                '4BSFS','4BSHS','4BSWT'
            )
          )

    GROUP BY 1,2,3
),

final_calc AS (
    SELECT
        b.*,

        p.store_type,
        p.plus_base_stock,
        p.plus_size_options,

        COALESCE(
            cm.mix_ratio,
            0
        ) AS category_mix_ratio,

        CASE
            WHEN b.category_key IN (
                'SHIRTS',
                'T-SHIRTS',
                'JEANS',
                'TROUSERS'
            )
            THEN COALESCE(req.meta_mix_ratio,0)
            ELSE 1
        END AS meta_mix_ratio,

        COALESCE(
            req.required_base_stock,
            0
        ) AS required_base_stock,

        COALESCE(
            req.current_month_target,
            0
        ) AS current_month_target,

        COALESCE(
            j.fresh_in_jit,
            0
        ) AS fresh_in_jit,

        GREATEST(
            b.jit_qty
            - COALESCE(j.fresh_in_jit,0),
            0
        ) AS replenishment_in_jit,

        ROUND(
            p.plus_size_options
            * COALESCE(cm.mix_ratio,0),
            0
        ) AS category_ideal_options

    FROM base b

    INNER JOIN plus_base p
        ON b.store_key = p.store_key

    LEFT JOIN category_mix cm
        ON p.store_type = cm.store_type
       AND b.category_key = cm.category_key

    LEFT JOIN current_month_requirement req
        ON b.category_key = req.category_key
       AND EQUAL_NULL(b.meta_key,req.meta_key)

    LEFT JOIN b2b j
        ON b.store_key = j.store_key
       AND b.category_key = j.category_key
       AND EQUAL_NULL(b.meta_key,j.meta_key)
),

final_output AS (
    SELECT
        f.*,

        GREATEST(
            COALESCE(category_ideal_options,0)
            - COALESCE(current_category_options,0),
            0
        ) AS category_option_gap,

        CASE
            WHEN category_key IN (
                'SHIRTS',
                'T-SHIRTS',
                'JEANS',
                'TROUSERS'
            )
            THEN
                ROUND(
                    COALESCE(category_ideal_options,0)
                    * COALESCE(meta_mix_ratio,0),
                    0
                )
            ELSE 0
        END AS meta_ideal_options,

        CASE
            WHEN category_key IN (
                'SHIRTS',
                'T-SHIRTS',
                'JEANS',
                'TROUSERS'
            )
            THEN
                GREATEST(
                    ROUND(
                        COALESCE(category_ideal_options,0)
                        * COALESCE(meta_mix_ratio,0),
                        0
                    )
                    - COALESCE(current_meta_options,0),
                    0
                )
            ELSE 0
        END AS meta_option_gap

    FROM final_calc f
)

SELECT
    branch_code AS "BRANCH_CODE",
    marketplace_mapped AS "MARKETPLACE_MAPPED",
    cluster AS "CLUSTER",
    category AS "CATEGORY",
    store_type AS "STORE_TYPE",

    TO_VARCHAR(
        ROUND(
            COALESCE(category_mix_ratio,0) * 100,
            1
        )
    ) || '%' AS "CAT_MIX%",

    CASE
        WHEN category_key IN (
            'SHIRTS',
            'T-SHIRTS',
            'JEANS',
            'TROUSERS'
        )
        THEN meta_key
    END AS "META",

    CASE
        WHEN category_key IN (
            'SHIRTS',
            'T-SHIRTS',
            'JEANS',
            'TROUSERS'
        )
        THEN
            TO_VARCHAR(
                ROUND(
                    COALESCE(meta_mix_ratio,0) * 100,
                    1
                )
            ) || '%'
        ELSE '0.0%'
    END AS "META_MIX%",

    COALESCE(required_base_stock,0) AS "REQ_BASE",

    ROW_NUMBER() OVER (
        PARTITION BY
            category_key,
            meta_key,
            required_base_stock
        ORDER BY
            marketplace_mapped,
            branch_code
    ) AS "REQ_BASE_RANK",

    COALESCE(current_month_target,0) AS "TARGET",

    COALESCE(
        plus_base_stock,
        0
    ) AS "PLUS_BASE_STOCK",

    ROW_NUMBER() OVER (
        PARTITION BY
            store_key,
            plus_base_stock
        ORDER BY
            category,
            meta_key
    ) AS "BASE_RANK",

    COALESCE(opening_inventory,0) AS "OPENING_INVENTORY",
    COALESCE(inventory,0) AS "INVENTORY",
    COALESCE(jit_qty,0) AS "JIT_QTY",
    COALESCE(fresh_inventory,0) AS "FRESH_INVENTORY",
    COALESCE(fresh_in_jit,0) AS "FRESH_IN_JIT",
    COALESCE(replenishment_in_jit,0) AS "REPLENISHMENT_IN_JIT",
    COALESCE(total_inventory,0) AS "TOTAL_INVENTORY",
    COALESCE(full_size_inventory,0) AS "FULL_SIZE_INVENTORY",
    COALESCE(size_3xl,0) AS "3XL",
    COALESCE(size_4xl,0) AS "4XL",
    COALESCE(size_5xl,0) AS "5XL",
    COALESCE(size_6xl,0) AS "6XL",
    COALESCE(sales_l30d,0) AS "SALES_L30D",
    COALESCE(sales_l15d,0) AS "SALES_L15D",
    COALESCE(sales_l7d,0) AS "SALES_L7D",
    COALESCE(total_skus,0) AS "TOTAL_SKUS",
    COALESCE(cut_size_skus,0) AS "CUT_SIZE_SKUS",
    COALESCE(category_ideal_options,0) AS "CATEGORY_IDEAL_OPTIONS",
    COALESCE(current_category_options,0) AS "CATEGORY_CURRENT_OPTIONS",
    COALESCE(category_option_gap,0) AS "CATEGORY_OPTION_GAP",
    COALESCE(meta_ideal_options,0) AS "META_IDEAL_OPTIONS",

    CASE
        WHEN category_key IN (
            'SHIRTS',
            'T-SHIRTS',
            'JEANS',
            'TROUSERS'
        )
        THEN COALESCE(current_meta_options,0)
        ELSE 0
    END AS "META_CURRENT_OPTIONS",

    COALESCE(
        meta_option_gap,
        0
    ) AS "META_OPTION_GAP"

FROM final_output

ORDER BY
    marketplace_mapped,
    category,
    meta_key NULLS FIRST;
    

   
   
   
   
  CREATE OR REPLACE TABLE snitch_db.maplemonk.outward_options_offline AS
WITH BASE AS (
    SELECT
        BRANCH_CODE,
        MARKETPLACE_MAPPED,
        UPPER(SKU_GROUP) AS SKU_GROUP,
        INVENTORY,
        JIT_QTY,
        (XS_UNITS + JIT_XS_UNITS)  AS TTL_XS,
        (S_UNITS + JIT_S_UNITS)    AS TTL_S,
        (M_UNITS + JIT_M_UNITS)    AS TTL_M,
        (L_UNITS + JIT_L_UNITS)    AS TTL_L,
        (XL_UNITS + JIT_XL_UNITS)  AS TTL_XL,
        (XXL_UNITS + JIT_2XL_UNITS) AS TTL_XXL,
        (XL3_UNITS + JIT_3XL_UNITS) AS TTL_3XL,
        (XL4_UNITS + JIT_4XL_UNITS) AS TTL_4XL,
        (XL5_UNITS + JIT_5XL_UNITS) AS TTL_5XL,
        (XL6_UNITS + JIT_6XL_UNITS) AS TTL_6XL,
        NEW_CATEGORY,
        STYLE,
        NUM_SIZE_AVAILABLE,
        FRESH_INVENTORY
    FROM SNITCH_DB.MAPLEMONK.OFFLINE_MASTER
    WHERE
        UPPER(NEW_CATEGORY) NOT IN ('BAGS','BELTS','PERFUMES','SHOES','SUNGLASSES')
        AND NEW_CATEGORY IS NOT NULL
        AND BRANCH_CODE IS NOT NULL
        AND UPPER(MARKETPLACE_MAPPED) NOT IN (
            'SNITCH - WH - B2B','SNITCH - WH - SR','SNITCH - MARKET PLACE - SLIKK',
            'SNITCH - SNITCH X','SNITCH - WH - RAJASTHAN','SNITCH - WH - U.P',
            'SNITCH - WH - M P','SNITCH - WH - GUJARAT'
        )
),
CUT_SIZE_FLAGS AS (
    SELECT
        BRANCH_CODE,
        NEW_CATEGORY,
        SKU_GROUP,
        CASE
            WHEN UPPER(SKU_GROUP) LIKE '4MBG%'
              OR UPPER(SKU_GROUP) LIKE '4BRN%'
              OR UPPER(SKU_GROUP) LIKE '4BPL%'
              OR UPPER(SKU_GROUP) LIKE '4BTR%'
              OR UPPER(SKU_GROUP) LIKE '4BCH%'
              OR UPPER(SKU_GROUP) LIKE '4BJE%'
              OR UPPER(SKU_GROUP) LIKE '4BJK%'
              OR UPPER(SKU_GROUP) LIKE '4BSW%'
              OR UPPER(SKU_GROUP) LIKE '4BHD%'
              OR UPPER(SKU_GROUP) LIKE '4BOS%'
              OR UPPER(SKU_GROUP) LIKE '4BSHS%'
              OR UPPER(SKU_GROUP) LIKE '4BSFS%'
              OR UPPER(SKU_GROUP) LIKE '4BSH%'
              OR UPPER(SKU_GROUP) LIKE '4BBL%'
              OR UPPER(SKU_GROUP) LIKE '4BCA%'
              OR UPPER(SKU_GROUP) LIKE '4BSWT%'
              OR UPPER(SKU_GROUP) LIKE '4BCD%'
              OR UPPER(SKU_GROUP) LIKE '4BJO%'
            THEN
              CASE WHEN (
                (CASE WHEN TTL_3XL > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_4XL > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_5XL > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_6XL > 0 THEN 1 ELSE 0 END)
              ) < 3 THEN 'YES' ELSE 'NO' END
            ELSE
              CASE WHEN (
                (CASE WHEN TTL_S   > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_M   > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_L   > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_XL  > 0 THEN 1 ELSE 0 END)
              ) < 3
              OR (
                (CASE WHEN TTL_XS  > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_S   > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_M   > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_L   > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_XL  > 0 THEN 1 ELSE 0 END) +
                (CASE WHEN TTL_XXL > 0 THEN 1 ELSE 0 END)
              ) < 4
              THEN 'YES' ELSE 'NO' END
        END AS CUT_SIZE
    FROM BASE
),

FULL_ONLY AS (
    SELECT DISTINCT BRANCH_CODE, NEW_CATEGORY, SKU_GROUP
    FROM CUT_SIZE_FLAGS
    WHERE CUT_SIZE = 'NO'
),

FRESH_OPTS AS (
    SELECT DISTINCT
        b.BRANCH_CODE,
        b.NEW_CATEGORY,
        b.SKU_GROUP
    FROM BASE b
    JOIN CUT_SIZE_FLAGS c
      ON c.BRANCH_CODE = b.BRANCH_CODE
     AND c.NEW_CATEGORY = b.NEW_CATEGORY
     AND c.SKU_GROUP    = b.SKU_GROUP
    WHERE c.CUT_SIZE = 'YES'
      AND b.INVENTORY > 0
      AND b.INVENTORY = b.FRESH_INVENTORY
),

AGG AS (
    SELECT
        x.BRANCH_CODE,
        x.NEW_CATEGORY,
        COUNT(DISTINCT fo.SKU_GROUP) AS full_only_options,
        COUNT(DISTINCT fr.SKU_GROUP) AS fresh_options_in_cutsize
    FROM (
        SELECT DISTINCT BRANCH_CODE, NEW_CATEGORY FROM FULL_ONLY
        UNION
        SELECT DISTINCT BRANCH_CODE, NEW_CATEGORY FROM FRESH_OPTS
    ) x
    LEFT JOIN FULL_ONLY  fo ON fo.BRANCH_CODE = x.BRANCH_CODE AND fo.NEW_CATEGORY = x.NEW_CATEGORY
    LEFT JOIN FRESH_OPTS fr ON fr.BRANCH_CODE = x.BRANCH_CODE AND fr.NEW_CATEGORY = x.NEW_CATEGORY
    GROUP BY x.BRANCH_CODE, x.NEW_CATEGORY
)
SELECT 
    b.branch_name,
    b.branch_code,
    b.category,
    b.base_stock,
    b.category_mix,
    b.ideal_option_count,
    ROUND(b.ideal_option_count * 1.00) AS to_be_maintained_option_count,
    b.total_skus,
    COALESCE(a.full_only_options, 0) AS full_only_options,
    COALESCE(a.fresh_options_in_cutsize, 0) AS fresh_options_in_cutsize,
    GREATEST(
        b.total_skus 
        - COALESCE(a.full_only_options, 0) 
        - COALESCE(a.fresh_options_in_cutsize, 0), 
        0
    ) AS outward_options,
    b.total_skus 
    - GREATEST(
        b.total_skus 
        - COALESCE(a.full_only_options, 0) 
        - COALESCE(a.fresh_options_in_cutsize, 0), 
        0
    ) AS final_SKUs
FROM SNITCH_DB.MAPLEMONK.STORE_CATEGORY_DELTA AS b
LEFT JOIN AGG a
    ON a.BRANCH_CODE = b.BRANCH_CODE
   AND a.NEW_CATEGORY = b.CATEGORY
ORDER BY b.branch_code, b.category;   
CREATE OR REPLACE TABLE snitch_db.maplemonk.offline_non_replen_cut AS

WITH
wh_loose AS (
    SELECT
        warehouse_location AS zone,
        UPPER(sku_group)   AS sku_group,
        MIN(category)      AS category,
        SUM(COALESCE(xs_units, 0))  AS wh_xs,
        SUM(COALESCE(s_units, 0))   AS wh_s,
        SUM(COALESCE(m_units, 0))   AS wh_m,
        SUM(COALESCE(l_units, 0))   AS wh_l,
        SUM(COALESCE(xl_units, 0))  AS wh_xl,
        SUM(COALESCE(xxl_units, 0)) AS wh_xxl,
        SUM(COALESCE(xl3_units, 0)) AS wh_3xl,
        SUM(COALESCE(xl4_units, 0)) AS wh_4xl,
        SUM(COALESCE(xl5_units, 0)) AS wh_5xl,
        SUM(COALESCE(xl6_units, 0)) AS wh_6xl
    FROM snitch_db.maplemonk.availability_master_v2_merged
    GROUP BY 1, 2
),

prepack_ratio AS (
    SELECT * FROM VALUES
        ('TOP', 16, 'XS', 1), ('TOP', 16, 'S', 3), ('TOP', 16, 'M', 4), ('TOP', 16, 'L', 4), ('TOP', 16, 'XL', 3), ('TOP', 16, 'XXL', 1),
        ('TOP', 12, 'XS', 1), ('TOP', 12, 'S', 2), ('TOP', 12, 'M', 3), ('TOP', 12, 'L', 3), ('TOP', 12, 'XL', 2), ('TOP', 12, 'XXL', 1),
        ('TOP', 11, 'XS', 1), ('TOP', 11, 'S', 2), ('TOP', 11, 'M', 3), ('TOP', 11, 'L', 3), ('TOP', 11, 'XL', 2),
        ('TOP', 6,  'S', 1),  ('TOP', 6,  'M', 2), ('TOP', 6,  'L', 2), ('TOP', 6,  'XL', 1),
        ('TOP', 4,  '3XL', 1), ('TOP', 4, '4XL', 1), ('TOP', 4, '5XL', 1), ('TOP', 4, '6XL', 1),
        ('BOTTOM', 16, '28', 1), ('BOTTOM', 16, '30', 3), ('BOTTOM', 16, '32', 4), ('BOTTOM', 16, '34', 4), ('BOTTOM', 16, '36', 3), ('BOTTOM', 16, '38', 1),
        ('BOTTOM', 12, '28', 1), ('BOTTOM', 12, '30', 2), ('BOTTOM', 12, '32', 3), ('BOTTOM', 12, '34', 3), ('BOTTOM', 12, '36', 2), ('BOTTOM', 12, '38', 1),
        ('BOTTOM', 11, '28', 1), ('BOTTOM', 11, '30', 2), ('BOTTOM', 11, '32', 3), ('BOTTOM', 11, '34', 3), ('BOTTOM', 11, '36', 2),
        ('BOTTOM', 6,  '30', 1), ('BOTTOM', 6,  '32', 2), ('BOTTOM', 6,  '34', 2), ('BOTTOM', 6,  '36', 1),
        ('BOTTOM', 4,  '40', 1), ('BOTTOM', 4,  '42', 1), ('BOTTOM', 4,  '44', 1), ('BOTTOM', 4,  '46', 1)
    AS t(garment_type, depth, size, units_per_pack)
),

pp_base AS (
    SELECT
        IFF(UPPER(facility) LIKE '%NORTH%', 'North', 'South') AS zone,
        UPPER(SPLIT_PART("Item SkuCode", '-', 2) || '-' || SPLIT_PART("Item SkuCode", '-', 3)) AS sku_group,
        CASE
            WHEN (SPLIT_PART("Item SkuCode",'-',2) || '-' || SPLIT_PART("Item SkuCode",'-',3)) ILIKE '%MSQ%'
                THEN NULL
            WHEN "Item SkuCode" ILIKE 'PP-%'
                THEN TRY_TO_NUMBER(SPLIT_PART("Item SkuCode",'-',4))
            WHEN REGEXP_LIKE(SPLIT_PART("Item SkuCode",'-',1), '^PP[0-9]+$', 'i')
                THEN TRY_TO_NUMBER(REGEXP_SUBSTR(SPLIT_PART("Item SkuCode",'-',1), '[0-9]+'))
        END AS depth,
        SUM(inventory) AS packs
    FROM snitch_db.maplemonk.unicommerce_live_inventory
    WHERE "Item SkuCode" ILIKE 'PP%'
      AND inventory > 0
      AND NOT (
          (SPLIT_PART("Item SkuCode",'-',2) || '-' || SPLIT_PART("Item SkuCode",'-',3)) = '4JE131-03'
          AND REGEXP_LIKE("Item SkuCode", '^PP16-4JE131-03-[0-9]{4}-[0-9]+$', 'i')
      )
    GROUP BY 1, 2, 3
),

sku_category AS (
    SELECT sku_group, MIN(category) AS category
    FROM wh_loose
    GROUP BY 1
),

wh_prepack AS (
    SELECT
        p.zone,
        p.sku_group,
        SUM(IFF(r.size IN ('XS','28'),  p.packs * r.units_per_pack, 0)) AS wh_xs,
        SUM(IFF(r.size IN ('S','30'),   p.packs * r.units_per_pack, 0)) AS wh_s,
        SUM(IFF(r.size IN ('M','32'),   p.packs * r.units_per_pack, 0)) AS wh_m,
        SUM(IFF(r.size IN ('L','34'),   p.packs * r.units_per_pack, 0)) AS wh_l,
        SUM(IFF(r.size IN ('XL','36'),  p.packs * r.units_per_pack, 0)) AS wh_xl,
        SUM(IFF(r.size IN ('XXL','38'), p.packs * r.units_per_pack, 0)) AS wh_xxl,
        SUM(IFF(r.size IN ('3XL','40'), p.packs * r.units_per_pack, 0)) AS wh_3xl,
        SUM(IFF(r.size IN ('4XL','42'), p.packs * r.units_per_pack, 0)) AS wh_4xl,
        SUM(IFF(r.size IN ('5XL','44'), p.packs * r.units_per_pack, 0)) AS wh_5xl,
        SUM(IFF(r.size IN ('6XL','46'), p.packs * r.units_per_pack, 0)) AS wh_6xl
    FROM pp_base p
    LEFT JOIN sku_category c ON p.sku_group = c.sku_group
    JOIN prepack_ratio r
      ON r.depth = p.depth
     AND r.garment_type = IFF(UPPER(c.category) IN ('BELTS','BOXERS','CARGO PANTS','CHINOS','JEANS',
                                                   'JOGGERS & TRACKPANTS','SHORTS','TROUSERS'),
                              'BOTTOM', 'TOP')
    GROUP BY 1, 2
),

wh_inv AS (
    SELECT
        zone, sku_group,
        SUM(wh_xs)  AS wh_xs,  SUM(wh_s)   AS wh_s,   SUM(wh_m)   AS wh_m,
        SUM(wh_l)   AS wh_l,   SUM(wh_xl)  AS wh_xl,  SUM(wh_xxl) AS wh_xxl,
        SUM(wh_3xl) AS wh_3xl, SUM(wh_4xl) AS wh_4xl, SUM(wh_5xl) AS wh_5xl,
        SUM(wh_6xl) AS wh_6xl
    FROM (
        SELECT zone, sku_group, wh_xs, wh_s, wh_m, wh_l, wh_xl, wh_xxl,
               wh_3xl, wh_4xl, wh_5xl, wh_6xl
        FROM wh_loose
        UNION ALL
        SELECT * FROM wh_prepack
    )
    GROUP BY 1, 2
),

store_zone AS (
    SELECT DISTINCT branch_code, zone
    FROM snitch_db.maplemonk.store_category_delta
),

store_cut_size AS (
    SELECT
        om.branch_code,
        sz.zone,
        om.marketplace_mapped,
        UPPER(om.sku_group) AS sku_group,
        om.inventory,
        om.jit_qty,
        om.new_category,
        om.designs,
        om.collar_new,
        om.sleeve_type,
        om.fit,
        om.style,
        om.material_new,
        COALESCE(om.XS_UNITS,0)  + COALESCE(om.JIT_XS_UNITS,0)  AS qty_xs,
        COALESCE(om.S_UNITS,0)   + COALESCE(om.JIT_S_UNITS,0)   AS qty_s,
        COALESCE(om.M_UNITS,0)   + COALESCE(om.JIT_M_UNITS,0)   AS qty_m,
        COALESCE(om.L_UNITS,0)   + COALESCE(om.JIT_L_UNITS,0)   AS qty_l,
        COALESCE(om.XL_UNITS,0)  + COALESCE(om.JIT_XL_UNITS,0)  AS qty_xl,
        COALESCE(om.XXL_UNITS,0) + COALESCE(om.JIT_2XL_UNITS,0) AS qty_xxl,
        COALESCE(om.XL3_UNITS,0) + COALESCE(om.JIT_3XL_UNITS,0) AS qty_3xl,
        COALESCE(om.XL4_UNITS,0) + COALESCE(om.JIT_4XL_UNITS,0) AS qty_4xl,
        COALESCE(om.XL5_UNITS,0) + COALESCE(om.JIT_5XL_UNITS,0) AS qty_5xl,
        COALESCE(om.XL6_UNITS,0) + COALESCE(om.JIT_6XL_UNITS,0) AS qty_6xl,
        IFF(qty_xs  > 0, 1, 0) AS s_xs,
        IFF(qty_s   > 0, 1, 0) AS s_s,
        IFF(qty_m   > 0, 1, 0) AS s_m,
        IFF(qty_l   > 0, 1, 0) AS s_l,
        IFF(qty_xl  > 0, 1, 0) AS s_xl,
        IFF(qty_xxl > 0, 1, 0) AS s_xxl,
        IFF(qty_3xl > 0, 1, 0) AS s_3xl,
        IFF(qty_4xl > 0, 1, 0) AS s_4xl,
        IFF(qty_5xl > 0, 1, 0) AS s_5xl,
        IFF(qty_6xl > 0, 1, 0) AS s_6xl,
        LEFT(UPPER(om.sku_group), 4) IN ('4MBG','4BRN','4BPL','4BTR','4BCH','4BJE','4BJK',
                                         '4BSW','4BHD','4BOS','4BSH','4BSF','4BBL','4BCA',
                                         '4BCD','4BJO') AS is_plus
    FROM snitch_db.maplemonk.offline_master om
    LEFT JOIN store_zone sz
        ON om.branch_code = sz.branch_code
    WHERE om.new_category NOT IN ('Belts', 'Bags', 'Shoes', 'Sunglasses', 'Perfumes')
      AND om.inventory + om.jit_qty > 0
      AND om.base_stock IS NOT NULL
),

cut_size_only AS (
    SELECT *, 'YES' AS cut_size_at_store
    FROM store_cut_size s
    WHERE IFF(s.is_plus,
              (s.s_3xl + s.s_4xl + s.s_5xl + s.s_6xl) < 3,
              (s.s_s + s.s_m + s.s_l + s.s_xl) < 3
              OR (s.s_xs + s.s_s + s.s_m + s.s_l + s.s_xl + s.s_xxl) < 4)
),

with_replenishment AS (
    SELECT
        c.*,
        IFF(c.qty_xs  + COALESCE(w.wh_xs,0)  > 2, 1, 0) AS r_xs,
        IFF(c.qty_s   + COALESCE(w.wh_s,0)   > 3, 1, 0) AS r_s,
        IFF(c.qty_m   + COALESCE(w.wh_m,0)   > 5, 1, 0) AS r_m,
        IFF(c.qty_l   + COALESCE(w.wh_l,0)   > 5, 1, 0) AS r_l,
        IFF(c.qty_xl  + COALESCE(w.wh_xl,0)  > 3, 1, 0) AS r_xl,
        IFF(c.qty_xxl + COALESCE(w.wh_xxl,0) > 2, 1, 0) AS r_xxl,
        IFF(c.qty_3xl + COALESCE(w.wh_3xl,0) > 3, 1, 0) AS r_3xl,
        IFF(c.qty_4xl + COALESCE(w.wh_4xl,0) > 3, 1, 0) AS r_4xl,
        IFF(c.qty_5xl + COALESCE(w.wh_5xl,0) > 3, 1, 0) AS r_5xl,
        IFF(c.qty_6xl + COALESCE(w.wh_6xl,0) > 3, 1, 0) AS r_6xl
    FROM cut_size_only c
    LEFT JOIN wh_inv w
        ON w.zone = c.zone
       AND w.sku_group = c.sku_group
)

SELECT
    branch_code, zone, marketplace_mapped, sku_group, inventory, jit_qty,
    new_category, designs, collar_new, sleeve_type, fit, style, material_new,
    cut_size_at_store,
    'YES' AS cut_size_after_replenishment
FROM with_replenishment r
WHERE IFF(r.is_plus,
          (r.r_3xl + r.r_4xl + r.r_5xl + r.r_6xl) < 3,
          (r.r_s + r.r_m + r.r_l + r.r_xl) < 3
          OR (r.r_xs + r.r_s + r.r_m + r.r_l + r.r_xl + r.r_xxl) < 4);
CREATE OR REPLACE TABLE snitch_db.maplemonk.ecosystem_cut_1 AS

WITH
wh AS (
    SELECT
        UPPER(sku_group)  AS sku_group,
        'WH'              AS channel,
        MIN(category)     AS category,
        MIN(product_name) AS product_name,
        SUM(sellable_inventory) AS inventory,
        SUM(xs_units)  AS xs,  SUM(s_units)   AS s,   SUM(m_units)   AS m,
        SUM(l_units)   AS l,   SUM(xl_units)  AS xl,  SUM(xxl_units) AS xxl,
        SUM(xl3_units) AS xl3, SUM(xl4_units) AS xl4, SUM(xl5_units) AS xl5,
        SUM(xl6_units) AS xl6
    FROM snitch_db.maplemonk.availability_master_v2_merged
    WHERE sku_group NOT LIKE '%_T'
    GROUP BY 1
),
offline AS (
    SELECT
        UPPER(sku_group)     AS sku_group,
        'OFF'                AS channel,
        MIN(new_category)    AS category,
        NULL                 AS product_name,
        SUM(inventory) + SUM(jit_qty) AS inventory,
        SUM(xs_units  + jit_xs_units)  AS xs,  SUM(s_units   + jit_s_units)   AS s,
        SUM(m_units   + jit_m_units)   AS m,   SUM(l_units   + jit_l_units)   AS l,
        SUM(xl_units  + jit_xl_units)  AS xl,  SUM(xxl_units + jit_2xl_units) AS xxl,
        SUM(xl3_units + jit_3xl_units) AS xl3, SUM(xl4_units + jit_4xl_units) AS xl4,
        SUM(xl5_units + jit_5xl_units) AS xl5, SUM(xl6_units + jit_6xl_units) AS xl6
    FROM snitch_db.maplemonk.offline_master
    WHERE branch_code IN (SELECT branch_code FROM snitch_db.maplemonk.store_category_delta)
    GROUP BY 1
),
meta AS (
    SELECT
        UPPER(sku_group) AS sku_group,
        category,
        product_name
    FROM snitch_db.maplemonk.metafields_data_cleaned_v1
    QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(sku_group) ORDER BY product_name) = 1
),

sku_cat AS (
    SELECT
        COALESCE(w.sku_group, o.sku_group)                   AS sku_group,
        UPPER(COALESCE(m.category, w.category, o.category))  AS category,
        COALESCE(w.product_name, m.product_name)             AS product_name
    FROM wh w
    FULL OUTER JOIN offline o ON w.sku_group = o.sku_group
    LEFT JOIN meta m          ON m.sku_group = COALESCE(w.sku_group, o.sku_group)
),
prepack_ratio AS (
    SELECT * FROM VALUES
        ('TOP', 16, 'XS', 1), ('TOP', 16, 'S', 3), ('TOP', 16, 'M', 4), ('TOP', 16, 'L', 4), ('TOP', 16, 'XL', 3), ('TOP', 16, 'XXL', 1),
        ('TOP', 12, 'XS', 1), ('TOP', 12, 'S', 2), ('TOP', 12, 'M', 3), ('TOP', 12, 'L', 3), ('TOP', 12, 'XL', 2), ('TOP', 12, 'XXL', 1),
        ('TOP', 11, 'XS', 1), ('TOP', 11, 'S', 2), ('TOP', 11, 'M', 3), ('TOP', 11, 'L', 3), ('TOP', 11, 'XL', 2),
        ('TOP', 6,  'S', 1),  ('TOP', 6,  'M', 2), ('TOP', 6,  'L', 2), ('TOP', 6,  'XL', 1),
        ('TOP', 4,  '3XL', 1), ('TOP', 4, '4XL', 1), ('TOP', 4, '5XL', 1), ('TOP', 4, '6XL', 1),
        ('BOTTOM', 16, '28', 1), ('BOTTOM', 16, '30', 3), ('BOTTOM', 16, '32', 4), ('BOTTOM', 16, '34', 4), ('BOTTOM', 16, '36', 3), ('BOTTOM', 16, '38', 1),
        ('BOTTOM', 12, '28', 1), ('BOTTOM', 12, '30', 2), ('BOTTOM', 12, '32', 3), ('BOTTOM', 12, '34', 3), ('BOTTOM', 12, '36', 2), ('BOTTOM', 12, '38', 1),
        ('BOTTOM', 11, '28', 1), ('BOTTOM', 11, '30', 2), ('BOTTOM', 11, '32', 3), ('BOTTOM', 11, '34', 3), ('BOTTOM', 11, '36', 2),
        ('BOTTOM', 6,  '30', 1), ('BOTTOM', 6,  '32', 2), ('BOTTOM', 6,  '34', 2), ('BOTTOM', 6,  '36', 1),
        ('BOTTOM', 4,  '40', 1), ('BOTTOM', 4,  '42', 1), ('BOTTOM', 4,  '44', 1), ('BOTTOM', 4,  '46', 1)
    AS t(garment_type, depth, size, units_per_pack)
),

pp_base AS (
    SELECT
        UPPER(SPLIT_PART("Item SkuCode", '-', 2) || '-' || SPLIT_PART("Item SkuCode", '-', 3)) AS sku_group,
        CASE
            WHEN (SPLIT_PART("Item SkuCode",'-',2) || '-' || SPLIT_PART("Item SkuCode",'-',3)) ILIKE '%MSQ%'
                THEN NULL
            WHEN "Item SkuCode" ILIKE 'PP-%'
                THEN TRY_TO_NUMBER(SPLIT_PART("Item SkuCode",'-',4))
            WHEN REGEXP_LIKE(SPLIT_PART("Item SkuCode",'-',1), '^PP[0-9]+$', 'i')
                THEN TRY_TO_NUMBER(REGEXP_SUBSTR(SPLIT_PART("Item SkuCode",'-',1), '[0-9]+'))
        END AS depth,
        SUM(inventory) AS packs
    FROM snitch_db.maplemonk.unicommerce_live_inventory
    WHERE "Item SkuCode" ILIKE 'PP%'
      AND inventory > 0
      AND NOT (
          (SPLIT_PART("Item SkuCode",'-',2) || '-' || SPLIT_PART("Item SkuCode",'-',3)) = '4JE131-03'
          AND REGEXP_LIKE("Item SkuCode", '^PP16-4JE131-03-[0-9]{4}-[0-9]+$', 'i')
      )
    GROUP BY 1, 2
),

prepack AS (
    SELECT
        p.sku_group,
        'PP'  AS channel,
        NULL  AS category,
        NULL  AS product_name,
        SUM(p.packs * r.units_per_pack) AS inventory,
        SUM(IFF(r.size IN ('XS','28'),  p.packs * r.units_per_pack, 0)) AS xs,
        SUM(IFF(r.size IN ('S','30'),   p.packs * r.units_per_pack, 0)) AS s,
        SUM(IFF(r.size IN ('M','32'),   p.packs * r.units_per_pack, 0)) AS m,
        SUM(IFF(r.size IN ('L','34'),   p.packs * r.units_per_pack, 0)) AS l,
        SUM(IFF(r.size IN ('XL','36'),  p.packs * r.units_per_pack, 0)) AS xl,
        SUM(IFF(r.size IN ('XXL','38'), p.packs * r.units_per_pack, 0)) AS xxl,
        SUM(IFF(r.size IN ('3XL','40'), p.packs * r.units_per_pack, 0)) AS xl3,
        SUM(IFF(r.size IN ('4XL','42'), p.packs * r.units_per_pack, 0)) AS xl4,
        SUM(IFF(r.size IN ('5XL','44'), p.packs * r.units_per_pack, 0)) AS xl5,
        SUM(IFF(r.size IN ('6XL','46'), p.packs * r.units_per_pack, 0)) AS xl6
    FROM pp_base p
    LEFT JOIN sku_cat c ON p.sku_group = c.sku_group
    LEFT JOIN meta    m ON p.sku_group = m.sku_group
    JOIN prepack_ratio r
      ON r.depth = p.depth
     AND r.garment_type = IFF(UPPER(COALESCE(c.category, m.category)) IN ('BELTS','BOXERS','CARGO PANTS','CHINOS','JEANS',
                                            'JOGGERS & TRACKPANTS','SHORTS','TROUSERS'),
                              'BOTTOM', 'TOP')
    GROUP BY 1
),
units AS (
    SELECT * FROM wh
    UNION ALL
    SELECT * FROM offline
    UNION ALL
    SELECT * FROM prepack
),

units_all AS (
    SELECT sku_group, channel, inventory, inventory AS total_units,
           xs, s, m, l, xl, xxl, xl3, xl4, xl5, xl6
    FROM units

    UNION ALL
    SELECT
        sku_group, 'ECO', 0, SUM(inventory),
        SUM(xs), SUM(s), SUM(m), SUM(l), SUM(xl), SUM(xxl),
        SUM(xl3), SUM(xl4), SUM(xl5), SUM(xl6)
    FROM units
    GROUP BY 1

    UNION ALL
    SELECT
        sku_group, 'WH_TOTAL', 0, SUM(inventory),
        SUM(xs), SUM(s), SUM(m), SUM(l), SUM(xl), SUM(xxl),
        SUM(xl3), SUM(xl4), SUM(xl5), SUM(xl6)
    FROM units
    WHERE channel IN ('WH', 'PP')
    GROUP BY 1
),
sku_info AS (
    SELECT DISTINCT
        u.sku_group,
        COALESCE(c.category, UPPER(m.category))   AS category,
        COALESCE(c.product_name, m.product_name)  AS product_name
    FROM units u
    LEFT JOIN sku_cat c ON u.sku_group = c.sku_group
    LEFT JOIN meta    m ON u.sku_group = m.sku_group
),
channel_sets AS (
    SELECT
        u.sku_group,
        u.channel,
        COALESCE(u.inventory, 0) AS inventory,
        COALESCE(GREATEST(
            CASE
                WHEN u.sku_group LIKE '4MTL00%' THEN FLOOR((COALESCE(u.total_units,0) - 1) / 1)
                WHEN u.sku_group LIKE '4MSFR%'  THEN FLOOR((COALESCE(u.total_units,0) - 2) / 12)
                WHEN u.sku_group LIKE 'SN%'     THEN FLOOR((COALESCE(u.total_units,0) - 1) / 4)
                WHEN u.sku_group LIKE 'BP%'     THEN FLOOR((COALESCE(u.total_units,0) - 1) / 3)
                WHEN u.sku_group LIKE '4MCP%'   THEN FLOOR((COALESCE(u.total_units,0) - 1) / 3)
                WHEN u.sku_group LIKE 'SH0%' THEN
                    LEAST(FLOOR((COALESCE(u.s,0)-1)/2), FLOOR((COALESCE(u.m,0)-1)/2),
                          FLOOR((COALESCE(u.l,0)-1)/2), FLOOR((COALESCE(u.xl,0)-1)/2))
                WHEN u.sku_group LIKE '4MBL%' THEN
                    LEAST(FLOOR((COALESCE(u.m,0)-1)/2), FLOOR((COALESCE(u.xl,0)-1)/2),
                          FLOOR((COALESCE(u.xl3,0)-1)/2))
                WHEN u.sku_group LIKE ANY ('4MBG%', '%4BJ002%', '4BRN%', '4BPL%', '4BTR%', '4BCH%',
                                           '4BJE%', '4BJK%', '4BSW%', '4BHD%', '4BOS%', '4BSHS%',
                                           '4BSFS%', '4BSH%', '4BBL%', '4BCA%', '4BSWT%', '4BCD%',
                                           '4BJO%') THEN
                    LEAST(FLOOR((COALESCE(u.xl3,0)-1)/3), FLOOR((COALESCE(u.xl4,0)-1)/3),
                          FLOOR((COALESCE(u.xl5,0)-1)/2), FLOOR((COALESCE(u.xl6,0)-1)/2))
                ELSE
                    LEAST(FLOOR((COALESCE(u.s,0)-1)/3), FLOOR((COALESCE(u.m,0)-1)/4),
                          FLOOR((COALESCE(u.l,0)-1)/4), FLOOR((COALESCE(u.xl,0)-1)/3))
            END, 0), 0) AS size_sets
    FROM units_all u
)
SELECT
    i.sku_group,
    i.product_name,
    i.category,
    SUM(IFF(c.channel = 'WH',  c.inventory, 0))      AS wh_inventory,
    SUM(IFF(c.channel = 'PP',  c.inventory, 0))      AS prepack_inventory,
    SUM(IFF(c.channel = 'OFF', c.inventory, 0))      AS offline_inventory,
    SUM(c.inventory)                                 AS total_inventory,
    SUM(IFF(c.channel = 'WH_TOTAL', c.size_sets, 0)) AS wh_size_sets,
    SUM(IFF(c.channel = 'OFF', c.size_sets, 0))      AS offline_size_sets,
    SUM(IFF(c.channel = 'ECO', c.size_sets, 0))      AS ecosystem_size_sets,
    IFF(ecosystem_size_sets < 5, 'YES', 'NO')        AS ecosystem_cut
FROM channel_sets c
JOIN sku_info i ON c.sku_group = i.sku_group
GROUP BY 1, 2, 3
HAVING wh_inventory + prepack_inventory + offline_inventory > 0;

create or replace table snitch_db.maplemonk.STORE_FRONT_BOH_DAILY as 
WITH metabase_detail AS (
    SELECT
        UPPER(sku) AS sku,
        BRANCH_CODE::NUMBER AS branch_code,
        SUM(CASE WHEN SIMPLIFIED_LOCATION = 'BOH' THEN inventory_atp ELSE 0 END) AS boh_inv,
        SUM(CASE WHEN SIMPLIFIED_LOCATION = 'Front_office' THEN inventory_atp ELSE 0 END) AS front_office_inv,
        SUM(inventory_atp) AS metabase_total_inv
    FROM SNITCH_DB.MAPLEMONK.LOCATION_WISE_INVENTORY_METABASE
    WHERE TRIM(SNAPSHOT_DATE) = (SELECT MAX(TRIM(SNAPSHOT_DATE)) FROM SNITCH_DB.MAPLEMONK.LOCATION_WISE_INVENTORY_METABASE)
        AND sku NOT LIKE 'CB%'
        AND sku NOT LIKE 'NT%'
        AND sku NOT LIKE 'N0%'
        AND sku NOT LIKE '8909%'
        AND sku NOT LIKE '%HANGERS%'
        AND sku NOT LIKE '%UNIFORM%'
        AND sku NOT LIKE '%GIFT%'
    GROUP BY 1, 2
),
logicerp_detail AS (
    SELECT
        UPPER(ADDLITEMCODE) AS sku,
        BRANCH_CODE::NUMBER AS branch_code,
        MAX(BRANCH_NAME) AS branch_name,
        SUM(stock_qty) AS logicerp_total_inv
    FROM SNITCH_DB.MAPLEMONK.LOGICERP23_24_GET_STOCK_IN_HAND
    WHERE TRIM(DATE) = (SELECT MAX(TRIM(DATE)) FROM SNITCH_DB.MAPLEMONK.LOGICERP23_24_GET_STOCK_IN_HAND)
        AND ADDLITEMCODE NOT LIKE 'CB%'
        AND ADDLITEMCODE NOT LIKE 'NT%'
        AND ADDLITEMCODE NOT LIKE 'N0%'
        AND ADDLITEMCODE NOT LIKE '8909%'
        AND ADDLITEMCODE NOT LIKE '%HANGERS%'
        AND ADDLITEMCODE NOT LIKE '%UNIFORM%'
        AND ADDLITEMCODE NOT LIKE '%GIFT%'
    GROUP BY 1, 2
)
SELECT
    COALESCE(
        (SELECT MAX(TRIM(SNAPSHOT_DATE)) FROM SNITCH_DB.MAPLEMONK.LOCATION_WISE_INVENTORY_METABASE),
        (SELECT MAX(TRIM(DATE)) FROM SNITCH_DB.MAPLEMONK.LOGICERP23_24_GET_STOCK_IN_HAND)
    ) AS "DATE",
    COALESCE(l.branch_code, m.branch_code) AS "BRANCH_CODE",
    l.branch_name AS "BRANCH_NAME",
    COALESCE(m.sku, l.sku) AS "SKU",
    COALESCE(m.boh_inv, 0) AS "BOH_INV_METABASE",
    COALESCE(m.front_office_inv, 0) AS "FRONT_OFFICE_INV_METABASE",
    COALESCE(m.metabase_total_inv, 0) AS "TOTAL_INV_METABASE",
    COALESCE(l.logicerp_total_inv, 0) AS "TOTAL_INV_LOGIC"
FROM metabase_detail m
FULL OUTER JOIN logicerp_detail l
    ON m.sku = l.sku AND m.branch_code = l.branch_code
ORDER BY COALESCE(l.branch_code, m.branch_code), COALESCE(m.sku, l.sku);
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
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
            