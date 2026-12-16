{% set post_hook_sql %}{% raw %}
Create or replace table snitch_db.maplemonk.final_puv_verification as 
SELECT 
    _AIRBYTE_DATA:_ab_additional_properties:"SKU"::string AS "BARCODE",
    _AIRBYTE_DATA:"BILL DATE"::string AS "BILL DATE",
    _AIRBYTE_DATA:"BILL NO."::string AS "BILL NO.",
    _AIRBYTE_DATA:"BRANCH NAME"::string AS "BRANCH NAME",
    _AIRBYTE_DATA:"CATEGORY"::string AS "CATEGORY",
    _AIRBYTE_DATA:"CD VALUE"::string AS "CD VALUE",
    _AIRBYTE_DATA:"CD(%)"::string AS "CD(%)",
    _AIRBYTE_DATA:"CGST"::string AS "CGST",
    _AIRBYTE_DATA:"COMPANY NAME"::string AS "COMPANY NAME",
    _AIRBYTE_DATA:"FIT"::string AS "FIT",
    _AIRBYTE_DATA:"GRN NO."::string AS "GRN NO.",
    _AIRBYTE_DATA:"GROSS VALUE"::string AS "GROSS VALUE",
    _AIRBYTE_DATA:"HSN GROUP"::string AS "HSN GROUP",
    _AIRBYTE_DATA:"ITEM CODE"::string AS "ITEM CODE",
    _AIRBYTE_DATA:"ITEM NAME"::string AS "ITEM NAME",
    _AIRBYTE_DATA:"NET AMOUNT"::string AS "NET AMOUNT",
    _AIRBYTE_DATA:"PO ORDER DATE"::string AS "PO ORDER DATE",
    _AIRBYTE_DATA:"PO ORDER NO."::string AS "PO ORDER NO.",
    _AIRBYTE_DATA:"PRODUCT"::string AS "PRODUCT",
    SPLIT_PART(_AIRBYTE_DATA:"PUR QTY", ',', 1)::int AS "PUR QTY",
    _AIRBYTE_DATA:"RATE"::string AS "RATE",
    _AIRBYTE_DATA:"RECEIPT DATE"::string AS "RECEIPT DATE",
    _AIRBYTE_DATA:"ROUND AMOUNT"::string AS "ROUND AMOUNT",
    _AIRBYTE_DATA:"SGST/IGST"::string AS "SGST/IGST",
    _AIRBYTE_DATA:"SIZE"::string AS "SIZE",
    _AIRBYTE_DATA:"SNO."::string AS "SNO.",
    _AIRBYTE_DATA:"SUPPLIER NAME"::string AS "SUPPLIER NAME",
    _AIRBYTE_DATA:"TAX REGION"::string AS "TAX REGION",
    _AIRBYTE_DATA:"TAX-2(%)"::string AS "TAX-2(%)",
    _AIRBYTE_DATA:"TAX-2(RS)"::string AS "TAX-2(RS)",

 _AIRBYTE_DATA:"TAXABLE AMOUNT"::string AS "TAXABLE AMOUNT",
     _AIRBYTE_DATA:"GOODS IN TRANSIT"::string AS "GOODS IN TRANSIT",
    _AIRBYTE_DATA:"_ab_additional_properties"::string AS "_ab_additional_properties",
    _AIRBYTE_DATA:"_ab_source_file_last_modified"::string AS "_ab_source_file_last_modified",
    _AIRBYTE_DATA:"_ab_source_file_url"::string AS "_ab_source_file_url"

 FROM 
    snitch_db.maplemonk._AIRBYTE_RAW_puv_verification where  _AIRBYTE_DATA:"PRODUCT"::string  not in ('CARRY BAG','NON- TRADING','BIN')
;
CREATE or REPLACE TABLE SNITCH_DB.MAPLEMONK.JIT_OFFLINE_GOODS AS
Select * from (
With final as (Select * from (
Select * from (
With overall as (
Select
UPPER(CASE
    WHEN UPPER(TRIM("BARCODE")) LIKE 'PP%'
        THEN SPLIT_PART("BARCODE", '-', 2) || '-' || SPLIT_PART("BARCODE", '-', 3)
    WHEN UPPER(TRIM("BARCODE")) LIKE '4MTL00%'
        THEN TRIM("BARCODE")
    WHEN UPPER("BARCODE") LIKE '4C-%' OR UPPER("BARCODE") LIKE 'MP-%' OR UPPER("BARCODE") LIKE 'FK-%'
        THEN SPLIT_PART("BARCODE", '-', 1) || '-'
          || SPLIT_PART("BARCODE", '-', 2) || '-'
          || SPLIT_PART("BARCODE", '-', 3)
    WHEN UPPER("BARCODE") LIKE 'SH%'
        THEN LEFT("BARCODE",
                  LENGTH(UPPER("BARCODE")) - POSITION('-' IN REVERSE(UPPER("BARCODE"))))
    WHEN POSITION('-' IN "BARCODE") > 0
        THEN SPLIT_PART("BARCODE", '-', 1) || '-'
          || SPLIT_PART("BARCODE", '-', 2)
    ELSE "BARCODE" END) AS sku_group
,
 "BARCODE" AS "ITEM CODE",
 branch_code_priority ,
 "BRANCH NAME",
     CASE
        WHEN "RECEIPT DATE" LIKE '%/%/%' THEN TO_DATE("RECEIPT DATE", 'DD/MM/YYYY')
        WHEN "RECEIPT DATE" LIKE '%-%-%' THEN TO_DATE("RECEIPT DATE", 'DD-MM-YYYY')
    ELSE NULL
    END AS git_date,
 'PUV' AS git_source,
 SUM("PUR QTY") AS qty,
 'PUV Verification Pending' as Status,
DATEDIFF(
    DAY,
    git_date,
    CURRENT_DATE
) AS aging
from (
SELECT  a.*,
b.branch_code_priority
FROM
    snitch_db.maplemonk.final_puv_verification a
    left join
(
SELECT
    DISTINCT e."BRANCH NAME",
    s.branch_code_priority
FROM
    snitch_db.maplemonk.final_puv_verification e
LEFT JOIN
    snitch_db.maplemonk.storepriority s
ON
    e."BRANCH NAME" LIKE '%' || s.branch_name_priority || '%') b
    on a."BRANCH NAME" =b."BRANCH NAME" where lower("GOODS IN TRANSIT") = 'true') GROUP BY 1,2,3,4,5
   Union ALL
Select
UPPER(CASE
    WHEN UPPER(TRIM("SKU")) LIKE 'PP%'
        THEN SPLIT_PART("SKU", '-', 2) || '-' || SPLIT_PART("SKU", '-', 3)
    WHEN UPPER(TRIM("SKU")) LIKE '4MTL00%'
        THEN TRIM("SKU")
    WHEN UPPER("SKU") LIKE '4C-%' OR UPPER("SKU") LIKE 'MP-%' OR UPPER("SKU") LIKE 'FK-%'
        THEN SPLIT_PART("SKU", '-', 1) || '-'
          || SPLIT_PART("SKU", '-', 2) || '-'
          || SPLIT_PART("SKU", '-', 3)
    WHEN UPPER("SKU") LIKE 'SH%'
        THEN LEFT("SKU",
                  LENGTH(UPPER("SKU")) - POSITION('-' IN REVERSE(UPPER("SKU"))))
    WHEN POSITION('-' IN "SKU") > 0
        THEN SPLIT_PART("SKU", '-', 1) || '-'
          || SPLIT_PART("SKU", '-', 2)
    ELSE "SKU" END) AS sku_group
,* from (
with git as (select final_store::TEXT as FINAL_STORE, order_date, sku, final_status , sum(qty) as q1 from snitch_db.maplemonk.b2b_journey where final_status not in ('INWARDED') AND ORDER_NAME NOT LIKE '%QC%'
group by 1,2,3,4
),
branch as (select store_name::TEXT as STORE_NAME , store_code from snitch_db.maplemonk.OFFLINE_STORE_DETAILED_MAPPING)
select g.sku, b.store_code as branch_code, g.final_store as store, g.order_date, 'B2B' as git_source, g.q1 as qty, g.final_status as status, current_date - g.order_date as aging
from git g left join branch b on g.final_store::TEXT = b.store_name
)
)
,
deatilas as
(
select * from (
select
UPPER(CASE
    WHEN UPPER(TRIM(sku_group)) LIKE 'PP%'
        THEN SPLIT_PART(sku_group, '-', 2) || '-' || SPLIT_PART(sku_group, '-', 3)
    WHEN UPPER(TRIM(sku_group)) LIKE '4MTL00%'
        THEN TRIM(sku_group)
    WHEN UPPER(sku_group) LIKE '4C-%' OR UPPER(sku_group) LIKE 'MP-%' OR UPPER(sku_group) LIKE 'FK-%'
        THEN SPLIT_PART(sku_group, '-', 1) || '-'
          || SPLIT_PART(sku_group, '-', 2) || '-'
          || SPLIT_PART(sku_group, '-', 3)
    WHEN UPPER(sku_group) LIKE 'SH%'
        THEN LEFT(sku_group,
                  LENGTH(UPPER(sku_group)) - POSITION('-' IN REVERSE(UPPER(sku_group))))
    WHEN POSITION('-' IN sku_group) > 0
        THEN SPLIT_PART(sku_group, '-', 1) || '-'
          || SPLIT_PART(sku_group, '-', 2)
    ELSE sku_group END) AS sku_group,
product_name,
category,
final_ros,
natural_ros,
sku_class
from snitch_db.maplemonk.availability_master_v2
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY 1) = 1
)
,prepack_ratio AS (
    SELECT * FROM VALUES
        ('TOP', 16, 'XS', 1), ('TOP', 16, 'S', 3), ('TOP', 16, 'M', 4), ('TOP', 16, 'L', 4), ('TOP', 16, 'XL', 3), ('TOP', 16, 'XXL', 1),        ('TOP', 12, 'XS', 1), ('TOP', 12, 'S', 2), ('TOP', 12, 'M', 3), ('TOP', 12, 'L', 3), ('TOP', 12, 'XL', 2), ('TOP', 12, 'XXL', 1),
        ('TOP', 11, 'XS', 1), ('TOP', 11, 'S', 2), ('TOP', 11, 'M', 3), ('TOP', 11, 'L', 3), ('TOP', 11, 'XL', 2),
        ('TOP', 6,  'S', 1),  ('TOP', 6,  'M', 2), ('TOP', 6,  'L', 2), ('TOP', 6,  'XL', 1),
        ('TOP', 4,  '3XL', 1), ('TOP', 4, '4XL', 1), ('TOP', 4, '5XL', 1), ('TOP', 4, '6XL', 1),
        ('BOTTOM', 16, '28', 1), ('BOTTOM', 16, '30', 3), ('BOTTOM', 16, '32', 4), ('BOTTOM', 16, '34', 4), ('BOTTOM', 16, '36', 3), ('BOTTOM', 16, '38', 1),
        ('BOTTOM', 12, '28', 1), ('BOTTOM', 12, '30', 2), ('BOTTOM', 12, '32', 3), ('BOTTOM', 12, '34', 3), ('BOTTOM', 12, '36', 2), ('BOTTOM', 12, '38', 1),        ('BOTTOM', 11, '28', 1), ('BOTTOM', 11, '30', 2), ('BOTTOM', 11, '32', 3), ('BOTTOM', 11, '34', 3), ('BOTTOM', 11, '36', 2),
        ('BOTTOM', 6,  '30', 1), ('BOTTOM', 6,  '32', 2), ('BOTTOM', 6,  '34', 2), ('BOTTOM', 6,  '36', 1),
        ('BOTTOM', 4,  '40', 1), ('BOTTOM', 4,  '42', 1), ('BOTTOM', 4,  '44', 1), ('BOTTOM', 4,  '46', 1)
    AS t(garment_type, depth, size, units_per_pack)
),
meta AS (
    SELECT
        UPPER(sku_group) AS sku_group,
        product_name,
        category
    FROM snitch_db.maplemonk.metafields_data_cleaned_v1
    QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(sku_group) ORDER BY product_name) = 1
)
SELECT
    a.*,
    COALESCE(b.product_name, m2.product_name) AS product_name,
    UPPER(COALESCE(b.category, m2.category))  AS category,
    b.final_ros AS online_final_ros,
    b.natural_ros AS online_natural_ros,
    b.sku_class
FROM (
    SELECT
        o.sku_group,
        CASE WHEN r.size IS NOT NULL THEN o.sku_group || '-' || r.size
             ELSE o."ITEM CODE" END                    AS "ITEM CODE",
        o.branch_code_priority,
        o."BRANCH NAME",
        o.git_date,
        o.git_source,
        CASE
            WHEN r.size IS NOT NULL AND o.git_source = 'B2B'
                THEN DIV0(o.qty, o.pp_depth) * r.units_per_pack
            ELSE o.qty * COALESCE(r.units_per_pack, 1)    
        END                                            AS qty,
        o.status,
        o.aging
    FROM (
        SELECT ov.*,
            CASE
                WHEN ov.sku_group ILIKE '%MSQ%' THEN NULL
                WHEN ov."ITEM CODE" ILIKE 'PP-%'
                    THEN TRY_TO_NUMBER(SPLIT_PART(ov."ITEM CODE", '-', 4))
                WHEN REGEXP_LIKE(SPLIT_PART(ov."ITEM CODE", '-', 1), '^PP[0-9]+$', 'i')
                    THEN TRY_TO_NUMBER(REGEXP_SUBSTR(SPLIT_PART(ov."ITEM CODE", '-', 1), '[0-9]+'))
            END AS pp_depth
        FROM overall ov
    ) o
    LEFT JOIN deatilas d
        ON o.sku_group = d.sku_group
    LEFT JOIN meta m
        ON UPPER(o.sku_group) = m.sku_group
    LEFT JOIN prepack_ratio r
        ON  o.pp_depth = r.depth
        AND r.garment_type = CASE
                WHEN UPPER(COALESCE(d.category, m.category)) IN ('BELTS', 'BOXERS', 'CARGO PANTS','CHINOS', 'JEANS','JOGGERS & TRACKPANTS', 'SHORTS', 'TROUSERS')
                    THEN 'BOTTOM'
                ELSE 'TOP'
            END
) a
LEFT JOIN deatilas b
ON a.SKU_GROUP = b.sku_group
LEFT JOIN meta m2
    ON UPPER(a.SKU_GROUP) = m2.sku_group
) where sku_group not like '%CB%'
)
),
haa as (
Select * from (
SELECT DISTINCT
    branch_code,
    marketplace_mapped,
    ROW_NUMBER() OVER (PARTITION BY branch_code ORDER BY order_date DESC) AS rn
FROM
    snitch_db.maplemonk.STORE_fact_items_offline)
WHERE
    rn = 1
)
Select a.SKU_GROUP,
 a."ITEM CODE",
 a.GIT_DATE,
 a.GIT_SOURCE,
 a.QTY,
 a.STATUS,
 a.AGING,
 a.PRODUCT_NAME,
 a.CATEGORY,
 a.ONLINE_FINAL_ROS,
 a.ONLINE_NATURAL_ROS,
 a.SKU_CLASS,
 CASE
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - INFINITY ANDHERI -MUMBAI' THEN 28
    WHEN a."BRANCH NAME" = 'SNITCH - FOCO - C ROAD        -JODHPUR' THEN 40
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - METRO MALL    -KALYAN' THEN 42
     WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNKW' THEN 48
     WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNOW' THEN 48
    ELSE COALESCE(b.branch_code, a.branch_code_priority)
END AS branch_code,
CASE
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - INFINITY ANDHERI -MUMBAI' THEN 'SNITCH - COFO - INFINITI ANDHERI'
    WHEN a."BRANCH NAME" = 'SNITCH - FOCO - C ROAD        -JODHPUR' THEN 'SNITCH - FOCO - C ROAD JODHPUR'
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - METRO MALL    -KALYAN' THEN 'SNITCH - COFO - METRO MALL'
        WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNKW' THEN 'SNITCH - FOCO - PALASSIO MALL'
        WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNOW' THEN 'SNITCH - FOCO - PALASSIO MALL'
    ELSE COALESCE(b.marketplace_mapped, a."BRANCH NAME")
END AS Store
from  final a
left join haa b
on a.branch_code_priority = b.branch_code
)
;










CREATE or REPLACE TABLE SNITCH_DB.MAPLEMONK.JIT_OFFLINE_GOODS AS
Select * from (
With final as (Select * from (
Select * from (
With overall as (
Select
UPPER(CASE
    WHEN UPPER(TRIM("BARCODE")) LIKE 'PP%'
        THEN SPLIT_PART("BARCODE", '-', 2) || '-' || SPLIT_PART("BARCODE", '-', 3)
    WHEN UPPER(TRIM("BARCODE")) LIKE '4MTL00%'
        THEN TRIM("BARCODE")
    WHEN UPPER("BARCODE") LIKE '4C-%' OR UPPER("BARCODE") LIKE 'MP-%' OR UPPER("BARCODE") LIKE 'FK-%'
        THEN SPLIT_PART("BARCODE", '-', 1) || '-'
          || SPLIT_PART("BARCODE", '-', 2) || '-'
          || SPLIT_PART("BARCODE", '-', 3)
    WHEN UPPER("BARCODE") LIKE 'SH%'
        THEN LEFT("BARCODE",
                  LENGTH(UPPER("BARCODE")) - POSITION('-' IN REVERSE(UPPER("BARCODE"))))
    WHEN POSITION('-' IN "BARCODE") > 0
        THEN SPLIT_PART("BARCODE", '-', 1) || '-'
          || SPLIT_PART("BARCODE", '-', 2)
    ELSE "BARCODE" END) AS sku_group
,
 "BARCODE" AS "ITEM CODE",
 branch_code_priority ,
 "BRANCH NAME",
     CASE
        WHEN "RECEIPT DATE" LIKE '%/%/%' THEN TO_DATE("RECEIPT DATE", 'DD/MM/YYYY')
        WHEN "RECEIPT DATE" LIKE '%-%-%' THEN TO_DATE("RECEIPT DATE", 'DD-MM-YYYY')
    ELSE NULL
    END AS git_date,
 'PUV' AS git_source,
 SUM("PUR QTY") AS qty,
 'PUV Verification Pending' as Status,
DATEDIFF(
    DAY,
    git_date,
    CURRENT_DATE
) AS aging
from (
    SELECT
        a.*,
        b.store_code AS branch_code_priority
    FROM snitch_db.maplemonk.final_puv_verification a
    LEFT JOIN (
        SELECT store_name::TEXT AS store_name, store_code
        FROM snitch_db.maplemonk.OFFLINE_STORE_DETAILED_MAPPING
    ) b
        ON a."BRANCH NAME"::TEXT = b.store_name
    WHERE LOWER("GOODS IN TRANSIT") = 'true'
) GROUP BY 1,2,3,4,5
   Union ALL
Select
UPPER(CASE
    WHEN UPPER(TRIM("SKU")) LIKE 'PP%'
        THEN SPLIT_PART("SKU", '-', 2) || '-' || SPLIT_PART("SKU", '-', 3)
    WHEN UPPER(TRIM("SKU")) LIKE '4MTL00%'
        THEN TRIM("SKU")
    WHEN UPPER("SKU") LIKE '4C-%' OR UPPER("SKU") LIKE 'MP-%' OR UPPER("SKU") LIKE 'FK-%'
        THEN SPLIT_PART("SKU", '-', 1) || '-'
          || SPLIT_PART("SKU", '-', 2) || '-'
          || SPLIT_PART("SKU", '-', 3)
    WHEN UPPER("SKU") LIKE 'SH%'
        THEN LEFT("SKU",
                  LENGTH(UPPER("SKU")) - POSITION('-' IN REVERSE(UPPER("SKU"))))
    WHEN POSITION('-' IN "SKU") > 0
        THEN SPLIT_PART("SKU", '-', 1) || '-'
          || SPLIT_PART("SKU", '-', 2)
    ELSE "SKU" END) AS sku_group
,* from (
with git as (select final_store::TEXT as FINAL_STORE, order_date, sku, final_status , sum(qty) as q1 from snitch_db.maplemonk.b2b_journey where final_status not in ('INWARDED') AND ORDER_NAME NOT LIKE '%QC%'
group by 1,2,3,4
),
branch as (select store_name::TEXT as STORE_NAME , store_code from snitch_db.maplemonk.OFFLINE_STORE_DETAILED_MAPPING)
select g.sku, b.store_code as branch_code, g.final_store as store, g.order_date, 'B2B' as git_source, g.q1 as qty, g.final_status as status, current_date - g.order_date as aging
from git g left join branch b on g.final_store::TEXT = b.store_name
)
)
,
deatilas as
(
select * from (
select
UPPER(CASE
    WHEN UPPER(TRIM(sku_group)) LIKE 'PP%'
        THEN SPLIT_PART(sku_group, '-', 2) || '-' || SPLIT_PART(sku_group, '-', 3)
    WHEN UPPER(TRIM(sku_group)) LIKE '4MTL00%'
        THEN TRIM(sku_group)
    WHEN UPPER(sku_group) LIKE '4C-%' OR UPPER(sku_group) LIKE 'MP-%' OR UPPER(sku_group) LIKE 'FK-%'
        THEN SPLIT_PART(sku_group, '-', 1) || '-'
          || SPLIT_PART(sku_group, '-', 2) || '-'
          || SPLIT_PART(sku_group, '-', 3)
    WHEN UPPER(sku_group) LIKE 'SH%'
        THEN LEFT(sku_group,
                  LENGTH(UPPER(sku_group)) - POSITION('-' IN REVERSE(UPPER(sku_group))))
    WHEN POSITION('-' IN sku_group) > 0
        THEN SPLIT_PART(sku_group, '-', 1) || '-'
          || SPLIT_PART(sku_group, '-', 2)
    ELSE sku_group END) AS sku_group,
product_name,
category,
final_ros,
natural_ros,
sku_class
from snitch_db.maplemonk.availability_master_v2
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY 1) = 1
)
,prepack_ratio AS (
    SELECT * FROM VALUES
        ('TOP', 16, 'XS', 1), ('TOP', 16, 'S', 3), ('TOP', 16, 'M', 4), ('TOP', 16, 'L', 4), ('TOP', 16, 'XL', 3), ('TOP', 16, 'XXL', 1),        ('TOP', 12, 'XS', 1), ('TOP', 12, 'S', 2), ('TOP', 12, 'M', 3), ('TOP', 12, 'L', 3), ('TOP', 12, 'XL', 2), ('TOP', 12, 'XXL', 1),
        ('TOP', 11, 'XS', 1), ('TOP', 11, 'S', 2), ('TOP', 11, 'M', 3), ('TOP', 11, 'L', 3), ('TOP', 11, 'XL', 2),
        ('TOP', 6,  'S', 1),  ('TOP', 6,  'M', 2), ('TOP', 6,  'L', 2), ('TOP', 6,  'XL', 1),
        ('TOP', 4,  '3XL', 1), ('TOP', 4, '4XL', 1), ('TOP', 4, '5XL', 1), ('TOP', 4, '6XL', 1),
        ('BOTTOM', 16, '28', 1), ('BOTTOM', 16, '30', 3), ('BOTTOM', 16, '32', 4), ('BOTTOM', 16, '34', 4), ('BOTTOM', 16, '36', 3), ('BOTTOM', 16, '38', 1),
        ('BOTTOM', 12, '28', 1), ('BOTTOM', 12, '30', 2), ('BOTTOM', 12, '32', 3), ('BOTTOM', 12, '34', 3), ('BOTTOM', 12, '36', 2), ('BOTTOM', 12, '38', 1),        ('BOTTOM', 11, '28', 1), ('BOTTOM', 11, '30', 2), ('BOTTOM', 11, '32', 3), ('BOTTOM', 11, '34', 3), ('BOTTOM', 11, '36', 2),
        ('BOTTOM', 6,  '30', 1), ('BOTTOM', 6,  '32', 2), ('BOTTOM', 6,  '34', 2), ('BOTTOM', 6,  '36', 1),
        ('BOTTOM', 4,  '40', 1), ('BOTTOM', 4,  '42', 1), ('BOTTOM', 4,  '44', 1), ('BOTTOM', 4,  '46', 1)
    AS t(garment_type, depth, size, units_per_pack)
),
meta AS (
    SELECT
        UPPER(sku_group) AS sku_group,
        product_name,
        category
    FROM snitch_db.maplemonk.metafields_data_cleaned_v1
    QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(sku_group) ORDER BY product_name) = 1
)
SELECT
    a.*,
    COALESCE(b.product_name, m2.product_name) AS product_name,
    UPPER(COALESCE(b.category, m2.category))  AS category,
    b.final_ros AS online_final_ros,
    b.natural_ros AS online_natural_ros,
    b.sku_class
FROM (
    SELECT
        o.sku_group,
        CASE WHEN r.size IS NOT NULL THEN o.sku_group || '-' || r.size
             ELSE o."ITEM CODE" END                    AS "ITEM CODE",
        o.branch_code_priority,
        o."BRANCH NAME",
        o.git_date,
        o.git_source,
        CASE
            WHEN r.size IS NOT NULL AND o.git_source = 'B2B'
                THEN DIV0(o.qty, o.pp_depth) * r.units_per_pack
            ELSE o.qty * COALESCE(r.units_per_pack, 1)
        END                                            AS qty,
        o.status,
        o.aging
    FROM (
        SELECT ov.*,
            CASE
                WHEN ov.sku_group ILIKE '%MSQ%' THEN NULL
                WHEN ov."ITEM CODE" ILIKE 'PP-%'
                    THEN TRY_TO_NUMBER(SPLIT_PART(ov."ITEM CODE", '-', 4))
                WHEN REGEXP_LIKE(SPLIT_PART(ov."ITEM CODE", '-', 1), '^PP[0-9]+$', 'i')
                    THEN TRY_TO_NUMBER(REGEXP_SUBSTR(SPLIT_PART(ov."ITEM CODE", '-', 1), '[0-9]+'))
            END AS pp_depth
        FROM overall ov
    ) o
    LEFT JOIN deatilas d
        ON o.sku_group = d.sku_group
    LEFT JOIN meta m
        ON UPPER(o.sku_group) = m.sku_group
    LEFT JOIN prepack_ratio r
        ON  o.pp_depth = r.depth
        AND r.garment_type = CASE
                WHEN UPPER(COALESCE(d.category, m.category)) IN ('BELTS', 'BOXERS', 'CARGO PANTS','CHINOS', 'JEANS','JOGGERS & TRACKPANTS', 'SHORTS', 'TROUSERS')
                    THEN 'BOTTOM'
                ELSE 'TOP'
            END
) a
LEFT JOIN deatilas b
ON a.SKU_GROUP = b.sku_group
LEFT JOIN meta m2
    ON UPPER(a.SKU_GROUP) = m2.sku_group
) where sku_group not like '%CB%'
)
),
haa as (
Select * from (
SELECT DISTINCT
    branch_code,
    marketplace_mapped,
    ROW_NUMBER() OVER (PARTITION BY branch_code ORDER BY order_date DESC) AS rn
FROM
    snitch_db.maplemonk.STORE_fact_items_offline)
WHERE
    rn = 1
)
Select a.SKU_GROUP,
 a."ITEM CODE",
 a.GIT_DATE,
 a.GIT_SOURCE,
 a.QTY,
 a.STATUS,
 a.AGING,
 a.PRODUCT_NAME,
 a.CATEGORY,
 a.ONLINE_FINAL_ROS,
 a.ONLINE_NATURAL_ROS,
 a.SKU_CLASS,
 CASE
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - INFINITY ANDHERI -MUMBAI' THEN 28
    WHEN a."BRANCH NAME" = 'SNITCH - FOCO - C ROAD        -JODHPUR' THEN 40
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - METRO MALL    -KALYAN' THEN 42
     WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNKW' THEN 48
     WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNOW' THEN 48
    ELSE COALESCE(b.branch_code, a.branch_code_priority)
END AS branch_code,
CASE
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - INFINITY ANDHERI -MUMBAI' THEN 'SNITCH - COFO - INFINITI ANDHERI'
    WHEN a."BRANCH NAME" = 'SNITCH - FOCO - C ROAD        -JODHPUR' THEN 'SNITCH - FOCO - C ROAD JODHPUR'
    WHEN a."BRANCH NAME" = 'SNITCH - COFO - METRO MALL    -KALYAN' THEN 'SNITCH - COFO - METRO MALL'
        WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNKW' THEN 'SNITCH - FOCO - PALASSIO MALL'
        WHEN a."BRANCH NAME" = 'SNITCH - FOCO - PALASSIO MALL -LUCKNOW' THEN 'SNITCH - FOCO - PALASSIO MALL'
    ELSE COALESCE(b.marketplace_mapped, a."BRANCH NAME")
END AS Store
from  final a
left join haa b
on a.branch_code_priority = b.branch_code
)
where branch_code is not null
and branch_code not in ('133')
;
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
            