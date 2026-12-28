{% set post_hook_sql %}{% raw %}
ALTER SESSION SET TIMEZONE = 'Asia/Kolkata';
CREATE OR REPLACE TABLE SNITCH_DB.MAPLEMONK.OFFLINE_MASTER AS
Select * from (
Select a.*
from (
Select a.*, 
 B.AM,
       B.RM,
       B.NSM,
       B.CITY,
       B.STATE,
       B.REGION,
       B.partner

From (
With details_23 as ( Select * from (

With offline_master as ( Select *
from (

With master_final as ( Select * From (
With complete as (
Select * from (
With overall_jit as ( 
WITH Overall_fresh as ( SELECT * FROM (

wITH OVERALL AS (Select * FROM (


sELECT * FROM (
With OFFLINE AS ( Select * from (

WITH Master AS (
    SELECT * FROM (
        WITH sku_group_data AS (
            SELECT 
                Trim(Lower(sku_group)) as sku_group,
                branch_code,
                order_date,
                suborder_quantity,
                return_quantity
            FROM (
                WITH ABS AS (
                    SELECT 
                        Trim(Lower(sku_group)) as sku_group,
                        branch_code,
                        order_date,
                        suborder_quantity
                    FROM snitch_db.MAPLEMONK.STORE_fact_items_offline  WHERE  MARKETPLACE_MAPPED NOT IN ('SNITCH - WH - EMIZA','SNITCH - WH - SR','SNITCH - WH - YELHANKA','SNITCH - WH - YELHANKA 2','SNITCH - MARKET PLACE - SLIKK','SNITCH - WH - B2B','SNITCH - WH - GUJARAT','SNITCH - WH - M P','SNITCH - WH - RAJASTHAN','SNITCH - WH - U.P','SNITCH - SNITCH X')
                     AND UPPER(DOC_PREFIX) NOT IN ('OMS','QCOM')

                ),
                ACC AS (
                    SELECT 
                        Trim(Lower(sku_group)) as sku_group,
                       branch_code,
                        order_date,
                        suborder_quantity AS return_quantity
                    FROM snitch_db.MAPLEMONK.store_returns_fact_items WHERE MARKETPLACE_MAPPED NOT IN ('SNITCH - WH - EMIZA','SNITCH - WH - SR','SNITCH - WH - YELHANKA','SNITCH - WH - YELHANKA 2','SNITCH - MARKET PLACE - SLIKK','SNITCH - WH - B2B','SNITCH - WH - GUJARAT','SNITCH - WH - M P','SNITCH - WH - RAJASTHAN','SNITCH - WH - U.P','SNITCH - SNITCH X')  
                    )
                SELECT 
                    A.*,
                    IFNULL(B.return_quantity, 0) AS return_quantity
                FROM ABS A 
                FULL OUTER JOIN ACC B
                ON TRim(LOWER(A.sku_group)) = Trim(LOWER(B.sku_group)) AND A.order_date = B.order_date AND A.branch_code = B.branch_code
            ) 
            WHERE SKU_GROUP NOT LIKE 'CB%'
        ),
        
        first_order_dates AS (
            SELECT 
                Trim(Lower(sku_group)) as sku_group,
                branch_code,
                MIN(order_date) AS first_order_date,
                DATEDIFF('DAY', MIN(order_date), CURRENT_DATE) AS days_since_first_order,
                DATEDIFF('DAY', MIN(order_date), MAX(order_date)) AS total_days_sold
            FROM sku_group_data
            GROUP BY sku_group, branch_code
        ),
        
        total_sales AS (
            SELECT 
                sku_group_data.sku_group,
                sku_group_data.branch_code,
                first_order_dates.first_order_date,
                first_order_dates.days_since_first_order,
                first_order_dates.total_days_sold,
                SUM(return_quantity) AS total_returns,
                SUM(suborder_quantity) AS total_sales,
                SUM(CASE WHEN order_date <= DATEADD('DAY', 30, first_order_date) THEN suborder_quantity ELSE 0 END) AS sales_first_30_days,
                SUM(CASE WHEN order_date <= DATEADD('DAY', 15, first_order_date) THEN suborder_quantity ELSE 0 END) AS sales_first_15_days,
                SUM(CASE WHEN order_date <= DATEADD('DAY', 7, first_order_date) THEN suborder_quantity ELSE 0 END) AS sales_first_7_days,
                SUM(CASE WHEN order_date <= DATEADD('DAY', 90, first_order_date) THEN suborder_quantity ELSE 0 END) AS sales_first_90_days,
                SUM(CASE WHEN order_date <= DATEADD('DAY', 60, first_order_date) THEN suborder_quantity ELSE 0 END) AS sales_first_60_days,
                SUM(CASE WHEN order_date <= DATEADD('DAY', 180, first_order_date) THEN suborder_quantity ELSE 0 END) AS sales_first_180_days,
                SUM(CASE WHEN CURRENT_DATE - order_date <= 30 THEN suborder_quantity ELSE 0 END) AS sales_last_30_days,
                SUM(CASE WHEN CURRENT_DATE - order_date <= 15 THEN suborder_quantity ELSE 0 END) AS sales_last_15_days,
                SUM(CASE WHEN CURRENT_DATE - order_date <= 7 THEN suborder_quantity ELSE 0 END) AS sales_last_7_days,
                SUM(CASE WHEN CURRENT_DATE - order_date <= 60 THEN suborder_quantity ELSE 0 END) AS sales_last_60_days,
                SUM(CASE WHEN CURRENT_DATE - order_date <= 90 THEN suborder_quantity ELSE 0 END) AS sales_last_90_days,
                SUM(CASE WHEN CURRENT_DATE - order_date <= 180 THEN suborder_quantity ELSE 0 END) AS sales_last_180_days,
                CASE 
                    WHEN first_order_dates.total_days_sold = 0 THEN SUM(suborder_quantity)
                    ELSE SUM(suborder_quantity) / first_order_dates.total_days_sold
                END AS natural_ros
            FROM sku_group_data
            INNER JOIN first_order_dates 
            ON LOWER(sku_group_data.sku_group) = LOWER(first_order_dates.sku_group) AND sku_group_data.branch_code = first_order_dates.branch_code
            GROUP BY 
                sku_group_data.sku_group, 
                sku_group_data.branch_code, 
                first_order_dates.first_order_date, 
                first_order_dates.days_since_first_order, 
                first_order_dates.total_days_sold
        ),
        
        enhanced_total_sales AS (
            SELECT 
                total_sales.*,
                GREATEST(
                    total_sales.sales_first_30_days / 30,
                    total_sales.sales_last_30_days / 30,
                    total_sales.natural_ros
                ) AS max_first_30_last_30_natural_ros,
                GREATEST(
                    total_sales.sales_first_30_days / 30,
                    total_sales.sales_last_30_days / 30,
                    total_sales.natural_ros,
                    total_sales.sales_first_7_days / 7
                ) AS max_first_30_last_30_natural_ros_first_7_days,
                CASE
                    WHEN total_sales.total_sales = 0 THEN 0
                    ELSE (total_sales.total_returns / total_sales.total_sales) * 100
                END AS average_return_since_first_order,
                CASE 
                    WHEN max_first_30_last_30_natural_ros > 10 THEN max_first_30_last_30_natural_ros
                    WHEN max_first_30_last_30_natural_ros < 10 AND max_first_30_last_30_natural_ros_first_7_days > 20 THEN max_first_30_last_30_natural_ros_first_7_days
                    WHEN total_sales.total_sales > 800 THEN GREATEST(natural_ros, sales_last_7_days / 7)
                    ELSE natural_ros
                END AS final_ros
            FROM total_sales
        )
        
        SELECT * 
        FROM enhanced_total_sales 
        ORDER BY total_sales DESC
    ) 
),

inventory AS (
    SELECT 
        trim(lower(CASE
    WHEN LOWER(ADDLITEMCODE) LIKE '4mtl000%' THEN ADDLITEMCODE
    WHEN upper(ADDLITEMCODE) LIKE '4C-%' OR upper(ADDLITEMCODE) LIKE 'MP-%'
    THEN SPLIT_PART(ADDLITEMCODE, '-', 1)
         || '-'
         || SPLIT_PART(ADDLITEMCODE, '-', 2)
         || '-'
         || SPLIT_PART(ADDLITEMCODE, '-', 3)
   WHEN POSITION('-' IN ADDLITEMCODE) > 0
    THEN SPLIT_PART(ADDLITEMCODE, '-', 1)
         || '-'
         || SPLIT_PART(ADDLITEMCODE, '-', 2)
    ELSE ADDLITEMCODE
  END)) AS sku_group,
        BRANCH_CODE,
        SUM(STOCK_QTY) AS inventory,
        DATE,
        COALESCE(SUM(CASE WHEN (PACK_NAME = 'XS' OR PACK_NAME = '28' AND lower(sku_group)  not LIKE 'sh%')or (PACK_NAME = '40' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS XS_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = 'S' OR PACK_NAME = '30' AND lower(sku_group)  not LIKE 'sh%') or (PACK_NAME = '41' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS S_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = 'M' OR PACK_NAME = '32' AND lower(sku_group)  not LIKE 'sh%') or (PACK_NAME = '42' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS M_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = 'L' OR PACK_NAME = '34' AND lower(sku_group)  not LIKE 'sh%') or  (PACK_NAME = '43' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS L_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = 'XL' OR PACK_NAME = '36' AND lower(sku_group)  not LIKE 'sh%') or  (PACK_NAME = '44' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS XL_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME IN ('XXL', 'XXl', '2XL', '38')  AND lower(sku_group)  not LIKE 'sh%') or (PACK_NAME = '45' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS XXL_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = '3XL' OR PACK_NAME = '40' AND lower(sku_group)  not LIKE 'sh%') or (PACK_NAME = '46' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS XL3_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = '4XL' OR PACK_NAME = '42' AND lower(sku_group)  not LIKE 'sh%') or (PACK_NAME = '47' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS XL4_units,
        COALESCE(SUM(CASE WHEN (PACK_NAME = '5XL'  OR PACK_NAME = '44' AND lower(sku_group)  not LIKE 'sh%') or (PACK_NAME = '48' AND lower(sku_group) LIKE 'sh%') THEN STOCK_QTY ELSE 0 END), 0) AS XL5_units,
        COALESCE(SUM(CASE WHEN PACK_NAME = '6XL' OR PACK_NAME = '46'THEN STOCK_QTY ELSE 0 END), 0) AS XL6_units,
        COALESCE(SUM(CASE WHEN PACK_NAME = '7XL' OR PACK_NAME = '48'THEN STOCK_QTY ELSE 0 END), 0) AS XL7_units,
        COALESCE(SUM(CASE WHEN PACK_NAME = '8XL' OR PACK_NAME = '50'THEN STOCK_QTY ELSE 0 END), 0) AS XL8_units,
        (CASE WHEN XS_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN S_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN M_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN L_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XXL_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL3_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL4_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL5_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL6_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL7_units > 0 THEN 1 ELSE 0 END) +
        (CASE WHEN XL8_units > 0 THEN 1 ELSE 0 END) AS num_size_available
  FROM snitch_db.maplemonk.logicerp23_24_get_stock_in_hand  
    where  DATE = CURRENT_DATE  AND upper(sku_group) NOT LIKE '%HANGERS%' AND sku_group !='uniform' and lower(sku_group) NOT LIKE 'cb%' 
    GROUP BY sku_group, branch_code, DATE
)

SELECT 
    COALESCE(q.sku_group, b.sku_group) as SKU_GROUP_Final,
    COALESCE(q.branch_code, b.branch_code) as Store,
    COALESCE(q.TOTAL_RETURNS, 0) AS TOTAL_RETURNS,
    COALESCE(q.FIRST_ORDER_DATE, null) AS FIRST_ORDER_DATE,
     COALESCE(q.DAYS_SINCE_FIRST_ORDER, 0) AS DAYS_SINCE_FIRST_ORDER,
    COALESCE(q.TOTAL_SALES, 0) AS TOTAL_SALES,
    COALESCE(q.NATURAL_ROS, 0) AS NATURAL_ROS,
    COALESCE(q.AVERAGE_RETURN_SINCE_FIRST_ORDER, 0) AS AVERAGE_RETURN_SINCE_FIRST_ORDER,
    COALESCE(q.FINAL_ROS, 0) AS FINAL_ROS, 
    COALESCE(q.SALES_FIRST_7_DAYS, 0) AS SALES_FIRST_7_DAYS,
    COALESCE(q.SALES_FIRST_15_DAYS, 0) AS SALES_FIRST_15_DAYS,
    COALESCE(q.SALES_FIRST_30_DAYS, 0) AS SALES_FIRST_30_DAYS,
    COALESCE(q.SALES_LAST_7_DAYS, 0) AS SALES_LAST_7_DAYS,
    COALESCE(q.SALES_LAST_15_DAYS, 0) AS SALES_LAST_15_DAYS,
    COALESCE(q.SALES_LAST_30_DAYS, 0) AS SALES_LAST_30_DAYS,
    COALESCE(b.INVENTORY, 0) AS INVENTORY,
    COALESCE(b.XS_UNITS, 0) as XS_UNITS,
    COALESCE(b.S_UNITS, 0) as S_UNITS,
    COALESCE(b.M_UNITS, 0) as M_UNITS,
    COALESCE(b.L_UNITS, 0) as L_UNITS,
    COALESCE(b.XL_UNITS, 0) as XL_UNITS,
    COALESCE(b.XXL_UNITS, 0) as XXL_UNITS,
    COALESCE(b.XL3_UNITS, 0) as XL3_UNITS,
    COALESCE(b.XL4_UNITS, 0) as XL4_UNITS,
    COALESCE(b.XL5_UNITS, 0) as XL5_UNITS,
    COALESCE(b.XL6_UNITS, 0) as XL6_UNITS,
    COALESCE(b.XL7_UNITS, 0) as XL7_UNITS,
    COALESCE(b.XL8_UNITS, 0) as XL8_UNITS,
    COALESCE(b.NUM_SIZE_AVAILABLE, 0) as NUM_SIZE_AVAILABLE
FROM Master q
FULL OUTER JOIN Inventory b 
ON LOWER(q.sku_group) = LOWER(b.sku_group) AND q.branch_code = b.branch_code
)
),
availability_master_v2 as (
Select * from (
Select 
TRIM(LOWER(sku_group)) AS SKU_GROUP,
price,
product_name,
category,
final_ros,
natural_ros,
sku_class,
ROW_NUMBER() OVER (PARTITION BY sku_group  ORDER BY 1) AS rn
from snitch_db.maplemonk.availability_master_v2) where rn = 1
)
Select 
a.* ,
b.price,
b.product_name,
b.category,
b.final_ros as online_final_ros,
b.natural_ros as online_natural_ros,
b.sku_class 
from  OFFLINE a 
left join availability_master_v2 b 
on LOWER(a.SKU_GROUP_Final) = LOWER(b.sku_group) 
) WHERE SKU_GROUP_Final NOT LIKE 'CB%'
)
),
details as (
Select * from (
SELECT 
    branch_code, 
    marketplace_mapped,
    ROW_NUMBER() OVER (PARTITION BY branch_code ORDER BY order_date DESC) AS row_number
FROM 
    snitch_db.maplemonk.STORE_fact_items_offline) where row_number =1

)
Select 
a.*,
b.marketplace_mapped,
from overall a
left join details b 
on a.Store = b.branch_code
)
),
Fresh as (
    WITH stock_base AS (
        SELECT
            branch_code,
            trim(lower(CASE
                WHEN LOWER(ADDLITEMCODE) LIKE '4mtl000%' THEN ADDLITEMCODE
                WHEN upper(ADDLITEMCODE) LIKE '4C-%' OR upper(ADDLITEMCODE) LIKE 'MP-%'
                THEN SPLIT_PART(ADDLITEMCODE,'-',1)||'-'||SPLIT_PART(ADDLITEMCODE,'-',2)||'-'||SPLIT_PART(ADDLITEMCODE,'-',3)
                WHEN POSITION('-' IN ADDLITEMCODE) > 0
                THEN SPLIT_PART(ADDLITEMCODE,'-',1)||'-'||SPLIT_PART(ADDLITEMCODE,'-',2)
                ELSE ADDLITEMCODE
            END)) AS sku_group,
            TO_DATE(lot_pur_date,'DD/MM/YYYY') AS lot_pur_date_formatted,
            stock_qty
        FROM snitch_db.maplemonk.logicerp23_24_get_stock_in_hand
        WHERE DATE = CURRENT_DATE
          AND ADDLITEMCODE NOT LIKE 'CB%'
    ),
    metafields_std AS (
        SELECT sku_group, new_category, designs
        FROM (
            SELECT
                TRIM(LOWER(sku_group)) AS sku_group,
                CATEGORY AS new_category,
                designs,
                ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY 1 DESC) AS rn
            FROM snitch_db.maplemonk.metafields_data
        ) WHERE rn = 1
    ),
    grouped AS (
        SELECT
            s.sku_group,
            s.branch_code,
            COALESCE(
                m.new_category,
                CASE
                    WHEN LEFT(s.sku_group,5) = '4mtl0' THEN 'Luggage'
                    WHEN LEFT(s.sku_group,5) = '4msfr' THEN 'Perfumes'
                    WHEN LEFT(s.sku_group,4) = '4mss' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,4) = '4mst' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,4) = '4msr' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,4) = '4msh' THEN 'Shorts'
                    WHEN LEFT(s.sku_group,4) = '4mvk' THEN 'Jeans'
                    WHEN LEFT(s.sku_group,4) = '4mtp' THEN 'Joggers and Trackpants'
                    WHEN LEFT(s.sku_group,4) = '4msn' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,4) = '4msd' THEN 'Jeans'
                    WHEN LEFT(s.sku_group,4) = '4mtr' THEN 'Chinos'
                    WHEN LEFT(s.sku_group,4) = '4msw' THEN 'Sweaters'
                    WHEN LEFT(s.sku_group,5) = '4lshs' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,5) = '4bshs' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,5) = '4lsfs' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,5) = '4bsfs' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,5) = '4lswt' THEN 'Sweatshirts'
                    WHEN LEFT(s.sku_group,5) = '4bswt' THEN 'Sweatshirts'
                    WHEN LEFT(s.sku_group,4) = '4shs' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,4) = '4sfs' THEN 'Shirts'
                    WHEN LEFT(s.sku_group,4) = '4swt' THEN 'Sweatshirts'
                    WHEN LEFT(s.sku_group,4) = '4sho' THEN 'Shoes'
                    WHEN LEFT(s.sku_group,4) = '4tru' THEN 'Innerwear'
                    WHEN LEFT(s.sku_group,4) = '4lrn' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,4) = '4brn' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,4) = '4lpl' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,4) = '4bpl' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,4) = '4ltr' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,4) = '4btr' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,4) = '4lch' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,4) = '4bch' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,4) = '4lje' THEN 'Jeans'
                    WHEN LEFT(s.sku_group,4) = '4bje' THEN 'Jeans'
                    WHEN LEFT(s.sku_group,4) = '4ljk' THEN 'Jackets'
                    WHEN LEFT(s.sku_group,4) = '4bjk' THEN 'Jackets'
                    WHEN LEFT(s.sku_group,4) = '4lsw' THEN 'Sweaters'
                    WHEN LEFT(s.sku_group,4) = '4bsw' THEN 'Sweaters'
                    WHEN LEFT(s.sku_group,4) = '4lhd' THEN 'Hoodies'
                    WHEN LEFT(s.sku_group,4) = '4bhd' THEN 'Hoodies'
                    WHEN LEFT(s.sku_group,4) = '4los' THEN 'Overshirt'
                    WHEN LEFT(s.sku_group,4) = '4bos' THEN 'Overshirt'
                    WHEN LEFT(s.sku_group,4) = '4lsh' THEN 'Shorts'
                    WHEN LEFT(s.sku_group,4) = '4bsh' THEN 'Shorts'
                    WHEN LEFT(s.sku_group,4) = '4lbl' THEN 'Blazers'
                    WHEN LEFT(s.sku_group,4) = '4bbl' THEN 'Blazers'
                    WHEN LEFT(s.sku_group,4) = '4lca' THEN 'Cargo Pants'
                    WHEN LEFT(s.sku_group,4) = '4bca' THEN 'Cargo Pants'
                    WHEN LEFT(s.sku_group,4) = '4lcd' THEN 'Coords'
                    WHEN LEFT(s.sku_group,4) = '4bcd' THEN 'Coords'
                    WHEN LEFT(s.sku_group,4) = '4ljo' THEN 'Joggers & Trackpants'
                    WHEN LEFT(s.sku_group,4) = '4bjo' THEN 'Joggers & Trackpants'
                    WHEN LEFT(s.sku_group,3) = '4rn' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,3) = '4pl' THEN 'T-Shirts'
                    WHEN LEFT(s.sku_group,3) = '4tr' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,3) = '4ch' THEN 'Trousers'
                    WHEN LEFT(s.sku_group,3) = '4je' THEN 'Jeans'
                    WHEN LEFT(s.sku_group,3) = '4jk' THEN 'Jackets'
                    WHEN LEFT(s.sku_group,3) = '4sw' THEN 'Sweaters'
                    WHEN LEFT(s.sku_group,3) = '4hd' THEN 'Hoodies'
                    WHEN LEFT(s.sku_group,3) = '4os' THEN 'Overshirt'
                    WHEN LEFT(s.sku_group,3) = '4sh' THEN 'Shorts'
                    WHEN LEFT(s.sku_group,3) = '4bl' THEN 'Blazers'
                    WHEN LEFT(s.sku_group,3) = '4ca' THEN 'Cargo Pants'
                    WHEN LEFT(s.sku_group,3) = '4cd' THEN 'Coords'
                    WHEN LEFT(s.sku_group,3) = '4jo' THEN 'Joggers & Trackpants'
                    WHEN LEFT(s.sku_group,3) = '4bx' THEN 'Boxers'
                    WHEN LEFT(s.sku_group,3) = '4bg' THEN 'Bags'
                    WHEN LEFT(s.sku_group,3) = '4br' THEN 'Innerwear'
                    WHEN LEFT(s.sku_group,3) = '4ac' THEN 'Accessories'
                    WHEN LEFT(s.sku_group,3) = '4su' THEN 'Sunglasses'
                    WHEN LEFT(s.sku_group,3) = '4bt' THEN 'Belts'
                    WHEN LEFT(s.sku_group,3) = '4pr' THEN 'Perfumes'
                    WHEN LEFT(s.sku_group,3) = '4py' THEN 'Pyjamas'
                    WHEN LEFT(s.sku_group,2) = 'bp' THEN 'Bags'
                    WHEN LEFT(s.sku_group,2) = 'sh' THEN 'Shoes'
                    WHEN LEFT(s.sku_group,2) = 'sn' THEN 'Sunglasses'
                    WHEN LEFT(s.sku_group,4) = '4mcp' THEN 'Accessories'
                    WHEN LEFT(s.sku_group,4) = '4mbd' THEN 'Accessories'
                    ELSE NULL
                END
            ) AS new_category,
            m.designs,
            MIN(s.lot_pur_date_formatted) AS earliest_lot,
            SUM(s.stock_qty)              AS total_inv
        FROM stock_base s
        LEFT JOIN metafields_std m
          ON s.sku_group = m.sku_group
        WHERE (s.branch_code, s.sku_group) NOT IN (
            SELECT branch_code, TRIM(LOWER(sku_group))
            FROM snitch_db.maplemonk.store_fact_items_offline
            GROUP BY branch_code, TRIM(LOWER(sku_group))
            HAVING MIN(order_date) <= CURRENT_DATE - 30
        )
        GROUP BY s.sku_group, s.branch_code, new_category, m.designs
    )
    SELECT
        sku_group,
        branch_code,
        total_inv AS Fresh
    FROM grouped
    WHERE earliest_lot >= CURRENT_DATE - CASE
        WHEN new_category IN (
            'Trousers','Jeans','Shorts','Chinos','Cargo Pants',
            'Joggers & Trackpants','Joggers and Trackpants'
        ) THEN 60
        WHEN new_category IN (
            'Shirts','T-Shirts','Sweatshirts','Sweaters','Hoodies',
            'Jackets','Overshirt','Blazers'
        )
         AND LOWER(TRIM(designs)) LIKE 'solid%' THEN 45
        ELSE 30
    END
)
Select a.*,
       coalesce(b.Fresh,0) as fresh_inventory
from overall_fresh a
left join fresh b
on a.store = b.branch_code and LOWER(a.sku_group_final) = LOWER(b.sku_group)
),   
    jit as (
SELECT
    Case when store ='SNITCH - COCO - SECTOR-29' then 73 else BRANCH_CODE end as BRANCH_CODE ,
    STORE,
    trim(lower(CASE
        WHEN LOWER("ITEM CODE") LIKE '4mtl000%' THEN "ITEM CODE"
        WHEN upper("ITEM CODE") LIKE '4C-%' OR upper("ITEM CODE") LIKE 'MP-%'
        THEN SPLIT_PART("ITEM CODE", '-', 1)
           || '-'
           || SPLIT_PART("ITEM CODE", '-', 2)
           || '-'
           || SPLIT_PART("ITEM CODE", '-', 3)
        WHEN POSITION('-' IN "ITEM CODE") > 0
        THEN SPLIT_PART("ITEM CODE", '-', 1)
           || '-'
           || SPLIT_PART("ITEM CODE", '-', 2)
        ELSE "ITEM CODE"
    END)) AS SKU_GROUP,
    COALESCE(SUM(CASE WHEN (extracted_value = 'XS'
                          OR extracted_value = '28' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '40' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS XS_units,

    COALESCE(SUM(CASE WHEN (extracted_value = 'S'
                          OR extracted_value = '30' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '41' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS S_units,

    COALESCE(SUM(CASE WHEN (extracted_value = 'M'
                          OR extracted_value = '32' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '42' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS M_units,

    COALESCE(SUM(CASE WHEN (extracted_value = 'L'
                          OR extracted_value = '34' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '43' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS L_units,

    COALESCE(SUM(CASE WHEN (extracted_value = 'XL'
                          OR extracted_value = '36' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '44' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS XL_units,

    COALESCE(SUM(CASE WHEN (extracted_value IN ('XXL','XXl','2XL','38')
                          AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '45' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS XXL_units,

    COALESCE(SUM(CASE WHEN (extracted_value = '3XL'
                          OR extracted_value = '40' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '46' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS XL3_units,

    COALESCE(SUM(CASE WHEN (extracted_value = '4XL'
                          OR extracted_value = '42' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '47' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS XL4_units,

    COALESCE(SUM(CASE WHEN (extracted_value = '5XL'
                          OR extracted_value = '44' AND lower(SKU_GROUP) NOT LIKE 'sh%')
                          OR (extracted_value = '48' AND lower(SKU_GROUP) LIKE 'sh%')
                     THEN Qty ELSE 0 END), 0) AS XL5_units,
    COALESCE(SUM(CASE WHEN extracted_value = '6XL' OR extracted_value = '46' THEN Qty ELSE 0 END), 0) AS XL6_units,
    COALESCE(SUM(CASE WHEN extracted_value = '7XL' OR extracted_value = '48' THEN Qty ELSE 0 END), 0) AS XL7_units,
    COALESCE(SUM(CASE WHEN extracted_value = '8XL' OR extracted_value = '50' THEN Qty ELSE 0 END), 0) AS XL8_units,
    COALESCE(SUM(QTY),0) AS JIT_QTY
FROM (
    SELECT
        "ITEM CODE",
        STORE,
        BRANCH_CODE,
        QTY,
        REVERSE(SUBSTRING(REVERSE("ITEM CODE"), 1, CHARINDEX('-', REVERSE("ITEM CODE")) - 1)) AS extracted_value
    FROM
        snitch_db.maplemonk.JIT_OFFLINE_GOODS
)
GROUP BY 
    BRANCH_CODE, 
    STORE, 
    SKU_GROUP
  )
  SELECT 
  COALESCE(a.SKU_GROUP_FINAL, B.SKU_GROUP) AS SKU_GROUP,
  COALESCE(A.STORE, B.BRANCH_CODE) AS BRANCH_CODE,
  COALESCE(A.MARKETPLACE_MAPPED, B.STORE) AS MARKETPLACE_MAPPED,
  A.FIRST_ORDER_DATE,
  COALESCE(A.TOTAL_SALES, 0) AS TOTAL_SALES,
  COALESCE(A.TOTAL_RETURNS, 0) AS TOTAL_RETURNS,
  COALESCE(A.DAYS_SINCE_FIRST_ORDER, 0) AS DAYS_SINCE_FIRST_ORDER,
  COALESCE(A.AVERAGE_RETURN_SINCE_FIRST_ORDER, 0) AS AVERAGE_RETURN_SINCE_FIRST_ORDER,
  COALESCE(A.NATURAL_ROS, 0) AS NATURAL_ROS,
  COALESCE(A.FINAL_ROS, 0) AS FINAL_ROS,
  COALESCE(A.SALES_FIRST_7_DAYS, 0) AS SALES_FIRST_7_DAYS,
  COALESCE(A.SALES_FIRST_15_DAYS, 0) AS SALES_FIRST_15_DAYS,
  COALESCE(A.SALES_FIRST_30_DAYS, 0) AS SALES_FIRST_30_DAYS,
  COALESCE(A.SALES_LAST_7_DAYS, 0) AS SALES_LAST_7_DAYS,
  COALESCE(A.SALES_LAST_15_DAYS, 0) AS SALES_LAST_15_DAYS,
  COALESCE(A.SALES_LAST_30_DAYS, 0) AS SALES_LAST_30_DAYS,
  COALESCE(A.INVENTORY, 0) AS INVENTORY,
  COALESCE(A.XS_UNITS, 0) AS XS_UNITS,
  COALESCE(A.S_UNITS, 0) AS S_UNITS,
  COALESCE(A.M_UNITS, 0) AS M_UNITS,
  COALESCE(A.L_UNITS, 0) AS L_UNITS,
  COALESCE(A.XL_UNITS, 0) AS XL_UNITS,
  COALESCE(A.XXL_UNITS, 0) AS XXL_UNITS,
  COALESCE(A.XL3_UNITS, 0) AS XL3_UNITS,
  COALESCE(A.XL4_UNITS, 0) AS XL4_UNITS,
  COALESCE(A.XL5_UNITS, 0) AS XL5_UNITS,
  COALESCE(A.XL6_UNITS, 0) AS XL6_UNITS,
  COALESCE(A.NUM_SIZE_AVAILABLE, 0) AS NUM_SIZE_AVAILABLE,
  COALESCE(A.FRESH_INVENTORY, 0) AS FRESH_INVENTORY,
  COALESCE(b.XS_UNITS, 0) AS jit_XS_units,
  COALESCE(b.S_UNITS, 0) AS jit_S_units,
  COALESCE(b.M_UNITS, 0) AS jit_M_units,
  COALESCE(b.L_UNITS, 0) AS jit_L_units,
  COALESCE(b.XL_UNITS, 0) AS jit_XL_units,
  COALESCE(b.XXL_UNITS, 0) AS jit_2XL_units,
  COALESCE(b.XL3_UNITS, 0) AS jit_3XL_units,
  COALESCE(b.XL4_UNITS, 0) AS jit_4XL_units,
  COALESCE(b.XL5_UNITS, 0) AS jit_5XL_units,
  COALESCE(b.XL6_UNITS, 0) AS jit_6XL_units,
  COALESCE(B.JIT_QTY, 0) AS JIT_QTY,
    CASE
  WHEN (COALESCE(A.S_UNITS, 0) + COALESCE(b.S_UNITS, 0) = 0 AND COALESCE(A.M_UNITS, 0) + COALESCE(b.M_UNITS, 0) = 0) OR
       (COALESCE(A.S_UNITS, 0) + COALESCE(b.S_UNITS, 0) = 0 AND COALESCE(A.L_UNITS, 0) + COALESCE(b.L_UNITS, 0) = 0) OR
       (COALESCE(A.S_UNITS, 0) + COALESCE(b.S_UNITS, 0) = 0 AND COALESCE(A.XL_UNITS, 0) + COALESCE(b.XL_UNITS, 0) = 0) OR
       (COALESCE(A.M_UNITS, 0) + COALESCE(b.M_UNITS, 0) = 0 AND COALESCE(A.L_UNITS, 0) + COALESCE(b.L_UNITS, 0) = 0) OR
       (COALESCE(A.M_UNITS, 0) + COALESCE(b.M_UNITS, 0) = 0 AND COALESCE(A.XL_UNITS, 0) + COALESCE(b.XL_UNITS, 0) = 0) OR
       (COALESCE(A.L_UNITS, 0) + COALESCE(b.L_UNITS, 0) = 0 AND COALESCE(A.XL_UNITS, 0) + COALESCE(b.XL_UNITS, 0) = 0) THEN 'Yes'
  ELSE 'No'
END AS CUT_size_with_JIT_flag,
    CASE
      WHEN (A.S_UNITS = 0 AND A.M_UNITS = 0) OR
           (A.S_UNITS = 0 AND A.L_UNITS = 0) OR
           (A.S_UNITS = 0 AND A.XL_UNITS = 0) OR
           (A.M_UNITS = 0 AND A.L_UNITS = 0) OR
           (A.M_UNITS = 0 AND A.XL_UNITS = 0) OR
           (A.L_UNITS = 0 AND A.XL_UNITS = 0) THEN 'Yes'
      ELSE 'No'
    END AS CUT_size_flag
FROM overall_jit A
FULL OUTER JOIN jit B
ON A.store = B.BRANCH_CODE AND LOWER(A.sku_group_final) = LOWER(B.SKU_GROUP)
) where SKU_GROUP not like 'CB%' AND MARKETPLACE_MAPPED not in ('SNITCH - WH - YELHANKA 2','SNITCH - WH - YELHANKA','SNITCH - WH - EMIZA')
),
DETAILS AS (
Select * from (
select 
    designs,
    collar_new,
    material_new,
    occassion_new,
    print_design,
    sleeve_type,
    fit,
    style,
    color,
    CATEGORY as new_category,
    TRIM(LOWER(sku_group)) AS SKU_GROUP,
     ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY 1 DESC) AS row_number
  from snitch_db.maplemonk.metafields_data) where row_number =1 
    order by sku_group
    )
    Select 
    a.*,
    b.designs,
   CASE 
    WHEN b.new_category IS NULL 
    THEN CASE
    WHEN LEFT(a.SKU_GROUP, 5) = '4mtl0' THEN 'Luggage'
    WHEN LEFT(a.SKU_GROUP, 5) = '4msfr' THEN 'Perfumes'
    WHEN LEFT(a.SKU_GROUP, 4) = '4mss' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4mst' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4msr' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4msh' THEN 'Shorts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4mvk' THEN 'Jeans'
    WHEN LEFT(a.SKU_GROUP, 4) = '4mtp' THEN 'Joggers and Trackpants'
    WHEN LEFT(a.SKU_GROUP, 4) = '4msn' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4msd' THEN 'Jeans'
    WHEN LEFT(a.SKU_GROUP, 4) = '4mtr' THEN 'Chinos'
    WHEN LEFT(a.SKU_GROUP, 4) = '4msw' THEN 'Sweaters'
    WHEN LEFT(a.SKU_GROUP, 5) = '4lshs' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 5) = '4bshs' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 5) = '4lsfs' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 5) = '4bsfs' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 5) = '4lswt' THEN 'Sweatshirts'
    WHEN LEFT(a.SKU_GROUP, 5) = '4bswt' THEN 'Sweatshirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4shs' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4sfs' THEN 'Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4swt' THEN 'Sweatshirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4sho' THEN 'Shoes'
    WHEN LEFT(a.SKU_GROUP, 4) = '4tru' THEN 'Innerwear'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lrn' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4brn' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lpl' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bpl' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4ltr' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4btr' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lch' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bch' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lje' THEN 'Jeans'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bje' THEN 'Jeans'
    WHEN LEFT(a.SKU_GROUP, 4) = '4ljk' THEN 'Jackets'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bjk' THEN 'Jackets'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lsw' THEN 'Sweaters'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bsw' THEN 'Sweaters'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lhd' THEN 'Hoodies'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bhd' THEN 'Hoodies'
    WHEN LEFT(a.SKU_GROUP, 4) = '4los' THEN 'Overshirt'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bos' THEN 'Overshirt'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lsh' THEN 'Shorts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bsh' THEN 'Shorts'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lbl' THEN 'Blazers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bbl' THEN 'Blazers'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lca' THEN 'Cargo Pants'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bca' THEN 'Cargo Pants'
    WHEN LEFT(a.SKU_GROUP, 4) = '4lcd' THEN 'Coords'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bcd' THEN 'Coords'
    WHEN LEFT(a.SKU_GROUP, 4) = '4ljo' THEN 'Joggers & Trackpants'
    WHEN LEFT(a.SKU_GROUP, 4) = '4bjo' THEN 'Joggers & Trackpants'
    WHEN LEFT(a.SKU_GROUP, 3) = '4rn' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 3) = '4pl' THEN 'T-Shirts'
    WHEN LEFT(a.SKU_GROUP, 3) = '4tr' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 3) = '4ch' THEN 'Trousers'
    WHEN LEFT(a.SKU_GROUP, 3) = '4je' THEN 'Jeans'
    WHEN LEFT(a.SKU_GROUP, 3) = '4jk' THEN 'Jackets'
    WHEN LEFT(a.SKU_GROUP, 3) = '4sw' THEN 'Sweaters'
    WHEN LEFT(a.SKU_GROUP, 3) = '4hd' THEN 'Hoodies'
    WHEN LEFT(a.SKU_GROUP, 3) = '4os' THEN 'Overshirt'
    WHEN LEFT(a.SKU_GROUP, 3) = '4sh' THEN 'Shorts'
    WHEN LEFT(a.SKU_GROUP, 3) = '4bl' THEN 'Blazers'
    WHEN LEFT(a.SKU_GROUP, 3) = '4ca' THEN 'Cargo Pants'
    WHEN LEFT(a.SKU_GROUP, 3) = '4cd' THEN 'Coords'
    WHEN LEFT(a.SKU_GROUP, 3) = '4jo' THEN 'Joggers & Trackpants'
    WHEN LEFT(a.SKU_GROUP, 3) = '4bx' THEN 'Boxers'
    WHEN LEFT(a.SKU_GROUP, 3) = '4bg' THEN 'Bags'
    WHEN LEFT(a.SKU_GROUP, 3) = '4br' THEN 'Innerwear'
    WHEN LEFT(a.SKU_GROUP, 3) = '4ac' THEN 'Accessories'
    WHEN LEFT(a.SKU_GROUP, 3) = '4su' THEN 'Sunglasses'
    WHEN LEFT(a.SKU_GROUP, 3) = '4bt' THEN 'Belts'
    WHEN LEFT(a.SKU_GROUP, 3) = '4pr' THEN 'Perfumes'
    WHEN LEFT(a.SKU_GROUP, 3) = '4py' THEN 'Pyjamas'
    WHEN LEFT(a.SKU_GROUP, 2) = 'bp' THEN 'Bags'
    WHEN LEFT(a.SKU_GROUP, 2) = 'sh' THEN 'Shoes'
    WHEN LEFT(a.SKU_GROUP, 2) = 'sn' THEN 'Sunglasses'
    WHEN LEFT(a.SKU_GROUP, 4) = '4mcp' THEN 'Accessories'
    when left(a.sku_group,4) =  '4mbd' then 'Accessories'
ELSE NULL
        END
    ELSE b.new_category
END AS new_category
,
    b.collar_new,
    b.material_new,
    b.occassion_new,
    b.print_design,
    b.sleeve_type,
    b.fit,
    b.style,
    b.color
    from 
    complete a
    left join DETAILS b 
    on LOWER(a.SKU_GROUP) =LOWER(b.SKU_GROUP)
    )
    ),
    pareto_final as ( 

With over as (
With overall as (
WITH sku_group_data AS (
                   SELECT 
                Trim(Lower(sku_group)) as sku_group,
                branch_code,
                order_date,
                suborder_quantity AS TOTAL_SALES,
                return_quantity
            FROM (
                WITH ABS AS (
                    SELECT 
                        Trim(Lower(sku_group)) as sku_group,
                        branch_code,
                        order_date,
                        suborder_quantity
                    FROM snitch_db.MAPLEMONK.STORE_fact_items_offline  WHERE  MARKETPLACE_MAPPED NOT IN ('SNITCH - WH - EMIZA','SNITCH - WH - SR','SNITCH - WH - YELHANKA','SNITCH - WH - YELHANKA 2','SNITCH - MARKET PLACE - SLIKK','SNITCH - WH - B2B','SNITCH - WH - GUJARAT','SNITCH - WH - M P','SNITCH - WH - RAJASTHAN','SNITCH - WH - U.P','SNITCH - SNITCH X')  
                ),
                ACC AS (
                    SELECT 
                        Trim(Lower(sku_group)) as sku_group,
                       branch_code,
                        order_date,
                        suborder_quantity AS return_quantity
                    FROM snitch_db.MAPLEMONK.store_returns_fact_items WHERE MARKETPLACE_MAPPED NOT IN ('SNITCH - WH - EMIZA','SNITCH - WH - SR','SNITCH - WH - YELHANKA','SNITCH - WH - YELHANKA 2','SNITCH - MARKET PLACE - SLIKK','SNITCH - WH - B2B','SNITCH - WH - GUJARAT','SNITCH - WH - M P','SNITCH - WH - RAJASTHAN','SNITCH - WH - U.P','SNITCH - SNITCH X') 
                )
                SELECT 
                    A.*,
                    IFNULL(B.return_quantity, 0) AS return_quantity
                FROM ABS A 
                FULL OUTER JOIN ACC B
                ON TRim(LOWER(A.sku_group)) = Trim(LOWER(B.sku_group)) AND A.order_date = B.order_date AND A.branch_code = B.branch_code
            ) 
            WHERE SKU_GROUP NOT LIKE 'CB%'
                    ),
StoreSales AS (
    SELECT 
        BRANCH_CODE,
        sku_group AS sku_group_final,
        SUM(TOTAL_SALES) AS TOTAL_SALES
    FROM sku_group_data where  CURRENT_DATE - order_date <= 45
    GROUP BY  sku_group_final,BRANCH_CODE
),

RankedSales AS (
    SELECT 
        *,
        100 * DIV0(TOTAL_SALES, SUM(TOTAL_SALES) OVER (PARTITION BY BRANCH_CODE)) AS share
    FROM StoreSales order by share desc
),
Pareot as (
 Select *, SUM(share) OVER (PARTITION BY BRANCH_CODE ORDER BY share DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_share from RankedSales  order by share desc
),
Ratio as 
( Select *,     CASE
        WHEN cumulative_share <= 10 THEN '10%'
        WHEN cumulative_share <= 20 and cumulative_share >= 10 THEN '20%'
        WHEN cumulative_share <= 30  and cumulative_share >= 20 THEN '30%'
        WHEN cumulative_share <= 40  and cumulative_share >= 30 THEN '40%'
        WHEN cumulative_share <= 50  and cumulative_share >= 40 THEN '50%'
        WHEN cumulative_share <= 60 and cumulative_share >= 50 THEN '60%'
        WHEN cumulative_share <= 70 and cumulative_share >= 60 THEN '70%'
        WHEN cumulative_share <= 80  and cumulative_share >= 70 THEN '80%'
        WHEN cumulative_share <= 90 and cumulative_share >= 80 THEN '90%'
        ELSE '100%'
    END AS percentage_category   from  Pareot)
    Select * from Ratio
    ),
    details as (
Select * from (
SELECT 
    branch_code, 
    marketplace_mapped,
    ROW_NUMBER() OVER (PARTITION BY branch_code ORDER BY order_date DESC) AS row_number
FROM 
    snitch_db.maplemonk.STORE_fact_items_offline) where row_number =1

)
Select 
a.*,
b.marketplace_mapped,
from overall a
left join details b 
on a.branch_code = b.branch_code
),
class as (
Select * from (
Select 
sku_group,
category,
sku_class,
product_name,
ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY 1 DESC) AS row_number
from snitch_db.maplemonk.availability_master_v2) where row_number=1
)
Select 
a.*,
b.category,
b.sku_class,
b.product_name
from over a 
left join class b 
on LOWER(a.SKU_GROUP_FINAL) = LOWER(b.sku_group) )

Select 
a.*,
b.CUMULATIVE_SHARE,
b.PERCENTAGE_CATEGORY
from master_final a
left join pareto_final b 
on a.BRANCH_CODE =b.BRANCH_CODE and LOWER(a.SKU_GROUP) =LOWER(b.SKU_GROUP_FINAL)
)
),
class as (
SELECT SKU_GROUP ,
SKU_CLASS,
FINAL_ROS,
NATURAL_ROS
FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY SKU_GROUP ORDER BY 1) AS RN 
        FROM SNITCH_DB.MAPLEMONK.availability_master_v2
    ) where RN = 1
    )
Select 
a.*,
b.sku_class,
b.final_ros  as online_final_ros,
b.natural_ros as online_natural_ros
from offline_master a
left join class b
on LOWER(a.sku_group) = LOWER(b.sku_group)
)
),
FILE_a AS (
sELECT * FROM SNITCH_DB.MAPLEMONK.MASTER_FILE
)
Select 
a.*,
b.CLUSTER,
b."BOH AREA" as BOH_AREA,
b."BASE STOCK" AS BASE_STOCK,
b."CARPET AREA" AS CARPET_AREA,
b."VM OPTION CAPACITY" AS VM_OPTION,
b."DOI BOH" AS DEPT_IDEAL
From details_23 a
left join FILE_a b
on a.BRANCH_CODE =b."STORE CODE"
) a

LEFT JOIN snitch_db.maplemonk.master_offine AS B
ON A.BRANCH_CODE = B."BRANCH CODE"


) a
left join ( Select * From (Select *,  
trim(lower(CASE
    WHEN LOWER(sku) LIKE '4mtl000%' THEN sku
    WHEN upper(sku) LIKE '4C-%' OR upper(sku) LIKE 'MP-%' 
    THEN SPLIT_PART(sku, '-', 1)
         || '-'
         || SPLIT_PART(sku, '-', 2)
         || '-'
         || SPLIT_PART(sku, '-', 3)
   WHEN POSITION('-' IN sku) > 0
    THEN SPLIT_PART(sku, '-', 1)
         || '-'
         || SPLIT_PART(sku, '-', 2)
    ELSE sku
  END))  AS logic_sku_group, ROW_NUMBER() OVER (PARTITION BY trim(lower(CASE
      WHEN LOWER(sku) LIKE '4mtl000%' THEN sku
    WHEN upper(sku) LIKE '4C-%' OR upper(sku) LIKE 'MP-%' 
    THEN SPLIT_PART(sku, '-', 1)
         || '-'
         || SPLIT_PART(sku, '-', 2)
         || '-'
         || SPLIT_PART(sku, '-', 3)
   WHEN POSITION('-' IN sku) > 0
    THEN SPLIT_PART(sku, '-', 1)
         || '-'
         || SPLIT_PART(sku, '-', 2)
    ELSE sku
  END))   ORDER BY 1 DESC) AS row_number  from snitch_db.maplemonk.logic_final_item_master ) where row_number = 1 ) b
on a.SKU_GROUP = b.logic_sku_group
where a.SKU_GROUP NOT LIKE  'cb%' and a.SKU_GROUP NOT LIKE  '%wbc' and a.SKU_GROUP NOT LIKE  'uniform%' and a.SKU_GROUP != '' and COALESCE(b.CATEGORY, '') != 'NON- TRADING'  AND a.sku_group not like '%bins%' and a.sku_group not like 'nt%'  AND a.sku_group not like '8%'
) ;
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
            