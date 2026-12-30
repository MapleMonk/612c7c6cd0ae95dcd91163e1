{% set post_hook_sql %}{% raw %}
create or replace table prd_db.beardo.customer_repeat_analysis as

with 
 l12_repeat as (
select date_trunc('month', ordeR_date) month,
count(distinct customer_id_final) customers
  FROM prd_db.beardo.dwh_SALES_CONSOLIDATED
WHERE customer_id_final IS NOT NULL 
  AND LOWER(order_status) <> 'cancelled' and new_customer_flag = 'Repeat'
  and datediff('month', acquisition_date, ordeR_date) <= 11
  group by 1
 ),

  l6_repeat as (
select date_trunc('month', ordeR_date) month,
count(distinct customer_id_final) customers
  FROM prd_db.beardo.dwh_SALES_CONSOLIDATED
WHERE customer_id_final IS NOT NULL 
  AND LOWER(order_status) <> 'cancelled' and new_customer_flag = 'Repeat'
  and datediff('month', acquisition_date, ordeR_date) <= 5
  group by 1
),

 l3_repeat as (
select date_trunc('month', ordeR_date) month,
count(distinct customer_id_final) customers
  FROM prd_db.beardo.dwh_SALES_CONSOLIDATED
WHERE customer_id_final IS NOT NULL 
  AND LOWER(order_status) <> 'cancelled' and new_customer_flag = 'Repeat'
  and datediff('month', acquisition_date, ordeR_date) <= 2
  group by 1
  ),


   l1_repeat as (
select date_trunc('month', ordeR_date) month,
count(distinct customer_id_final) customers
  FROM prd_db.beardo.dwh_SALES_CONSOLIDATED
WHERE customer_id_final IS NOT NULL 
  AND LOWER(order_status) <> 'cancelled' and new_customer_flag = 'Repeat'
  and datediff('month', acquisition_date, ordeR_date) = 0 and order_date > acquisition_Date
  group by 1
)

select a.*,
L12_repeat.customers l12_repeat_customers,
L6_repeat.customers l6_repeat_customers,
L3_repeat.customers l3_repeat_customers,
L1_repeat.customers l1_repeat_customers
from

(select 
date_trunc('month', ordeR_date) month,
count(distinct case when datediff('month', acquisition_date, ordeR_date) <= 11
then customer_id_final end ) customers_acq_L12m,
count(distinct case when datediff('month', acquisition_date, ordeR_date) <= 5
then customer_id_final end) customers_acq_L6m,
count(distinct case when datediff('month', acquisition_date, ordeR_date) <= 2
then customer_id_final end) customers_acq_L3m,
count(distinct case when datediff('month', acquisition_date, ordeR_date) = 0
then customer_id_final end) customers_acq_L1m
FROM prd_db.beardo.dwh_SALES_CONSOLIDATED
WHERE customer_id_final IS NOT NULL 
  AND LOWER(order_status) <> 'cancelled'
  group by 1
  ) a

  left join
   l12_repeat  on l12_repeat.month =  a.month
   left join
   l6_repeat  on l6_repeat.month =  a.month
   left join
   l3_repeat  on l3_repeat.month =  a.month
   left join
   l1_repeat  on l1_repeat.month =  a.month
  ;

  


CREATE OR REPLACE TEMPORARY TABLE temp_order_sequence AS
SELECT 
    customer_id_final,
    order_id,
    Acquisition_Type,
    acquisition_product,
    acquisition_product_category,
    acquisition_product_sub_category,
    acquisition_skucode,
    acquisition_channel,
    acquisition_marketplace,
    shop_name,
    product_name_final as product_name,
    product_category,
    product_sub_category,
    order_date,
    selling_price,
    Acquisition_Date,
    DENSE_RANK() OVER (PARTITION BY customer_id_final ORDER BY order_date, order_id) as order_rank
FROM prd_db.beardo.dwh_SALES_CONSOLIDATED
WHERE customer_id_final IS NOT NULL 
  AND LOWER(order_status) <> 'cancelled';

CREATE OR REPLACE TEMPORARY TABLE temp_top_second_purchase AS
SELECT 
    customer_id_final,
    product_name as second_purchased_product,
    product_category as second_purchased_category,
    product_sub_category as second_purchased_sub_category
FROM (
    SELECT 
        customer_id_final,
        product_name,
        product_category,
        product_sub_category,
        ROW_NUMBER() OVER (PARTITION BY customer_id_final ORDER BY selling_price DESC) as item_rank
    FROM temp_order_sequence
    WHERE order_rank = 2
)
WHERE item_rank = 1;




CREATE OR REPLACE TABLE prd_db.beardo.dwh_CUSTOMER_RETENTION AS 
SELECT year(Acquisition_Date) Acquisition_Year,
        monthname(Acquisition_Date) Acquisition_Month,
        last_day(Acquisition_Date) Acquisition_Month_LastDate,
        Acquisition_Channel,
        Acquisition_Marketplace,
        Acquisition_Product,
        Acquisition_Type,
        Acquisition_skucode,
        acquisition_product_category,
        acquisition_product_sub_category,
        spi.second_purchased_product as Second_Purchased_Product,
        spi.second_purchased_category as Second_Purchased_Category,
        res.Shop_Name as Purchase_Marketplace,
        count(distinct res.customer_id_final) total_customers,
        count(distinct case when lower(Acquisition_Marketplace) like  '%shopify%' then res.customer_id_final end) Shopify_Acquired_Customers,
        count(distinct case when lower(Acquisition_Marketplace) like  '%cred%' then res.customer_id_final end) CRED_Acquired_Customers,
        count(distinct case when last_day(Acquisition_Date)=last_day(order_date) then res.order_id end) total_orders,
        sum(case when last_day(Acquisition_Date)=last_day(order_date) then res.selling_price end) total_sales,
        count(distinct case when last_day(Acquisition_Date)<>last_day(order_date) then res.customer_id_final end) mn_c,
        count(distinct case when last_day(Acquisition_Date)<>last_day(order_date) and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) mn_c_Shopify,
        count(distinct case when last_day(Acquisition_Date)<>last_day(order_date) then res.order_id end) mn_o,
        count(distinct case when last_day(Acquisition_Date)<>last_day(order_date) and lower(res.shop_name) like '%shopify%' then res.order_id end) mn_o_Shopify,
        sum(case when last_day(Acquisition_Date)<>last_day(order_date) then res.selling_price end) mn_s,
        sum(case when last_day(Acquisition_Date)<>last_day(order_date) and lower(res.shop_name) like '%shopify%' then res.selling_price end) mn_s_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(Acquisition_Date)<>last_day(order_date) then res.customer_id_final end) product_mn_c,
        count(distinct case when acquisition_product=product_name and last_day(Acquisition_Date)<>last_day(order_date) and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_mn_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(Acquisition_Date)<>last_day(order_date) then res.order_id end) product_mn_o,
        count(distinct case when acquisition_product=product_name and last_day(Acquisition_Date)<>last_day(order_date) and lower(res.shop_name) like '%shopify%' then res.order_id end) product_mn_o_Shopify,
        sum(case when acquisition_product=product_name and last_day(Acquisition_Date)<>last_day(order_date) then res.selling_price end) product_mn_s,
        sum(case when acquisition_product=product_name and last_day(Acquisition_Date)<>last_day(order_date) and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_mn_s_Shopify,
        count(distinct case when last_day(Acquisition_Date)=last_day(order_date) and order_date::Date > acquisition_date::Date then res.customer_id_final end) m1_c,
        count(distinct case when last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m2_c,
        count(distinct case when last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m3_c,
        count(distinct case when last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m4_c,
        count(distinct case when last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m5_c,
        count(distinct case when last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m6_c,
        count(distinct case when last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m7_c,
        count(distinct case when last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m8_c,
        count(distinct case when last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m9_c,
        count(distinct case when last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m10_c,
        count(distinct case when last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m11_c,
        count(distinct case when last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m12_c,
        count(distinct case when last_day(dateadd(month,12,Acquisition_Date))=last_day(order_date) then res.customer_id_final end) m13_c,
        count(distinct case when datediff(month,last_day(Acquisition_Date), last_day(order_date)) in (1,2,3) then res.customer_id_final end) m0to3_c,
        count(distinct case when datediff(month,last_day(Acquisition_Date), last_day(order_date)) in (1,2,3,4,5,6) then res.customer_id_final end) m0to6_c,
        count(distinct case when datediff(month,last_day(Acquisition_Date), last_day(order_date)) in (1,2,3,4,5,6,7,8,9) then res.customer_id_final end) m0to9_c,
        count(distinct case when datediff(month,last_day(Acquisition_Date), last_day(order_date)) in (1,2,3,4,5,6,7,8,9,10,11,12) then res.customer_id_final end) m0to12_c,
        count(distinct case when last_day(Acquisition_Date)=last_day(order_date) and order_date::Date > acquisition_date::Date then res.order_id end) m1_o,
        count(distinct case when last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date) then res.order_id end) m2_o,
        count(distinct case when last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date) then res.order_id end) m3_o,
        count(distinct case when last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date) then res.order_id end) m4_o,
        count(distinct case when last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date) then res.order_id end) m5_o,
        count(distinct case when last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date) then res.order_id end) m6_o,
        count(distinct case when last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date) then res.order_id end) m7_o,
        count(distinct case when last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date) then res.order_id end) m8_o,
        count(distinct case when last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date) then res.order_id end) m9_o,
        count(distinct case when last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date) then res.order_id end) m10_o,
        count(distinct case when last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date) then res.order_id end) m11_o,
        count(distinct case when last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date) then res.order_id end) m12_o,
        sum(case when last_day(Acquisition_Date)=last_day(order_date) and order_date::Date > acquisition_date::Date then ifnull(res.selling_price,0) end) m1_s,
        sum(case when last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m2_s,
        sum(case when last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m3_s,
        sum(case when last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m4_s,
        sum(case when last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m5_s,
        sum(case when last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m6_s,
        sum(case when last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m7_s,
        sum(case when last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m8_s,
        sum(case when last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m9_s,
        sum(case when last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m10_s,
        sum(case when last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m11_s,
        sum(case when last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date) then ifnull(res.selling_price,0) end) m12_s,
        count(distinct case when acquisition_product=product_name and last_day(Acquisition_Date)=last_day(order_date) and order_date::Date > acquisition_date::Date then res.customer_id_final end) product_m1_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,1,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m2_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,2,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m3_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,3,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m4_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,4,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m5_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,5,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m6_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,6,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m7_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,7,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m8_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,8,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m9_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,9,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m10_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,10,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m11_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,11,Acquisition_Date))= last_day(order_date) then res.customer_id_final end) product_m12_c,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,1,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m2_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,2,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m3_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,3,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m4_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,4,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m5_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,5,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m6_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,6,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m7_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,7,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m8_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,8,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m9_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,9,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m10_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,10,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m11_o,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,11,Acquisition_Date))= last_day(order_date) then res.order_id end) product_m12_o,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m2_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m3_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m4_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m5_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m6_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m7_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m8_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m9_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m10_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m11_s,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date) then res.selling_price end) product_m12_s,
        count(distinct case when last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m2_c_Shopify,
        count(distinct case when last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m3_c_Shopify,
        count(distinct case when last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m4_c_Shopify,
        count(distinct case when last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m5_c_Shopify,
        count(distinct case when last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m6_c_Shopify,
        count(distinct case when last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m7_c_Shopify,
        count(distinct case when last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m8_c_Shopify,
        count(distinct case when last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m9_c_Shopify,
        count(distinct case when last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m10_c_Shopify,
        count(distinct case when last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m11_c_Shopify,
        count(distinct case when last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) m12_c_Shopify,
        count(distinct case when last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m2_o_Shopify,
        count(distinct case when last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m3_o_Shopify,
        count(distinct case when last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m4_o_Shopify,
        count(distinct case when last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m5_o_Shopify,
        count(distinct case when last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m6_o_Shopify,
        count(distinct case when last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m7_o_Shopify,
        count(distinct case when last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m8_o_Shopify,
        count(distinct case when last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m9_o_Shopify,
        count(distinct case when last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m10_o_Shopify,
        count(distinct case when last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m11_o_Shopify,
        count(distinct case when last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) m12_o_Shopify,
        sum(case when last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m2_s_Shopify,
        sum(case when last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m3_s_Shopify,
        sum(case when last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m4_s_Shopify,
        sum(case when last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m5_s_Shopify,
        sum(case when last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m6_s_Shopify,
        sum(case when last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m7_s_Shopify,
        sum(case when last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m8_s_Shopify,
        sum(case when last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m9_s_Shopify,
        sum(case when last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m10_s_Shopify,
        sum(case when last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m11_s_Shopify,
        sum(case when last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) m12_s_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,1,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m2_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,2,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m3_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,3,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m4_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,4,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m5_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,5,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m6_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,6,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m7_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,7,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m8_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,8,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m9_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,9,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m10_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,10,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m11_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,11,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.customer_id_final end) product_m12_c_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,1,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m2_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,2,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m3_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,3,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m4_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,4,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m5_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,5,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m6_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,6,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m7_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,7,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m8_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,8,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m9_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,9,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m10_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,10,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m11_o_Shopify,
        count(distinct case when acquisition_product=product_name and last_day(dateadd(month,11,Acquisition_Date))= last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.order_id end) product_m12_o_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,1,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m2_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,2,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m3_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,3,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m4_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,4,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m5_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,5,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m6_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,6,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m7_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,7,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m8_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,8,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m9_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,9,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m10_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,10,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m11_s_Shopify,
        sum(case when acquisition_product=product_name and last_day(dateadd(month,11,Acquisition_Date))=last_day(order_date)  and lower(res.shop_name) like '%shopify%' then res.selling_price end) product_m12_s_Shopify
FROM temp_order_sequence res

LEFT JOIN temp_top_second_purchase spi 
   ON res.customer_id_final = spi.customer_id_final 

group by year(Acquisition_Date),
            monthname(Acquisition_Date),
            last_day(Acquisition_Date),
            Acquisition_channel,
            Acquisition_Type,
            acquisition_marketplace,
            Acquisition_Product,
            acquisition_product_category,
            acquisition_product_sub_category,
            acquisition_skucode,
            spi.second_purchased_product,
            spi.second_purchased_category,
            res.shop_name
;

CREATE OR REPLACE TABLE beardo.dwh_cohort_analysis_beardo AS

WITH customer_base AS (
    SELECT
        customer_id_final,
        DATE_TRUNC('MONTH', COALESCE(acquisition_date, MIN(order_date) OVER (PARTITION BY customer_id_final)))::DATE AS order_month,
        DATE_TRUNC('MONTH', order_date)::DATE AS date1,
        MAX(email) OVER (PARTITION BY customer_id_final) AS email,
        MAX(phone) OVER (PARTITION BY customer_id_final) AS phone,
        selling_price
    FROM prd_db.beardo.dwh_sales_consolidated
    WHERE customer_id_final IS NOT NULL
      AND order_date IS NOT NULL
      AND order_status NOT IN ('CANCELLED')
),

monthly_customer_sales AS (
    SELECT
        date1,
        order_month,
        customer_id_final,
        email,
        DATEDIFF('MONTH', order_month, date1) AS next_month,
        phone,
        SUM(COALESCE(selling_price, 0)) AS sales
    FROM customer_base
    WHERE date1 >= order_month
    GROUP BY
        date1,
        order_month,
        customer_id_final,
        email,
        phone
),

monthly_marketing_spend AS (
    SELECT
        DATE_TRUNC('MONTH', date)::DATE AS spend_month,
        SUM(COALESCE(spend, 0)) AS spend
    FROM prd_db.beardo.dwh_marketing_consolidated
    WHERE date IS NOT NULL
    GROUP BY 1
)

SELECT
    s.date1 AS "DATE1",
    s.order_month AS "ORDER_MONTH",
    s.customer_id_final AS "CUSTOMER_ID_FINAL",
    s.email AS "EMAIL",
    s.next_month AS "NEXT_MONTH",
    s.phone AS "PHONE",
    s.sales AS "SALES",
    COALESCE(m.spend, 0) AS "SPEND"
FROM monthly_customer_sales s
LEFT JOIN monthly_marketing_spend m
    ON s.order_month = m.spend_month;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from PRD_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            