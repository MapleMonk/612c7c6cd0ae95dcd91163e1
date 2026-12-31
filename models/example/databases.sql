{% set post_hook_sql %}{% raw %}
CREATE table if not exists   CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_AMAZON_FACT_ITEMS
( Customer_id varchar,Shop_name varchar,Source varchar, order_id varchar, phone varchar, name varchar, email varchar, shipping_last_update_date varchar, sku varchar, product_id varchar, product_name varchar, currency varchar, city varchar, state varchar, order_status varchar, order_timestamp varchar, shipping_price float, quantity float, discount_before_tax float, tax float, total_Sales float, is_refund number(38,0), product_name_final varchar, product_category varchar, product_sub_category varchar,pincode varchar) ;


create table if not exists  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_EasyEcom_FACT_ITEMS
( customer_id varchar, Shop_name varchar,marketplace varchar,Source varchar, order_id varchar, contact_num varchar, customer_name varchar, email varchar, shipping_last_update_date varchar, sku varchar, product_id varchar, productname varchar, currency varchar, city varchar, state varchar, order_status varchar, order_Date varchar, shipping_price float, suborder_quantity float, discount float, tax float, selling_price float, is_refund number(38,0), suborder_id variant, product_name_final varchar, product_category varchar, product_sub_category varchar, new_customer_flag varchar, shipping_status varchar, days_in_shipment varchar, awb varchar,Marketplace_LineItem_ID varchar, reference_code varchar,LAST_UPDATE_DATE date,PAYMENT_MODE varchar,COURIER varchar,MANIFEST_DATE date, DELIVERED_DATE date,mapped_product_name varchar,mapped_category varchar, mapped_sub_category varchar, warehouse_name varchar,pincode varchar,source_pincode varchar) ;



create table if not exists  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_UNICOMMERCE_FACT_ITEMS
(                    order_id varchar
                    ,order_Date date
                    ,reference_code varchar
                    ,name varchar
                    ,email varchar
                    ,city varchar
                    ,state varchar
                    ,phone varchar
                    ,saleorderitemcode varchar
                    ,sales_order_item_id varchar
                    ,shippingpackagecode varchar
                    ,SHIPPINGPACKAGESTATUS varchar
                    ,shipping_status varchar
                    ,order_status varchar
                    ,Courier varchar
                    ,Dispatch_Date date
                    ,Delivered_date date
                    ,Return_flag int
                    ,Return_quantity int
                    ,suborder_quantity int
                    ,cancelled_quantity int
                    ,selling_price float
                    ,shipping_price float
                    ,tax float
                    ,discount float
                    ,shipping_last_update_date date
                    ,days_in_shipment float
                    ,awb varchar
                    ,marketplace varchar
                    ,payment_method varchar
                    ,PAYMENT_MODE varchar
                    ,PRODUCT_ID varchar
                    ,SKU varchar
                    ,SKU_CODE varchar
                    ,currency varchar
                    ,NEW_CUSTOMER_FLAG varchar
                    ,product_name varchar
                    ,mapped_product_name varchar
                    ,product_name_final varchar
                    ,mapped_category varchar
                    ,product_category varchar
                    ,mapped_sub_category varchar
                    ,product_sub_category varchar
                    ,warehouse_name varchar
                    ,pincode varchar) ;

create table if not exists  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_SHOPIFY_FACT_ITEMS(
        SHOPIFY_CUSTOMER_ID_FINAL	INT
        ,SHOPIFY_ACQUISITION_DATE	DATE
        ,SHOPIFY_FIRST_COMPLETE_ORDER_DATE	DATE
        ,MAPLE_MONK_ID_PHONE	INT
        ,SHOP_NAME	VARCHAR
        ,MARKETPLACE	VARCHAR
        ,ORDER_ID	VARCHAR
        ,ORDER_NAME	VARCHAR
        ,CUSTOMER_ID	INT
        ,NAME	VARCHAR
        ,EMAIL	VARCHAR
        ,PHONE	VARCHAR
        ,TAGS	VARCHAR
        ,LINE_ITEM_ID	VARIANT
        ,SKU	VARCHAR
        ,PRODUCT_ID	VARCHAR
        ,CURRENCY	VARCHAR
        ,IS_REFUND	INT
        ,SHIPPING_CITY	VARCHAR
        ,SHIPPING_STATE	VARCHAR
        ,CITY	VARCHAR
        ,STATE	VARCHAR
        ,PRODUCT_NAME	VARCHAR
        ,CATEGORY	VARCHAR
        ,ORDER_STATUS	VARCHAR
        ,ORDER_TIMESTAMP	TIMESTAMP_NTZ(9)
        ,LINE_ITEM_SALES	FLOAT
        ,QUANTITY	FLOAT
        ,REFUND_QUANTITY	INT
        ,REFUND_VALUE	FLOAT
        ,TAX	FLOAT
        ,TAX_RATE	FLOAT
        ,DISCOUNT	FLOAT
        ,DISCOUNT_BEFORE_TAX	FLOAT
        ,GROSS_SALES_AFTER_TAX	FLOAT
        ,GROSS_SALES_BEFORE_TAX	FLOAT
        ,NET_SALES_BEFORE_TAX	FLOAT
        ,SHIPPING_PRICE	FLOAT
        ,TOTAL_SALES	FLOAT
        ,SOURCE	VARCHAR
        ,MOMENTS_COUNT	INT
        ,DAYSTOCONVERT	INT
        ,SHOPIFYQL_FIRSTVISIT_UTM_SOURCE	VARCHAR
        ,SHOPIFYQL_MAPPED_SOURCE	VARCHAR
        ,SHOPIFYQL_MAPPED_CHANNEL	VARCHAR
        ,SHOPIFYQL_LAST_MOMENT_UTM_SOURCE	VARCHAR
        ,SHOPIFYQL_LAST_VISIT_NON_UTM_SOURCE	VARCHAR
        ,SHOPIFYQL_FIRSTVISIT_UTM_MEDIUM	VARCHAR
        ,SHOPIFYQL_LAST_MOMENT_UTM_MEDIUM	VARCHAR
        ,FINAL_UTM_CHANNEL	VARCHAR
        ,FINAL_UTM_CAMPAIGN	VARCHAR
        ,FINAL_UTM_SOURCE	VARCHAR
        ,REFERRER_NAME	VARCHAR
        ,CHECKOUT_MAPPED_SOURCE	VARCHAR
        ,CHECKOUT_MAPPED_CHANNEL	VARCHAR
        ,REFUND_DETAILS	ARRAY
        ,AWB	VARCHAR
        ,COURIER	VARCHAR
        ,SHIPPING_STATUS	VARCHAR
        ,SHIPPING_STATUS_UPDATE_DATE	VARCHAR
        ,TRACKING_URL	VARCHAR
        ,SHIPPING_CREATED_AT	VARCHAR
        ,GATEWAY	VARCHAR
        ,PAYMENT_MODE	VARCHAR
        ,SKU_CODE	VARCHAR
        ,COMMONSKUID	VARCHAR
        ,PRODUCT_NAME_FINAL	VARCHAR
        ,PRODUCT_CATEGORY	VARCHAR
        ,PRODUCT_SUB_CATEGORY	VARCHAR
        ,SHOPIFY_NEW_CUSTOMER_FLAG	VARCHAR
        ,SHOPIFY_NEW_CUSTOMER_FLAG_MONTH	VARCHAR
        ,SHOPIFY_ACQUISITION_PRODUCT	VARCHAR
        ,SHOPIFY_ACQUISITION_CHANNEL	VARCHAR
        ,SHOPIFY_ACQUISITION_SOURCE	VARCHAR
        ,SHIPPING_TAX	FLOAT
        ,SHIP_PROMOTION_DISCOUNT	FLOAT
        ,GIFT_WRAP_PRICE	FLOAT
        ,GIFT_WRAP_TAX	FLOAT
        ,pincode varchar) ;
                    
        
CREATE or replace TABLE CONSCIOUS_CHEMIST_DB.MAPLEMONK.shipment_status_mapping
                    (SHIPPING_STATUS VARCHAR(16777216),Mapped_Status VARCHAR(16777216));
                    
Insert into  CONSCIOUS_CHEMIST_DB.MAPLEMONK.shipment_status_mapping  values ('DELIVERED','Delivered')
                    ,('CANCELLED','Cancelled')
                    ,('DELIVERED TO ORIGIN','Returned')
                    ,('SHIPMENT CREATED','Shipment Created')
                    ,('RETURNED','Returned')
                    ,('IN TRANSIT','In Transit')
                    ,('DELIVERY DELAYED','In Transit')
                    ,('DELIVERED TO ORIGIN','RTO')
                    ,('CONFIRMED','Open')
                    ,('IN_TRANSIT','In Transit')
                    ,('RTO DELIVERED','RTO')
                    ,('CANCELED','Cancelled')
                    ,('RTO IN TRANSIT','RTO')
                    ,('REACHED AT DESTINATION HUB','In Transit')
                    ,('PICKED UP','In Transit')
                    ,('UNDELIVERED-2ND ATTEMPT','In Transit')
                    ,('RTO_OFD','RTO')
                    ,('OUT FOR DELIVERY','Out for delivery')
                    ,('RTO INITIATED','RTO')
                    ,('PICKUP EXCEPTION','Pickup Error')
                    ,('CANCELLATION REQUESTED','Pickup Error')
                    ,('READY TO SHIP','Ready to Ship')
                    ,('OUT_FOR_DELIVERY','Out for delivery')
                    ,('SHIPPED','In Transit')
                    ,('PICKUP RESCHEDULED','Pickup Error')
                    ,('UNDELIVERED-3RD ATTEMPT','In Transit')
                    ,('MISROUTED','Misrouted')
                    ,('PICKUP SCHEDULED','Pickup Error')
                    ,('UNDELIVERED-1ST ATTEMPT','In Transit')
                    ,('Not Traceble','Pickup Error')
                    ,('UNDELIVERED','In Transit')
                    ,('LOST','Lost')
                    ,('IN TRANSIT-EN-ROUTE','In Transit')
                    ,('Indian Speed Post','Indian Speed Post')
                    ,('Exception','Exception')
                    ,('Shipment Booked','Pickup Error')
                    ,('Assigned','Assigned')
                    ,('Pending','Pending')
                    ,('Printed','Printed')
                    ,('IN TRANSIT-AT DESTINATION HUB','In Transit')
                    ,('Upcoming','Order Yet To sync')
                    ,('RTO-In Transit','RTO')
                    ,('PICKUP ERROR','Pickup Error')
                    ,('RTO-Out for Delivery','RTO')
                    ,('RTO-Delivered','RTO')
                    ,('OUT FOR PICKUP','Pickup Error')
                    ,('RTO_NDR','RTO')
                    ,('RTO-Exception','Exception')
                    ,('Delayed','In Transit')
                    ,('IN TRANSIT-AT SOURCE HUB','In Transit')
                    ,('RTS','Underprocess')
                    ,('Manifested','Pickup Error')
                    ,('Dispatched','In Transit')
                    ,('RTO','RTO')
                    ,('Not Picked','Pickup Error')
                    ,('DAMAGED','Damaged')
                    ,('Closed','Cancelled')
                    ,('Open','Open')
                    ,('On Hold','On Hold')
                    ,('Shipped - Returned to Seller','RTO')
                    ,('Shipped - Delivered to Buyer','Delivered')
                    ,('Shipped - Picked Up','In Transit')
                    ,('Shipped - Rejected by Buyer','RTO')
                    ,('Shopify_Processed','Shopify_Processed')
                    ,('Ready to dispatch','Ready to Dispatch')
                    ,('RTO Undelivered','RTO')
                    ,('Shipment Lost','Lost')
                    ,('Shipment Error','Shipment Error')
                    ,('RTO In-Transit','RTO')
                    ,('Dispatch / RTO','RTO')
                    ,('Pending Pick-up','Pending')
                    ,('Dispatch/Intransit','In Transit')
                    ,('Dispatch /Lost and Damange','Lost')
                    ,('Dispatch /Undelivered','Undelivered')
                    ,('Non serviceable','Non Serviceable')
                    ,('Not serviceable','Non Serviceable')
                    ,('Dispatch/Delivered','Delivered')
                    ,('Refund','Refund')
                    ,('F&P','F&P')
                    ,('SHIPPED - RETURNING TO SELLER','RTO')
                    ,('SHIPPED - LOST IN TRANSIT','Lost')
                    ,('SHIPPED - DAMAGED','Damaged')
                    ,('SHIPPED - OUT FOR DELIVERY','Out for delivery');


create or replace table CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated_intermediate as  

select 
     Null as customer_id
    ,upper(SHOP_NAME) as SHOP_NAME
    ,upper(marketplace) AS marketplace
    ,upper(marketplace) AS CHANNEL
    ,upper(marketplace) AS SOURCE
    ,ORDER_ID::varchar AS ORDER_ID                                        
    ,reference_code
    ,contact_num as PHONE
    ,customer_name as NAME
    ,email as EMAIL
    ,shipping_last_update_date AS SHIPPING_LAST_UPDATE_DATE
    ,SKU
    ,PRODUCT_ID::varchar AS PRODUCT_ID                                     
    ,upper(PRODUCTNAME) AS PRODUCT_NAME
    ,CURRENCY
    ,upper(CITY) City
    ,upper(STATE) AS State
    ,upper(ORDER_STATUS) as Order_Status
    ,ORDER_DATE::date AS Order_Date
    
    ,SUBORDER_QUANTITY AS QUANTITY
    ,ifnull(SELLING_PRICE,0)-ifnull(tax,0)+ifnull(DISCOUNT,0) AS GROSS_SALES_BEFORE_TAX
    ,DISCOUNT AS DISCOUNT
    ,TAX
    ,SHIPPING_PRICE
    ,SELLING_PRICE AS SELLING_PRICE
    ,upper(ORDER_STATUS) as OMS_Order_Status
    ,upper(b.Shipping_status) AS SHIPPING_STATUS
    ,upper(coalesce(shipmap.final_shipping_status,b.shipping_status)) FINAL_SHIPPING_STATUS
    ,Marketplace_LineItem_ID::VARCHAR(16777216) as SALEORDERITEMCODE
    ,suborder_id::VARCHAR(16777216) as SALES_ORDER_ITEM_ID
    ,AWB::varchar AS AWB                                                   
    ,NULL Payment_Gateway
    ,payment_mode Payment_Mode
    ,UPPER(COURIER) COURIER
    ,MANIFEST_DATE as DISPATCH_DATE
    ,DELIVERED_DATE
    ,case when lower(coalesce(ShipMap.shipping_status,b.shipping_status)) = 'delivered' then 1 else 0 end AS DELIVERED_STATUS
    ,IS_REFUND AS RETURN_FLAG
    ,case when is_refund = 1 then suborder_quantity::int end returned_quantity
    ,case when RETURN_FLAG = 1 and lower(order_status) not in ('cancelled') then ifnull(is_refund,0) end returned_sales
    ,case when is_refund = 0 and lower(order_status) in ('cancelled') then suborder_quantity::int end cancelled_quantity
    ,new_customer_flag::varchar as NEW_CUSTOMER_FLAG
    ,NULL as ACQUISITION_PRODUCT
    ,Days_in_shipment AS DAYS_IN_SHIPMENT
    ,NULL AS ACQUSITION_DATE
    ,NULL AS commonsku
    ,upper(mapped_product_name)::VARCHAR(16777216) as PRODUCT_NAME_FINAL
    ,upper(mapped_category)::VARCHAR(16777216) as PRODUCT_CATEGORY
    ,upper(mapped_sub_category) as PRODUCT_SUB_CATEGORY
    ,upper(WAREHOUSE_NAME) WAREHOUSE
    ,pincode::varchar AS pincode                                         
    ,coalesce(b.source_pincode,null) as source_pincode
    
from  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_EasyEcom_FACT_ITEMS b
left join (
            select * 
                from 
                (
                    select upper(Shipping_status) shipping_status
                            ,upper(mapped_status) final_shipping_status
                            ,row_number() over (partition by lower(shipping_Status) order by 1) rw
                    from CONSCIOUS_CHEMIST_DB.MAPLEMONK.shipment_status_mapping
                )
                where rw = 1
            ) ShipMap
        on lower(coalesce(b.shipping_status,b.order_status)) = lower(ShipMap.shipping_status)
where lower(marketplace) not like ('%amazon%')
      and lower(marketplace) not like ('%flipkart%')
      and lower(marketplace) not like ('%shopify%')
      and lower(marketplace) not like ('%myntra%')

;

create  or replace table  CONSCIOUS_CHEMIST_DB.MAPLEMONK.Final_customerID as    
    with new_phone_numbers as
        (
            select phone, 
                contact_num,
                19700000000 + row_number() over( order by contact_num asc ) as maple_monk_id
            from 
                (
                    select distinct 
                        right(regexp_replace(phone, '[^a-zA-Z0-9]+'),10) as contact_num, 
                        phone
                    from  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated_intermediate
                ) a
        ),

    int as
        (
        select 
            contact_num,
            email,
            coalesce(maple_monk_id,id2) as maple_monk_id
        from
            (
            select 
                contact_num, 
                email,
                maple_monk_id,
                19800000000+row_number() over(partition by maple_monk_id is NULL order by email asc ) as id2
            from 
                (
                select distinct 
                    coalesce(p.contact_num,right(regexp_replace(e.contact_num, '[^a-zA-Z0-9]+'),10)) as contact_num, 
                    e.email,
                    maple_monk_id
                from 
                    (
                    select 
                        phone as contact_num,
                        email 
                    from  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated_intermediate
                    ) e
                    left join new_phone_numbers p 
                    on p.contact_num = right(regexp_replace(e.contact_num, '[^a-zA-Z0-9]+'),10)
                ) a
            )  b        
        ) 

select 
    contact_num,
    email,
    maple_monk_id
from int
where coalesce(contact_num,email) is not NULL;


create or replace table  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated as
select 
    coalesce(m.maple_monk_id_phone, d.maple_monk_id) as customer_id_final, 
    min(order_date) over(partition by customer_id_final) as acquisition_date, 
    min(case when lower(order_status) not in ('cancelled') then order_date end) over(partition by customer_id_final) as first_complete_order_date,
    m.*
from 
    (
    select
        c.maple_monk_id as maple_monk_id_phone,
        o.*   
    from  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated_intermediate o
    left join 
        (
        select * 
        from 
            (
            select 
                contact_num phone,
                maple_monk_id, 
                row_number() over (partition by contact_num order by maple_monk_id asc) magic 
            from  CONSCIOUS_CHEMIST_DB.MAPLEMONK.Final_customerID
            ) 
        where magic =1 
        )c
    on c.phone = right(regexp_replace(o.phone, '[^a-zA-Z0-9]+'),10)
    )m
    left join 
        (
        select distinct 
            maple_monk_id, 
            email 
        from   CONSCIOUS_CHEMIST_DB.MAPLEMONK.Final_customerID 
        where contact_num is null 
        )d
    on d.email = m.email;


ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated drop COLUMN new_customer_flag ;
ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated ADD COLUMN new_customer_flag varchar(50);
ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated ADD COLUMN new_customer_flag_month varchar(50);

ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated drop COLUMN acquisition_product ;
ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated ADD COLUMN acquisition_product varchar(16777216);

ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated ADD COLUMN acquisition_channel varchar(16777216);
ALTER TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated ADD COLUMN acquisition_marketplace varchar(16777216);

UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated AS A
SET A.new_customer_flag = B.flag
FROM (
 SELECT DISTINCT
        order_id,
        customer_id_final,
        Order_Date,
        CASE  
          WHEN Order_Date = first_complete_order_date then 'New'
            WHEN Order_Date < first_complete_order_date or first_complete_order_date is null THEN 'Yet to make completed order'
            WHEN Order_Date > first_complete_order_date then 'Repeat'
          END AS Flag  
        FROM  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated)AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final;


UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated

SET new_customer_flag =
                        CASE  
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) in ('cancelled') end) THEN 'Yet to make completed order'
     ELSE new_customer_flag 
   END;

   
UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated AS A  
SET    A.new_customer_flag_month = B.flag  
FROM   (
        SELECT DISTINCT order_id,
                        customer_id_final,
                        Order_Date,
                         CASE  
                                                      WHEN Last_day(order_date, 'month') = Last_day(first_complete_order_date, 'month') THEN 'New'
                                                      WHEN Last_day(order_date, 'month') < Last_day(first_complete_order_date, 'month') or acquisition_date is null THEN 'Yet to make completed order'
                                                    WHEN Last_day(order_date, 'month') > Last_day(first_complete_order_date, 'month') THEN 'Repeat'
                                      END AS Flag 
                      FROM             CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated)AS B  
WHERE  A.order_id = B.order_id  
AND    A.customer_id_final = B.customer_id_final;

 

UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated
SET    new_customer_flag_month =
      CASE  
             WHEN new_customer_flag_month IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
             ELSE new_customer_flag_month 
       END;  

   
CREATE OR replace temporary TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.temp_source_1 AS
SELECT DISTINCT 
    customer_id_final,
    channel, 
    marketplace
FROM (
    SELECT DISTINCT 
        customer_id_final, 
        order_date,
        source as channel,
        shop_name as marketplace,
        Min(case when lower(order_status) <> 'cancelled' then order_date end) OVER (partition BY customer_id_final) firstOrderdate  
    FROM  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated 
    ) res  
WHERE order_date=firstorderdate;



UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated  AS a  
SET a.acquisition_channel=b.channel
FROM    CONSCIOUS_CHEMIST_DB.MAPLEMONK.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;

UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated  AS a  
SET a.acquisition_marketplace=b.marketplace 
FROM  CONSCIOUS_CHEMIST_DB.MAPLEMONK.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;

UPDATE CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated
SET state = CASE
    WHEN UPPER(state) IN ('AP', 'ANDHRA PRADESH') THEN 'ANDHRA PRADESH'
    WHEN UPPER(state) IN ('AR', 'ARUNACHAL PRADESH') THEN 'ARUNACHAL PRADESH'
    WHEN UPPER(state) IN ('AS', 'ASSAM') THEN 'ASSAM'
    WHEN UPPER(state) IN ('BR', 'BIHAR') THEN 'BIHAR'
    WHEN UPPER(state) IN ('CT', 'CHHATTISGARH') THEN 'CHHATTISGARH'
    WHEN UPPER(state) IN ('GA', 'GOA') THEN 'GOA'
    WHEN UPPER(state) IN ('GJ', 'GUJARAT') THEN 'GUJARAT'
    WHEN UPPER(state) IN ('HR', 'HARYANA') THEN 'HARYANA'
    WHEN UPPER(state) IN ('HP', 'HIMACHAL PRADESH') THEN 'HIMACHAL PRADESH'
    WHEN UPPER(state) IN ('JH', 'JHARKHAND') THEN 'JHARKHAND'
    WHEN UPPER(state) IN ('KA', 'KARNATAKA') THEN 'KARNATAKA'
    WHEN UPPER(state) IN ('KL', 'KERALA') THEN 'KERALA'
    WHEN UPPER(state) IN ('MP', 'MADHYA PRADESH') THEN 'MADHYA PRADESH'
    WHEN UPPER(state) IN ('MH', 'MAHARASHTRA') THEN 'MAHARASHTRA'
    WHEN UPPER(state) IN ('MN', 'MANIPUR') THEN 'MANIPUR'
    WHEN UPPER(state) IN ('ML', 'MEGHALAYA') THEN 'MEGHALAYA'
    WHEN UPPER(state) IN ('MZ', 'MIZORAM') THEN 'MIZORAM'
    WHEN UPPER(state) IN ('NL', 'NAGALAND') THEN 'NAGALAND'
    WHEN UPPER(state) IN ('OR', 'ODISHA') THEN 'ODISHA'
    WHEN UPPER(state) IN ('PB', 'PUNJAB') THEN 'PUNJAB'
    WHEN UPPER(state) IN ('RJ', 'RAJASTHAN') THEN 'RAJASTHAN'
    WHEN UPPER(state) IN ('SK', 'SIKKIM') THEN 'SIKKIM'
    WHEN UPPER(state) IN ('TN', 'TAMIL NADU') THEN 'TAMIL NADU'
    WHEN UPPER(state) IN ('TS', 'TL', 'TELANGANA') THEN 'TELANGANA'
    WHEN UPPER(state) IN ('TR', 'TRIPURA') THEN 'TRIPURA'
    WHEN UPPER(state) IN ('UP', 'UTTAR PRADESH') THEN 'UTTAR PRADESH'
    WHEN UPPER(state) IN ('UT', 'UK', 'UTTARAKHAND') THEN 'UTTARAKHAND'
    WHEN UPPER(state) IN ('WB', 'WEST BENGAL') THEN 'WEST BENGAL'
    WHEN UPPER(state) IN ('AN', 'ANDAMAN AND NICOBAR ISLANDS', 'ANDAMAN & NICOBAR ISLANDS') THEN 'ANDAMAN AND NICOBAR ISLANDS'
    WHEN UPPER(state) IN ('CH', 'CHANDIGARH') THEN 'CHANDIGARH'
    WHEN UPPER(state) IN ('DN', 'DADRA AND NAGAR HAVELI') THEN 'DADRA AND NAGAR HAVELI'
    WHEN UPPER(state) IN ('DD', 'DAMAN AND DIU') THEN 'DAMAN AND DIU'
    WHEN UPPER(state) IN ('LD', 'LAKSHADWEEP') THEN 'LAKSHADWEEP'
    WHEN UPPER(state) IN ('DL', 'DELHI') THEN 'DELHI'
    WHEN UPPER(state) IN ('PY', 'PUDUCHERRY') THEN 'PUDUCHERRY'
    WHEN UPPER(state) IN ('JK', 'JAMMU AND KASHMIR', 'JAMMU & KASHMIR') THEN 'JAMMU AND KASHMIR'
    WHEN UPPER(state) = 'LADAKH' THEN 'LADAKH'
    ELSE state
END
WHERE UPPER(state) IN (
    'AP', 'AR', 'AS', 'BR', 'CT', 'GA', 'GJ', 'HR', 'HP', 'JH', 'KA', 'KL', 'MP', 'MH', 'MN', 'ML', 'MZ',
    'NL', 'OR', 'PB', 'RJ', 'SK', 'TN', 'TS', 'TL', 'TR', 'UP', 'UT', 'UK', 'WB', 'AN', 'CH', 'DN', 'DD',
    'LD', 'DL', 'PY', 'JK', 'JAMMU & KASHMIR', 'ANDAMAN & NICOBAR ISLANDS'
);


CREATE OR replace temporary TABLE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.temp_product_1 AS
SELECT DISTINCT 
    customer_id_final,
    product_name_final,
    Row_number() OVER (partition BY customer_id_final ORDER BY SELLING_PRICE DESC) rowid  
FROM    (
        SELECT DISTINCT 
            customer_id_final,
            order_date,
            product_name_final,
            SELLING_PRICE ,
            Min(case when lower(order_status) <> 'cancelled' then order_date end) OVER (partition BY customer_id_final) firstOrderdate  
        FROM  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated 
        )res  
WHERE order_date=firstorderdate;

UPDATE  CONSCIOUS_CHEMIST_DB.MAPLEMONK.CONSCIOUS_CHEMIST_DB_sales_consolidated AS A  
SET A.acquisition_product=B.product_name_final  
FROM    (
        SELECT *
        FROM    CONSCIOUS_CHEMIST_DB.MAPLEMONK.temp_product_1 
        WHERE  rowid=1
        )B  
WHERE A.customer_id_final = B.customer_id_final;



CREATE OR REPLACE TABLE CONSCIOUS_CHEMIST_DB.maplemonk.CONSCIOUS_CHEMIST_easyecom_returns_fact_items AS
SELECT 
    IFNULL(FE.Source, 'NA') AS Marketing_CHANNEL,
    FR.*
FROM CONSCIOUS_CHEMIST_DB.maplemonk.CONSCIOUS_CHEMIST_easyecom_returns_intermediate FR
LEFT JOIN (
    SELECT DISTINCT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        Source 
    FROM CONSCIOUS_CHEMIST_DB.maplemonk.CONSCIOUS_CHEMIST_DB_sales_consolidated
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from CONSCIOUS_CHEMIST_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            