{% set post_hook_sql %}{% raw %}
CREATE table if not exists   daniel_klein_DB.MAPLEMONK.daniel_klein_DB_AMAZON_FACT_ITEMS
( Customer_id varchar,Shop_name varchar,Source varchar, order_id varchar, phone varchar, name varchar, email varchar, shipping_last_update_date varchar, sku varchar, product_id varchar, product_name varchar, currency varchar, city varchar, state varchar, order_status varchar, order_timestamp varchar, shipping_price float, quantity float, discount_before_tax float, tax float, total_Sales float, is_refund number(38,0), product_name_final varchar, product_category varchar, product_sub_category varchar) ;


create table if not exists  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_EasyEcom_FACT_ITEMS
( customer_id varchar, Shop_name varchar,marketplace varchar,Source varchar, order_id varchar, contact_num varchar, customer_name varchar, email varchar, shipping_last_update_date varchar, sku varchar, product_id varchar, productname varchar, currency varchar, city varchar, state varchar, order_status varchar, order_Date varchar, shipping_price float, suborder_quantity float, discount float, tax float, selling_price float, is_refund number(38,0), suborder_id variant, product_name_final varchar, product_category varchar, product_sub_category varchar, new_customer_flag varchar, shipping_status varchar, days_in_shipment varchar, awb varchar,Marketplace_LineItem_ID varchar, reference_code varchar,LAST_UPDATE_DATE date,PAYMENT_MODE varchar,COURIER varchar,MANIFEST_DATE date, DELIVERED_DATE date,mapped_product_name varchar,mapped_category varchar, mapped_sub_category varchar, warehouse_name varchar) ;



create table if not exists  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_UNICOMMERCE_FACT_ITEMS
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
                    ,warehouse_name varchar) ;

create table if not exists  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_SHOPIFY_FACT_ITEMS(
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
        ,GIFT_WRAP_TAX	FLOAT) ;
                    
        
CREATE or replace TABLE daniel_klein_DB.MAPLEMONK.shipment_status_mapping
                    (SHIPPING_STATUS VARCHAR(16777216),Mapped_Status VARCHAR(16777216));
                    
Insert into  daniel_klein_DB.MAPLEMONK.shipment_status_mapping  values ('DELIVERED','Delivered')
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


create or replace table  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated_intermediate as 

select 
     Null as customer_id
    ,upper(marketplace) shop_name
    ,upper(marketplace) marketplace
    ,upper(marketplace) AS CHANNEL
    ,upper(marketplace) AS SOURCE
    ,upper(marketplace) Campaign
    ,ORDER_ID
    ,reference_code
    ,phone as PHONE
    ,name as NAME
    ,email as EMAIL
    ,shipping_last_update_date AS SHIPPING_LAST_UPDATE_DATE
    ,SKU as SKU_Code
    ,b.PRODUCT_ID
    ,PRODUCT_NAME AS PRODUCT_NAME
    ,CURRENCY
    ,upper(CITY) as city
    ,upper(STATE) AS State
    ,upper(ORDER_STATUS) order_status
    ,ORDER_DATE::date AS Order_Date
    ,SUBORDER_QUANTITY AS QUANTITY
    ,ifnull(SELLING_PRICE,0) - ifnull(tax,0) gross_sales_before_tax 
    ,DISCOUNT AS DISCOUNT
    ,TAX
    ,SHIPPING_PRICE
    ,SELLING_PRICE AS SELLING_PRICE
    ,upper(ORDER_STATUS) as OMS_ORDER_STATUS
    ,upper(b.shipping_status) AS SHIPPING_STATUS
    ,upper(coalesce(shipmap.final_shipping_status,b.shipping_status)) FINAL_SHIPPING_STATUS
    ,saleOrderItemCode as SALEORDERITEMCODE
    ,SALES_ORDER_ITEM_ID as SALES_ORDER_ITEM_ID
    ,AWB
    ,null as payment_gateway
    ,payment_mode
    ,COURIER
    ,DISPATCH_DATE AS DISPATCH_DATE
    ,delivery_date as delivered_date
    ,case when upper(FINAL_SHIPPING_STATUS) in ('DELIVERED') then 1 end AS DELIVERED_STATUS
    ,return_flag AS RETURN_FLAG
    ,case when return_flag = 1 then suborder_quantity::int end returned_quantity
    ,case when return_flag = 1 then selling_price::float end returned_sales
    ,case when return_flag = 0 and lower(order_status) in ('cancelled') then suborder_quantity::int end cancelled_quantity
    ,NULL as NEW_CUSTOMER_FLAG 
    ,NULL as ACQUISITION_PRODUCT
    ,case when order_status='COMPLETE' then delivered_date::date-order_date::date
            else current_date - order_date::Date end as days_in_shipment
    ,NULL AS ACQUSITION_DATE
    ,sku
    ,upper(b.mapped_product_name) PRODUCT_NAME_FINAL
    ,upper(b.mapped_category) PRODUCT_CATEGORY
    ,upper(b.mapped_sub_category) PRODUCT_SUB_CATEGORY
    ,upper(warehouse_name) warehouse
    ,b.commonsku as Commonsku
    ,b.sku_mrp as SKU_MRP
    ,b.brand as BRAND
    ,'UNIWARE' as data_source
    
from DANIEL_KLEIN_DB.MAPLEMONK.DANIEL_KLEIN_DB_UNICOMMERCE_FACT_ITEMS b

left join (
            select * 
                from 
                (
                    select upper(Shipping_status) shipping_status
                            ,upper(mapped_status) final_shipping_status
                            ,row_number() over (partition by lower(shipping_Status) order by 1) rw
                    from daniel_klein_DB.MAPLEMONK.shipment_status_mapping
                )
                where rw = 1
            ) ShipMap
        on lower(coalesce(b.shipping_status,b.order_status)) = lower(ShipMap.shipping_status)

Union all
Select 
    customer_id,
    SHOP_NAME,
    marketplace,
    CHANNEL,
    SOURCE,
    Final_UTM_Campaign,
    ORDER_ID,
    reference_code,
    PHONE,
    NAME,
    EMAIL,
    SHIPPING_LAST_UPDATE_DATE,
    SKU,
    PRODUCT_ID,
    PRODUCT_NAME,
    CURRENCY,
    CITY,
    STATE,
    ORDER_STATUS,
    Order_Date,
    TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) AS QUANTITY,
    Cast(GROSS_SALES_BEFORE_TAX as Float) as GROSS_SALES_BEFORE_TAX,
    DISCOUNT,
    TAX,
    SHIPPING_PRICE,
    Cast(SELLING_PRICE as Float) as SELLING_PRICE,
    OMS_order_status,
    SHIPPING_STATUS,
    FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID,
    AWB,
    PAYMENT_GATEWAY,
    Payment_Mode,
    COURIER,
    DISPATCH_DATE,
    DELIVERED_DATE,
    DELIVERED_STATUS,
    RETURN_FLAG,
    returned_quantity,
    returned_sales,
    cancelled_quantity,
    NEW_CUSTOMER_FLAG,
    acquisition_product,
    Days_in_Shipment,
    ACQUISITION_DATE,
    SKU_CODE,
    PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    PRODUCT_SUB_CATEGORY,
    WAREHOUSE,
    commonsku as commonsku,
    MRP * TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) as MRP,
    NULL as BRAND,
    'AMAZON OR' as data_source
    
From daniel_klein_DB.MAPLEMONK.DK_S3_AmazonOR_Sales_Fact_Items

Union all

Select 
    customer_id,
    SHOP_NAME,
    marketplace,
    CHANNEL,
    SOURCE,
    Final_UTM_Campaign,
    ORDER_ID,
    reference_code,
    PHONE,
    NAME,
    EMAIL,
    SHIPPING_LAST_UPDATE_DATE,
    SKU,
    PRODUCT_ID,
    PRODUCT_NAME,
    CURRENCY,
    CITY,
    STATE,
    ORDER_STATUS,
    Order_Date,
    TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) AS QUANTITY,
    TRY_TO_DOUBLE(REPLACE(GROSS_SALES_BEFORE_TAX, ',', '')) AS GROSS_SALES_BEFORE_TAX,
    DISCOUNT,
    TAX,
    SHIPPING_PRICE,
    TRY_TO_DOUBLE(REPLACE(SELLING_PRICE, ',', '')) AS SELLING_PRICE,
    OMS_order_status,
    SHIPPING_STATUS,
    FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID,
    AWB,
    PAYMENT_GATEWAY,
    Payment_Mode,
    COURIER,
    DISPATCH_DATE,
    DELIVERED_DATE,
    DELIVERED_STATUS,
    RETURN_FLAG,
    returned_quantity,
    returned_sales,
    cancelled_quantity,
    NEW_CUSTOMER_FLAG,
    acquisition_product,
    Days_in_Shipment,
    ACQUISITION_DATE,
    SKU_CODE,
    PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    PRODUCT_SUB_CATEGORY,
    WAREHOUSE,
    commonsku as commonsku,
    MRP * TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) as MRP,
    NULL as BRAND,
    'FLIPKART OR' as data_source
    
From daniel_klein_DB.MAPLEMONK.DK_S3_Flipkart_Sales_Fact_Items

Union all

Select 
    customer_id,
    SHOP_NAME,
    marketplace,
    CHANNEL,
    SOURCE,
    Final_UTM_Campaign,
    ORDER_ID,
    reference_code,
    PHONE,
    NAME,
    EMAIL,
    SHIPPING_LAST_UPDATE_DATE,
    SKU,
    PRODUCT_ID,
    PRODUCT_NAME,
    CURRENCY,
    CITY,
    STATE,
    ORDER_STATUS,
    Order_Date,
    TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) AS QUANTITY,
    TRY_TO_DOUBLE(REPLACE(GROSS_SALES_BEFORE_TAX, ',', '')) AS GROSS_SALES_BEFORE_TAX,
    DISCOUNT,
    TAX,
    SHIPPING_PRICE,
    TRY_TO_DOUBLE(REPLACE(SELLING_PRICE, ',', '')) AS SELLING_PRICE,
    OMS_order_status,
    SHIPPING_STATUS,
    FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID,
    AWB,
    PAYMENT_GATEWAY,
    Payment_Mode,
    COURIER,
    DISPATCH_DATE,
    DELIVERED_DATE,
    DELIVERED_STATUS,
    RETURN_FLAG,
    returned_quantity,
    returned_sales,
    cancelled_quantity,
    NEW_CUSTOMER_FLAG,
    acquisition_product,
    Days_in_Shipment,
    ACQUISITION_DATE,
    SKU_CODE,
    PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    PRODUCT_SUB_CATEGORY,
    WAREHOUSE,
    commonsku as commonsku,
    MRP * TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) as MRP,
    NULL as BRAND,
    'MYNTRA OR' as data_source
    
From daniel_klein_DB.MAPLEMONK.DK_S3_Myntra_Sales_Fact_Items

Union all

Select 
    null as customer_id,
    afi.SHOP_NAME,
    afi.SHOP_NAME as marketplace,
    afi.SHOP_NAME as CHANNEL,
    afi.SHOP_NAME as SOURCE,
    null as Final_UTM_Campaign,
    afi.ORDER_ID,
    afi.order_id as reference_code,
    null as PHONE,
    null as NAME,
    null as EMAIL,
    (UFI.shipping_last_update_date::datetime) as SHIPPING_LAST_UPDATE_DATE,
    afi.SKU,
    afi.PRODUCT_ID,
    afi.PRODUCT_NAME,
    'INR' asCURRENCY,
    afi.CITY,
    afi.STATE,
    afi.ORDER_STATUS,
    afi.Order_timestamp as order_date,
    TRY_TO_DOUBLE(REPLACE(afi.QUANTITY, ',', '')) AS QUANTITY,
    ifnull(TOTAL_SALES,0)-ifnull(afi.tax,0)+ifnull(DISCOUNT_BEFORE_TAX,0) as GROSS_SALES_BEFORE_TAX,
    afi.DISCOUNT,
    afi.TAX,
    afi.SHIPPING_PRICE,
    Cast(TOTAL_SALES as Float) as SELLING_PRICE,
    upper(UFI.order_status) as OMS_order_status,
    upper(UFI.shipping_status) as SHIPPING_STATUS,
    upper(coalesce(shipmap.final_shipping_status,UFI.shipping_status)) as FINAL_SHIPPING_STATUS,
    concat(afi.ORDER_ID,'-',afi.PRODUCT_ID) as SALEORDERITEMCODE,
    concat(afi.ORDER_ID,'-',afi.PRODUCT_ID) as SALES_ORDER_ITEM_ID,
    null as AWB,
    null as PAYMENT_GATEWAY,
    upper(UFI.payment_mode) as Payment_Mode,
    UFI.courier as COURIER,
    UFI.dispatch_date AS DISPATCH_DATE,
    (UFI.delivery_date) AS DELIVERED_DATE,
    case when lower(coalesce(shipmap.final_shipping_status,ufi.shipping_status)) = 'delivered' then 1 else 0 end AS DELIVERED_STATUS,
    afi.is_refund as return_flag,
    case when afi.is_refund = 1 then quantity::int end returned_quantity,
    case when afi.is_refund = 1 then total_sales end returned_sales,
    case when afi.is_refund = 0 and lower(afi.order_status) in ('cancelled') then quantity::int end cancelled_quantity,
    NULL as NEW_CUSTOMER_FLAG,
    NULL as ACQUISITION_PRODUCT,
    case when lower(coalesce(shipmap.final_shipping_status,UFI.shipping_status)) in ('delivered','delivered to origin') then datediff(day,date(afi.ORDER_TIMESTAMP),date((ufi.shipping_last_update_date::datetime))) 
		 when lower(coalesce( shipmap.final_shipping_status,UFI.shipping_status)) in ('in transit', 'shipment created') then datediff(day,date(afi.ORDER_TIMESTAMP), getdate())
                         end::int as Days_in_Shipment,
    NULL AS ACQUSITION_DATE,
    afi.SKU as SKU_CODE,
    UPPER(AFI.PRODUCT_NAME) PRODUCT_NAME_FINAL,
    afi.PRODUCT_CATEGORY,
    afi.PRODUCT_SUB_CATEGORY,
    null as warehouse,
    commonsku as commonsku,
    MRP * TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) as MRP,
    NULL as BRAND,
    'AMAZON FBA' as data_source
    
From daniel_klein_DB.MAPLEMONK.DANIEL_KLEIN_DB_amazon_fact_items afi
	left join (select * from
                        (
							select *
									,row_number()over(partition by reference_code, sku order by last_update_date desc) rw
							from  DANIEL_KLEIN_DB.MAPLEMONK.DANIEL_KLEIN_DB_EasyEcom_FACT_ITEMS
                        ) z
                        where z.rw = 1 and lower(marketplace) like any ('%amazon%')
              ) EEFI
        on AFI.Order_id = EEFI.reference_code and AFI.sku = EEFI.sku
	
	left join (select * from (select 
                    order_id
                    ,city
                    ,state
                    
                    ,product_id
                    ,shippingpackagecode
                    ,SHIPPINGPACKAGESTATUS
                    ,shipping_status
                    ,order_status
                    ,Courier
                    ,Dispatch_Date
                    ,Delivery_date
                    ,Return_flag
                    ,Return_quantity
                    ,cancelled_quantity
                    ,shipping_last_update_date
                    
                    ,awb
                    ,payment_method
                    ,MARKETPLACE_SKU
                    ,payment_mode
                    ,email
                    ,row_number() over (partition by order_id, product_id order by shipping_last_update_date desc) rw 
               from  DANIEL_KLEIN_DB.MAPLEMONK.DANIEL_KLEIN_DB_UNICOMMERCE_FACT_ITEMS where lower(marketplace) like any ('%amazon%')) 
               where rw=1
               ) UFI
	on AFI.order_id = UFI.order_id and AFI.sku = UFI.MARKETPLACE_SKU

    left join (
            select * 
                from 
                (
                    select upper(Shipping_status) shipping_status
                            ,upper(mapped_status) final_shipping_status
                            ,row_number() over (partition by lower(shipping_Status) order by 1) rw
                    from DANIEL_KLEIN_DB.MAPLEMONK.shipment_status_mapping
                )
                where rw = 1
            ) ShipMap
        on lower(coalesce(EEFI.shipping_status,UFI.shipping_status,afi.ORDER_STATUS)) = lower(ShipMap.shipping_status)

where afi.shop_name = 'AMAZON FBA' and not(afi.order_id like 'S0%')

Union all
Select 
    customer_id,
    SHOP_NAME,
    marketplace,
    CHANNEL,
    SOURCE,
    Final_UTM_Campaign,
    ORDER_ID,
    reference_code,
    PHONE,
    NAME,
    EMAIL,
    SHIPPING_LAST_UPDATE_DATE,
    SKU,
    PRODUCT_ID,
    PRODUCT_NAME,
    CURRENCY,
    CITY,
    STATE,
    ORDER_STATUS,
    Order_Date,
    TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) AS QUANTITY,
    Cast(GROSS_SALES_BEFORE_TAX as Float) as GROSS_SALES_BEFORE_TAX,
    DISCOUNT,
    TAX,
    SHIPPING_PRICE,
    Cast(SELLING_PRICE as Float) as SELLING_PRICE,
    OMS_order_status,
    SHIPPING_STATUS,
    FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID,
    AWB,
    PAYMENT_GATEWAY,
    Payment_Mode,
    COURIER,
    DISPATCH_DATE,
    DELIVERED_DATE,
    DELIVERED_STATUS,
    RETURN_FLAG,
    returned_quantity,
    returned_sales,
    cancelled_quantity,
    NEW_CUSTOMER_FLAG,
    acquisition_product,
    Days_in_Shipment,
    ACQUISITION_DATE,
    SKU_CODE,
    PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    PRODUCT_SUB_CATEGORY,
    WAREHOUSE,
    commonsku as commonsku,
    MRP * TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) as MRP,
    NULL as BRAND,
    marketplace as data_source
    
From daniel_klein_DB.MAPLEMONK.DK_S3_Consolidated_OR_Sales_Fact_Items

Union all

Select 
    customer_id,
    SHOP_NAME,
    marketplace,
    CHANNEL,
    SOURCE,
    Final_UTM_Campaign,
    ORDER_ID,
    reference_code,
    PHONE,
    NAME,
    EMAIL,
    SHIPPING_LAST_UPDATE_DATE,
    SKU,
    PRODUCT_ID,
    PRODUCT_NAME,
    CURRENCY,
    CITY,
    STATE,
    ORDER_STATUS,
    Order_Date,
    TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) AS QUANTITY,
    TRY_TO_DOUBLE(REPLACE(GROSS_SALES_BEFORE_TAX, ',', '')) AS GROSS_SALES_BEFORE_TAX,
    DISCOUNT,
    TAX,
    SHIPPING_PRICE,
    TRY_TO_DOUBLE(REPLACE(SELLING_PRICE, ',', '')) AS SELLING_PRICE,
    OMS_order_status,
    SHIPPING_STATUS,
    FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID,
    AWB,
    PAYMENT_GATEWAY,
    Payment_Mode,
    COURIER,
    DISPATCH_DATE,
    DELIVERED_DATE,
    DELIVERED_STATUS,
    RETURN_FLAG,
    returned_quantity,
    returned_sales,
    cancelled_quantity,
    NEW_CUSTOMER_FLAG,
    acquisition_product,
    Days_in_Shipment,
    ACQUISITION_DATE,
    SKU_CODE,
    PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    PRODUCT_SUB_CATEGORY,
    WAREHOUSE,
    commonsku as commonsku,
    MRP * TRY_TO_DOUBLE(REPLACE(QUANTITY, ',', '')) as MRP,
    NULL as BRAND,
    'KIOSK' as data_source
    
From daniel_klein_DB.MAPLEMONK.DK_S3_Kiosk_Sales_Fact_Items
   ;



create  or replace table  daniel_klein_DB.MAPLEMONK.Final_customerID as    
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
                    from  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated_intermediate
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
                    from  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated_intermediate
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


create or replace table  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated as
select 
    coalesce(m.maple_monk_id_phone, d.maple_monk_id) as customer_id_final, 
    min(order_date) over(partition by customer_id_final) as acquisition_date, 
    min(case when lower(order_status) not in ('cancelled') then order_date end) over(partition by customer_id_final) as first_complete_order_date,
    m.*,
    slab.discount_price_range,
    slab.price_range
    
from 
    (
    select
        c.maple_monk_id as maple_monk_id_phone,
        o.*   
    from  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated_intermediate o
    left join 
        (
        select * 
        from 
            (
            select 
                contact_num phone,
                maple_monk_id, 
                row_number() over (partition by contact_num order by maple_monk_id asc) magic 
            from  daniel_klein_DB.MAPLEMONK.Final_customerID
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
        from   daniel_klein_DB.MAPLEMONK.Final_customerID 
        where contact_num is null 
        )d
    on d.email = m.email
    left join (
        select reference_code
               ,CASE 
                WHEN SUM(IFNULL(selling_price, 0)) >= 0 AND SUM(IFNULL(selling_price, 0)) < 200 THEN '0 - 200'
                WHEN SUM(IFNULL(selling_price, 0)) >= 200 AND SUM(IFNULL(selling_price, 0)) < 400 THEN '200 - 400'
                WHEN SUM(IFNULL(selling_price, 0)) >= 400 AND SUM(IFNULL(selling_price, 0)) < 600 THEN '400 - 600'
                WHEN SUM(IFNULL(selling_price, 0)) >= 600 AND SUM(IFNULL(selling_price, 0)) < 800 THEN '600 - 800'
                WHEN SUM(IFNULL(selling_price, 0)) >= 800 AND SUM(IFNULL(selling_price, 0)) < 1000 THEN '800 - 1000'
                WHEN SUM(IFNULL(selling_price, 0)) >= 1000 AND SUM(IFNULL(selling_price, 0)) < 1200 THEN '1000 - 1200'
                WHEN SUM(IFNULL(selling_price, 0)) >= 1200 AND SUM(IFNULL(selling_price, 0)) < 1400 THEN '1200 - 1400'
                WHEN SUM(IFNULL(selling_price, 0)) >= 1400 AND SUM(IFNULL(selling_price, 0)) < 1600 THEN '1400 - 1600'
                WHEN SUM(IFNULL(selling_price, 0)) >= 1600 AND SUM(IFNULL(selling_price, 0)) < 1800 THEN '1600 - 1800'
                WHEN SUM(IFNULL(selling_price, 0)) >= 1800 AND SUM(IFNULL(selling_price, 0)) < 2000 THEN '1800 - 2000'
                ELSE '2000+' 
              END AS price_range
              ,CASE 
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 0 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 200 THEN '0 - 200'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 200 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 400 THEN '200 - 400'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 400 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 600 THEN '400 - 600'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 600 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 800 THEN '600 - 800'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 800 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 1000 THEN '800 - 1000'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 1000 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 1200 THEN '1000 - 1200'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 1200 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 1400 THEN '1200 - 1400'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 1400 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 1600 THEN '1400 - 1600'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 1600 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 1800 THEN '1600 - 1800'
                WHEN SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) >= 1800 
                     AND SUM(IFNULL(selling_price, 0) - IFNULL(discount, 0)) < 2000 THEN '1800 - 2000'
                ELSE '2000+' 
            END AS discount_price_range
            
        from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated_intermediate
        group by 1 
    )slab
    on m.reference_code = slab.reference_code
;


ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated drop COLUMN new_customer_flag ;
ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated ADD COLUMN new_customer_flag varchar(50);
ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated ADD COLUMN new_customer_flag_month varchar(50);

ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated drop COLUMN acquisition_product ;
ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated ADD COLUMN acquisition_product varchar(16777216);

ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated ADD COLUMN acquisition_channel varchar(16777216);
ALTER TABLE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated ADD COLUMN acquisition_marketplace varchar(16777216);

UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated AS A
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
        FROM  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated)AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final;


UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated

SET new_customer_flag =
                        CASE  
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) in ('cancelled') end) THEN 'Yet to make completed order'
     ELSE new_customer_flag 
   END;

   
UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated AS A  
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
                      FROM             daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated)AS B  
WHERE  A.order_id = B.order_id  
AND    A.customer_id_final = B.customer_id_final;

 

UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated
SET    new_customer_flag_month =
      CASE  
             WHEN new_customer_flag_month IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
             ELSE new_customer_flag_month 
       END;  

   
CREATE OR replace temporary TABLE  daniel_klein_DB.MAPLEMONK.temp_source_1 AS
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
    FROM  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated 
    ) res  
WHERE order_date=firstorderdate;


UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated  AS a  
SET a.acquisition_channel=b.channel
FROM    daniel_klein_DB.MAPLEMONK.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;

UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated  AS a  
SET a.acquisition_marketplace=b.marketplace 
FROM  daniel_klein_DB.MAPLEMONK.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;


CREATE OR replace temporary TABLE  daniel_klein_DB.MAPLEMONK.temp_product_1 AS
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
        FROM  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated 
        )res  
WHERE order_date=firstorderdate;

UPDATE  daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated AS A  
SET A.acquisition_product=B.product_name_final  
FROM    (
        SELECT *
        FROM    daniel_klein_DB.MAPLEMONK.temp_product_1 
        WHERE  rowid=1
        )B  
WHERE A.customer_id_final = B.customer_id_final;












CREATE table if not exists   daniel_klein_DB.MAPLEMONK.daniel_klein_DB_easyecom_returns_intermediate
(ORDER_ID NUMBER,INVOICE_ID NUMBER,SUBORDER_ID VARIANT,REFERENCE_CODE VARCHAR,CREDIT_NOTE_ID NUMBER,ORDER_DATE TIMESTAMP_NTZ,INVOICE_DATE TIMESTAMP_NTZ,RETURN_DATE TIMESTAMP_NTZ,MANIFEST_DATE TIMESTAMP_NTZ,IMPORT_DATE TIMESTAMP_NTZ,LAST_UPDATE_DATE TIMESTAMP_NTZ,COMPANY_PRODUCT_ID VARIANT,PRODUCTNAME VARCHAR,PRODUCT_ID VARIANT,SKU VARCHAR,MARKETPLACE VARCHAR,MARKETPLACE_ID NUMBER,REPLACEMENT_ORDER NUMBER,RETURN_REASON VARCHAR,RETURNED_QUANTITY FLOAT,RETURN_AMOUNT_WITHOUT_TAX FLOAT,RETURN_TAX FLOAT,RETURN_SHIPPING_CHARGE FLOAT,RETURN_MISC FLOAT,TOTAL_RETURN_AMOUNT FLOAT) ;

Create or replace table daniel_klein_DB.MAPLEMONK.daniel_klein_DB_easyecom_returns_fact_items as

select ifnull(FE.Source,'NA') Marketing_CHANNEL
    ,FR.*
from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_easyecom_returns_intermediate FR
left join (select distinct replace(reference_code,'#','') REFERENCE_CODE, Source from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated) FE
on FR.REFERENCE_CODE = FE.REFERENCE_CODE;



 CREATE table if not exists daniel_klein_DB.MAPLEMONK.daniel_klein_DB_UNICOMMERCE_RETURNS_INTERMEDIATE 
(
 MARKETPLACE	VARCHAR
,SOURCE	VARCHAR
,ORDER_ID	VARCHAR
,REFERENCE_CODE	VARCHAR
,PHONE	VARCHAR
,NAME	VARCHAR
,EMAIL	VARCHAR
,ORDER_DATE	TIMESTAMP_NTZ
,RETURN_DISPLAYCODE	VARCHAR
,RETURN_STATUS	VARCHAR
,INVENTORY_RECEIVED_DATE	TIMESTAMP_NTZ
,RETURN_COMPLETE_DATE	TIMESTAMP_NTZ
,RETURN_INVOICE_DISPLAY_CODE	VARCHAR
,RETURN_COURIER	VARCHAR
,RETURN_PROVIDER_SHIPPING_STATUS	VARCHAR
,RETURN_TRACKING_NUMBER	VARCHAR
,RETURN_TYPE	VARCHAR
,SALEORDERITEMCODE	VARCHAR
,ITEMSKU	VARCHAR
,ITEM_NAME	VARCHAR
,INVENTORY_TYPE	VARCHAR
);

create or replace table daniel_klein_DB.MAPLEMONK.daniel_klein_DB_unicommerce_returns_fact_items as

select ifnull(FE.channel,'NA') Marketing_CHANNEL
        ,FE.quantity RETURNED_QUANTITY
        ,FE.selling_price as TOTAL_RETURN_AMOUNT
        ,FE.tax as RETURN_TAX
        ,FE.selling_price - FE.tax as RETURN_AMOUNT_WITHOUT_TAX
        
    ,FR.*
from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_UNICOMMERCE_RETURNS_INTERMEDIATE FR
left join (select replace(reference_code,'#','') REFERENCE_CODE, SALEORDERITEMCODE, channel, Source, sum(quantity) quantity, sum(selling_price) Selling_price, sum(tax) tax from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_sales_consolidated 
group by 1,2,3,4) FE
on FR.REFERENCE_CODE = FE.REFERENCE_CODE and FR.saleOrderItemCode = FE.SALEORDERITEMCODE;

create or replace table daniel_klein_DB.MAPLEMONK.daniel_klein_DB_RETURNS_CONSOLIDATED as

select 
        upper(MARKETPLACE) Marketplace
        ,Return_Date
        ,upper(Marketing_CHANNEL) Marketing_channel
        ,sum(RETURNED_QUANTITY) TOTAL_RETURNED_QUANTITY
        ,sum(TOTAL_RETURN_AMOUNT) TOTAL_RETURN_AMOUNT
        ,sum(RETURN_TAX) TOTAL_RETURN_TAX
        ,sum(RETURN_AMOUNT_WITHOUT_TAX) TOTAL_RETURN_AMOUNT_EXCL_TAX
        from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_easyecom_returns_fact_items
        group by 1,2,3

union all

select 
        upper(MARKETPLACE) Marketplace
        ,RETURN_COMPLETE_DATE RETURN_DATE
        ,upper(Marketing_CHANNEL) Marketing_channel
        ,sum(RETURNED_QUANTITY) TOTAL_RETURNED_QUANTITY
        ,sum(TOTAL_RETURN_AMOUNT) TOTAL_RETURN_AMOUNT
        ,sum(RETURN_TAX) TOTAL_RETURN_TAX
        ,sum(RETURN_AMOUNT_WITHOUT_TAX) TOTAL_RETURN_AMOUNT_EXCL_TAX
        from daniel_klein_DB.MAPLEMONK.daniel_klein_DB_UNICOMMERCE_RETURNS_FACT_ITEMS
        group by 1,2,3
        order by 2 desc
        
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

                select * from DANIEL_KLEIN_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            