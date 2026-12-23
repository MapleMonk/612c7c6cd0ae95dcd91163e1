{% set post_hook_sql %}{% raw %}
CREATE table if not exists   JLT_DB.MAPLEMONK.JLT_DB_AMAZON_FACT_ITEMS
( Customer_id varchar,Shop_name varchar,Source varchar, order_id varchar, phone varchar, name varchar, email varchar, shipping_last_update_date varchar, sku varchar, product_id varchar, product_name varchar, currency varchar, city varchar, state varchar, order_status varchar, order_timestamp varchar, shipping_price float, quantity float, discount_before_tax float, tax float, total_Sales float, is_refund number(38,0), product_name_final varchar, product_category varchar, product_sub_category varchar,pincode varchar) ;


create table if not exists  JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS
( customer_id varchar, Shop_name varchar,marketplace varchar,Source varchar, order_id varchar, contact_num varchar, customer_name varchar, email varchar, shipping_last_update_date varchar, sku varchar, product_id varchar, productname varchar, currency varchar, city varchar, state varchar, order_status varchar, order_Date varchar, shipping_price float, suborder_quantity float, discount float, tax float, selling_price float, is_refund number(38,0), suborder_id variant, product_name_final varchar, product_category varchar, product_sub_category varchar, new_customer_flag varchar, shipping_status varchar, days_in_shipment varchar, awb varchar,Marketplace_LineItem_ID varchar, reference_code varchar,LAST_UPDATE_DATE date,PAYMENT_MODE varchar,COURIER varchar,MANIFEST_DATE date, DELIVERED_DATE date,mapped_product_name varchar,mapped_category varchar, mapped_sub_category varchar, warehouse_name varchar,pincode varchar,source_pincode varchar) ;



create table if not exists  JLT_DB.MAPLEMONK.JLT_DB_UNICOMMERCE_FACT_ITEMS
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

create table if not exists  JLT_DB.MAPLEMONK.JLT_DB_SHOPIFY_FACT_ITEMS(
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
                    
        
CREATE or replace TABLE JLT_DB.MAPLEMONK.shipment_status_mapping
                    (SHIPPING_STATUS VARCHAR(16777216),Mapped_Status VARCHAR(16777216));
                    
Insert into  JLT_DB.MAPLEMONK.shipment_status_mapping  values ('DELIVERED','Delivered')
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


create or replace table JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated_intermediate as 
    
select b.customer_id
    ,upper(b.SHOP_NAME) SHOP_NAME
    ,upper(b.shop_name) as marketplace
    ,Upper(b.FINAL_UTM_CHANNEL) AS CHANNEL
	,Upper(b.FINAL_UTM_SOURCE) AS SOURCE
    ,b.ORDER_ID
    ,order_name reference_code
    ,b.PHONE
    ,b.NAME
    ,b.EMAIL
    ,coalesce(b.shipping_status_update_date,c.shipping_last_update_date::datetime, d.shipping_last_update_date::datetime) AS SHIPPING_LAST_UPDATE_DATE
    ,b.SKU
    ,b.PRODUCT_ID::varchar AS PRODUCT_ID                                   
    ,Upper(b.PRODUCT_NAME) PRODUCT_NAME
    ,b.CURRENCY
    ,Upper(b.CITY) As CITY
    ,Upper(b.STATE) AS State
    ,Upper(b.ORDER_STATUS) ORDER_STATUS
    ,b.ORDER_TIMESTAMP::date AS Order_Date
    ,b.ORDER_TIMESTAMP 
    ,b.QUANTITY
	,b.GROSS_SALES_BEFORE_TAX AS GROSS_SALES_BEFORE_TAX
    ,b.DISCOUNT AS DISCOUNT
    ,c.TAX
	,b.SHIPPING_PRICE
    ,b.TOTAL_SALES AS SELLING_PRICE
	
	,UPPER(coalesce(c.order_status,d.order_status)) as OMS_order_status
	,UPPER(coalesce(b.shipping_status, c.shipping_status,d.shipping_status)) AS SHIPPING_STATUS
	,upper(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) FINAL_SHIPPING_STATUS

    ,b.LINE_ITEM_ID::varchar as SALEORDERITEMCODE
    ,d.sales_order_item_id::varchar as SALES_ORDER_ITEM_ID                
	
	,coalesce(b.awb,c.awb,d.awb)::varchar AWB                              
	
	,upper(replace(parse_json(GATEWAY)[0],'"','')) PAYMENT_GATEWAY
	,upper(coalesce(c.payment_mode,d.payment_mode)) Payment_Mode
	
	,Upper(coalesce(c.Courier,d.courier,b.courier)) AS COURIER

	,coalesce(b.Shipping_created_at,c.manifest_date,d.dispatch_date) AS DISPATCH_DATE
	
	,coalesce(c.delivered_date,d.delivered_date,case when b.shipping_status like 'delivered' then b.shipping_status_update_date end) AS DELIVERED_DATE

    ,case when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) = 'delivered' then 1 else 0 end AS DELIVERED_STATUS
    
	,coalesce(case when b.IS_REFUND=1 and lower(b.order_status) not in ('cancelled') then 1 end,c.IS_REFUND, d.return_flag) AS RETURN_FLAG
	
    ,case when RETURN_FLAG = 1 and lower(b.order_status) not in ('cancelled') then ifnull(refund_quantity,0) end returned_quantity
	,case when RETURN_FLAG = 1 and lower(b.order_status) not in ('cancelled') then ifnull(refund_value,0) end returned_sales
	
    ,case when lower(b.order_status) in ('cancelled') then quantity::int end cancelled_quantity
	
    ,b.shopify_new_customer_flag as NEW_CUSTOMER_FLAG
    ,Upper(b.shopify_acquisition_product) as acquisition_product
	
	,case	when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) in ('delivered','delivered to origin') then datediff(day,date(b.ORDER_TIMESTAMP),date(coalesce(b.shipping_status_update_date,c.shipping_last_update_date::datetime, d.shipping_last_update_date::datetime))) 
			when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) in ('in transit', 'shipment created') then datediff(day,date(b.ORDER_TIMESTAMP), getdate())
                         end::int as Days_in_Shipment
	
    ,b.shopify_acquisition_date AS ACQUSITION_DATE
    ,b.SKU_CODE as commonsku
    ,UPPER(b.PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL
    ,UPPER(b.PRODUCT_CATEGORY) PRODUCT_CATEGORY
    ,upper(b.PRODUCT_SUB_CATEGORY) PRODUCT_SUB_CATEGORY
    ,upper(c.warehouse_name) WAREHOUSE
    ,coalesce(b.pincode,d.pincode,c.pincode)::varchar as pincode           
    ,coalesce(c.source_pincode,null) as source_pincode
	,b.mrp
    ,b.product_image_url
    ,b.color
    ,b.size
    ,b.cogs
from  JLT_DB.MAPLEMONK.JLT_DB_SHOPIFY_FACT_ITEMS b

left join (select * from
                        (
							select *
									,row_number()over(partition by reference_code,Marketplace_LineItem_ID order by last_update_date desc) rw
							from  JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS
                        ) z
                        where z.rw = 1 and lower(marketplace) like any ('%shopify%')
              ) c 
        on replace(b.order_name,'#','') = c.reference_code and b.LINE_ITEM_ID=c.Marketplace_LineItem_ID

left join (select * from (select 
                    order_id
                    ,city
                    ,state 
                    ,pincode
                    ,saleorderitemcode
                    ,sales_order_item_id
                    ,shippingpackagecode
                    ,SHIPPINGPACKAGESTATUS
                    ,shipping_status
                    ,order_status
                    ,Courier
                    ,Dispatch_Date
                    ,Delivered_date
                    ,Return_flag
                    ,Return_quantity
                    ,cancelled_quantity
                    ,shipping_last_update_date
                    ,days_in_shipment
                    ,awb
                    ,payment_method
                    ,PAYMENT_MODE
                    ,email
                    ,row_number() over (partition by order_id, split_part(saleorderitemcode,'-',0) order by shipping_last_update_date desc) rw 
               from  JLT_DB.MAPLEMONK.JLT_DB_UNICOMMERCE_FACT_ITEMS where lower(marketplace) like any ('%shopify%')) 
               where rw=1
               ) d
    on  b.order_id=d.order_id and b.line_item_id=split_part(d.saleorderitemcode,'-',0)

left join (
    select * 
        from 
        (
            select upper(Shipping_status) shipping_status
                    ,upper(mapped_status) final_shipping_status
                    ,row_number() over (partition by lower(shipping_Status) order by 1) rw
            from JLT_DB.MAPLEMONK.shipment_status_mapping
        )
        where rw = 1
    ) ShipMap
on lower(coalesce(b.shipping_status,c.shipping_status,d.shipping_status,b.ORDER_STATUS)) = lower(ShipMap.shipping_status)

union all

select 
     Null as customer_id
    ,upper(afi.SHOP_NAME) Shop_name
    ,'AMAZON' as marketplace
    ,'AMAZON' AS CHANNEL
    ,'AMAZON' AS SOURCE
    ,afi.ORDER_ID
    ,afi.ORDER_ID reference_code
    ,Null as PHONE
    ,NAME
    ,coalesce(EEFI.EMAIL,AFI.EMAIL) AS EMAIL
    ,EEFI.shipping_last_update_date::datetime AS SHIPPING_LAST_UPDATE_DATE
    ,afi.SKU
    ,afi.PRODUCT_ID::varchar AS PRODUCT_ID                                 
    ,afi.PRODUCT_NAME
    ,afi.CURRENCY
    ,Upper(afi.CITY) CITY
    ,UPPER(afi.STATE) AS State
    ,UPPER(afi.ORDER_STATUS) Order_Status
    ,afi.ORDER_TIMESTAMP::date AS Order_Date
    ,afi.ORDER_TIMESTAMP
    ,afi.QUANTITY
    ,ifnull(TOTAL_SALES,0)-ifnull(afi.tax,0)+ifnull(DISCOUNT_BEFORE_TAX,0) AS GROSS_SALES_BEFORE_TAX
    ,DISCOUNT_BEFORE_TAX AS DISCOUNT
    ,eefi.TAX
    ,afi.SHIPPING_PRICE
    ,TOTAL_SALES AS SELLING_PRICE
    ,upper(EEFI.order_status) as OMS_order_status
    ,upper(EEFI.shipping_status) AS SHIPPING_STATUS
    ,upper(coalesce(shipmap.final_shipping_status,EEFI.shipping_status)) FINAL_SHIPPING_STATUS
    ,concat(afi.ORDER_ID,'-',afi.PRODUCT_ID)::varchar as SALEORDERITEMCODE
    ,concat(afi.ORDER_ID,'-',afi.PRODUCT_ID)::varchar as SALES_ORDER_ITEM_ID
    ,EEFI.awb::varchar AWB                                                
    ,NULL Payment_Gateway
    ,upper(EEFI.payment_mode) Payment_Mode
    ,Upper(EEFI.Courier) AS COURIER
    ,EEFI.manifest_date AS DISPATCH_DATE
    ,EEFI.delivered_date AS DELIVERED_DATE
    ,case when lower(coalesce(shipmap.final_shipping_status, eefi.shipping_status)) = 'delivered' then 1 else 0 end AS DELIVERED_STATUS
    ,afi.IS_REFUND AS RETURN_FLAG
    ,case when afi.is_refund = 1 then quantity::int end returned_quantity
    ,case when afi.is_refund = 1 then total_sales end returned_sales
    ,case when afi.is_refund = 0 and lower(afi.order_status) in ('cancelled') then quantity::int end cancelled_quantity
    ,NULL as NEW_CUSTOMER_FLAG
    ,NULL as ACQUISITION_PRODUCT
    ,case	when lower(coalesce(shipmap.final_shipping_status,EEFI.shipping_status)) in ('delivered','delivered to origin') then datediff(day,date(afi.ORDER_TIMESTAMP),date(eefi.shipping_last_update_date::datetime)) 
			when lower(coalesce( shipmap.final_shipping_status,EEFI.shipping_status)) in ('in transit', 'shipment created') then datediff(day,date(afi.ORDER_TIMESTAMP), getdate())
                         end::int as Days_in_Shipment
    ,NULL AS ACQUSITION_DATE
    ,null as commonsku
    ,UPPER(AFI.PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL
    ,UPPER(AFI.PRODUCT_CATEGORY) PRODUCT_CATEGORY
    ,upper(AFI.PRODUCT_SUB_CATEGORY) PRODUCT_SUB_CATEGORY
    ,upper(EEFI.warehouse_name) WAREHOUSE
    ,coalesce(AFI.pincode,EEFI.pincode)::varchar as pincode                
    ,coalesce(EEFI.source_pincode,null) as source_pincode
    ,null as mrp
    ,null as product_image_url
    ,null as color
    ,null as size
    ,null as cogs
from  JLT_DB.MAPLEMONK.JLT_DB_AMAZON_FACT_ITEMS AFI
	
	left join (select * from
                        (
							select *
									,row_number()over(partition by reference_code, sku order by last_update_date desc) rw
							from  JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS
                        ) z
                        where z.rw = 1 and lower(marketplace) like any ('%amazon%')
              ) EEFI
        on AFI.Order_id = EEFI.reference_code and AFI.sku = EEFI.sku

    left join (
            select * 
                from 
                (
                    select upper(Shipping_status) shipping_status
                            ,upper(mapped_status) final_shipping_status
                            ,row_number() over (partition by lower(shipping_Status) order by 1) rw
                    from JLT_DB.MAPLEMONK.shipment_status_mapping
                )
                where rw = 1
            ) ShipMap
        on lower(coalesce(EEFI.shipping_status,afi.ORDER_STATUS)) = lower(ShipMap.shipping_status)

union all 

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
    ,ORDER_DATE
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
    ,b.commonsku
    ,upper(mapped_product_name)::VARCHAR(16777216) as PRODUCT_NAME_FINAL
    ,upper(mapped_category)::VARCHAR(16777216) as PRODUCT_CATEGORY
    ,upper(mapped_sub_category) as PRODUCT_SUB_CATEGORY
    ,upper(WAREHOUSE_NAME) WAREHOUSE
    ,pincode::varchar AS pincode                                         
    ,coalesce(b.source_pincode,null) as source_pincode
    ,b.mrp
    ,b.product_image_url
    ,b.color
    ,b.size
    ,b.cogs
from  JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS b
left join (
            select * 
                from 
                (
                    select upper(Shipping_status) shipping_status
                            ,upper(mapped_status) final_shipping_status
                            ,row_number() over (partition by lower(shipping_Status) order by 1) rw
                    from JLT_DB.MAPLEMONK.shipment_status_mapping
                )
                where rw = 1
            ) ShipMap
        on lower(coalesce(b.shipping_status,b.order_status)) = lower(ShipMap.shipping_status)
where lower(marketplace) not like ('%amazon%')
      and lower(marketplace) not like ('%flipkart%')
      and lower(marketplace) not like ('%shopify%')
      and lower(marketplace) not like ('%myntra%')

union all

SELECT

    CAST(NULL AS string) AS customer_id,
    'AMAZON VC' AS Shop_name,
    'AMAZON VC' marketplace,
    'AMAZON VC' CHANNEL,
    SOURCE::VARCHAR(16777216) as SOURCE,
    ORDER_ID::VARCHAR(16777216) ORDER_ID,
    reference_code::VARCHAR(16777216) as reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    NULL AS SHIPPING_LAST_UPDATE_DATE,
    Null AS SKU,
    asin::varchar AS PRODUCT_ID,                                           
    NULL AS PRODUCT_NAME,
    NULL AS CURRENCY,
    NULL AS CITY,
    NULL AS State,
    NULL AS Order_Status,
    CAST(startTime AS DATE) AS Order_Date_1,
    CAST(startTime AS DATE) AS Order_Time,
    ORDERED_UNITS::INT AS QUANTITY,                                       
    IFNULL(ORDERED_REVENUE::FLOAT,0) AS GROSS_SALES_BEFORE_TAX,            
    null AS DISCOUNT,
    NULL AS TAX,
    NULL AS SHIPPING_PRICE,
    IFNULL(ORDERED_REVENUE::FLOAT,0) AS SELLING_PRICE,                  
    NULL AS OMS_order_status,
    NULL AS SHIPPING_STATUS,
    NULL AS FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE::VARCHAR(16777216) as SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID::VARCHAR(16777216) SALES_ORDER_ITEM_ID,
    NULL AS AWB,
    NULL AS Payment_Gateway,
    NULL AS Payment_Mode,
    NULL AS COURIER,
    NULL AS DISPATCH_DATE,
    CAST(endTime AS DATE) AS DELIVERED_DATE,
    NULL AS DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    customerreturns::INT AS returned_quantity,                            
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS Days_in_Shipment,
    NULL AS ACQUISITION_DATE,
    null AS commonsku,
    mapped_product_name::VARCHAR(16777216) as product_name_final,
    mapped_category::VARCHAR(16777216) as product_category,
    NULL AS PRODUCT_SUB_CATEGORY,
    'AMAZON VC' AS WAREHOUSE,
    NULL AS pincode,
    NULL AS source_pincode,
    sku_mrp,
    NULL AS product_image_url,
    color,
    size,
    cost
  FROM JLT_DB.MAPLEMONK.JLT_DB_AMAZON_VENDOR_PARTNER_SALES

  UNION ALL 

SELECT
    NULL::VARCHAR AS customer_id,
    UPPER(fi.Shop_name) AS Shop_name,
    'FLIPKART' AS marketplace,
    'FLIPKART' AS CHANNEL,
    'FLIPKART' AS SOURCE,
    fi.ORDER_ID::VARCHAR AS ORDER_ID,                                      
    fi.ORDER_ID::VARCHAR AS reference_code,                                
    NULL::VARCHAR AS PHONE,
    fi.NAME,
    COALESCE(UFI.EMAIL, fi.EMAIL) AS EMAIL,
    TRY_TO_TIMESTAMP(UFI.shipping_last_update_date::VARCHAR) AS SHIPPING_LAST_UPDATE_DATE,
    fi.SKU,
    fi.PRODUCT_ID::VARCHAR AS PRODUCT_ID,
    fi.PRODUCT_NAME,
    NULL::VARCHAR AS CURRENCY,
    NULL::VARCHAR AS CITY,
    UPPER(fi.STATE) AS State,
    UPPER(fi.order_item_status) AS Order_Status,
    fi.ORDER_date::DATE AS Order_Date,
    fi.ORDER_date::TIMESTAMP AS Order_Time,
    
    fi.QUANTITY,
    (fi.line_item_sales - fi.tax) AS GROSS_SALES_BEFORE_TAX,
    
    fi.DISCOUNT AS DISCOUNT,
    fi.TAX,
    fi.SHIPPING_PRICE,
    fi.line_item_sales AS SELLING_PRICE,
    UPPER(UFI.order_status) AS OMS_order_status,
    UPPER(UFI.shipping_status) AS SHIPPING_STATUS,
    UPPER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) AS FINAL_SHIPPING_STATUS,
    fi.line_item_id::VARCHAR AS SALEORDERITEMCODE,                         
    fi.line_item_id::VARCHAR AS SALES_ORDER_ITEM_ID,                     
    UFI.awb::VARCHAR AS AWB,                                               
    NULL::VARCHAR AS Payment_Gateway,
    UPPER(COALESCE(fi.payment_mode, UFI.payment_mode)) AS Payment_Mode,
    UPPER(COALESCE(fi.courier, UFI.courier)) AS COURIER,
    COALESCE(
        TO_DATE(TRY_TO_TIMESTAMP(fi.dispatch_date::VARCHAR)),
        TO_DATE(TRY_TO_TIMESTAMP(UFI.dispatch_date::VARCHAR))
    ) AS DISPATCH_DATE,
    COALESCE(fi.delivery_date::TIMESTAMP,
             TRY_TO_TIMESTAMP(UFI.delivered_date::VARCHAR)) AS DELIVERED_DATE,
    CASE
        WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) = 'delivered' THEN 1
        ELSE 0
    END AS DELIVERED_STATUS,
    fi.IS_REFUND AS RETURN_FLAG,
    CASE WHEN fi.is_refund = 1 THEN fi.quantity::INT END AS returned_quantity,
    CASE WHEN fi.is_refund = 1 THEN fi.line_item_sales END AS returned_sales,
    CASE WHEN fi.is_refund = 0 AND LOWER(fi.order_item_status) = 'cancelled'
         THEN fi.quantity::INT END AS cancelled_quantity,
    NULL::VARCHAR AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR AS ACQUISITION_PRODUCT,
    CASE
        WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) IN ('delivered', 'delivered to origin')
            THEN DATEDIFF(day, fi.ORDER_date::DATE, CURRENT_DATE())
        WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) IN ('in transit', 'shipment created')
            THEN DATEDIFF(day, fi.ORDER_date::DATE, CURRENT_DATE())
    END AS Days_in_Shipment,
    NULL::DATE AS ACQUISITION_D,
    fi.commonsku,
    UPPER(fi.SKU_Map_Product_Name) AS PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    NULL::VARCHAR AS PRODUCT_SUB_CATEGORY,
    
    UPPER(UFI.warehouse_name) AS WAREHOUSE,
    COALESCE(fi.pincode, UFI.pincode)::VARCHAR AS pincode,                 
    NULL::VARCHAR AS source_pincode,
    fi.mrp,
    fi.product_image_url,
    fi.color,
    fi.size,
    fi.cogs

FROM JLT_DB.MAPLEMONK.JLT_flipkart_fact_items fi

LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY reference_code, SKU
                                  ORDER BY last_update_date DESC NULLS LAST) AS rw
        FROM JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS
    ) z
    WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%flipkart%'
) EEFI
    ON fi.Order_id = EEFI.reference_code AND fi.SKU = EEFI.sku

LEFT JOIN (
    SELECT *
    FROM JLT_DB.MAPLEMONK.JLT_DB_UNICOMMERCE_FACT_ITEMS
    WHERE LOWER(marketplace) LIKE '%flipkart%'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id, product_id
                               ORDER BY shipping_last_update_date DESC NULLS LAST) = 1
) UFI
    ON fi.order_id::VARCHAR = UFI.order_id::VARCHAR
   AND fi.product_id::VARCHAR = UFI.PRODUCT_ID::VARCHAR


LEFT JOIN (
    SELECT *
    FROM (
        SELECT
            UPPER(Shipping_status) AS shipping_status,
            UPPER(mapped_status) AS final_shipping_status,
            ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
        FROM JLT_DB.MAPLEMONK.shipment_status_mapping
    ) sm
    WHERE sm.rw = 1
) ShipMap
    ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, fi.ORDER_item_STATUS)) = LOWER(ShipMap.shipping_status)

UNION ALL


SELECT 
    NULL AS customer_id,
    'ZEPTO' AS shop_name,
    'ZEPTO' AS marektplace,
    'ZEPTO' AS CHANNEL,
    'ZEPTO' AS SOURCE,
    order_item::VARCHAR AS ORDER_ID,                                      
    NULL AS reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    NULL AS SHIPPING_LAST_UPDATE_DATE,
    sku_number AS SKU,
    sku_number AS PRODUCT_ID,
    Product_name AS PRODUCT_NAME,
    NULL AS CURRENCY,
    CITY AS city_raw,
    NULL AS State_raw,
    'DELIVERED' AS order_status,
    CAST(Order_Date AS DATE) AS Order_Date,
    NULL AS Order_Time,
    quantity AS QUANTITY,
    Gross_Selling_Value AS gross_sales_before_tax,
    NULL AS DISCOUNT,
    NULL AS TAX,
    NULL AS SHIPPING_PRICE,
    selling_price AS SELLING_PRICE,
    NULL AS OMS_ORDER_STATUS,
    NULL AS SHIPPING_STATUS,
    NULL AS FINAL_SHIPPING_STATUS,
    NULL AS SALEORDERITEMCODE,
    NULL AS SALES_ORDER_ITEM_ID,
    NULL AS AWB,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS COURIER,
    NULL AS DISPATCH_DATE,
    CAST(Order_Date AS DATE) AS delivered_date,
    NULL AS DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    NULL AS commonsku,
    Product_name AS PRODUCT_NAME_FINAL,
    product_category AS PRODUCT_CATEGORY,
    sub_category AS PRODUCT_SUB_CATEGORY,
    concat(upper(city),'-ZEPTO') AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    null as sku_mrp,
    null as product_image_url,
    null as color,
    null as size,
    null as cost

FROM JLT_DB.MAPLEMONK.JLT_zepto_fact_items

UNION ALL

SELECT 
    NULL AS customer_id,
    'MYNTRA PPMP' AS shop_name,
    'MYNTRA PPMP' AS marektplace,
    'MYNTRA PPMP' AS CHANNEL,
    'MYNTRA PPMP' AS SOURCE,
    m.order_id::VARCHAR AS ORDER_ID,                                       
    m.order_id::VARCHAR AS reference_code,                                 
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    NULL AS SHIPPING_LAST_UPDATE_DATE,
    SELLER_SKU_CODE AS SKU,
    style_id::VARCHAR AS PRODUCT_ID,                                       
    Product_name AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    m.CITY AS city_raw,
    m.state AS State_raw,
    m.order_status,
    CAST(m.CREATED_DATE AS DATE) AS Order_Date,
    CREATED_DATE AS Order_Time,
    m.quantity AS QUANTITY,
    m.Selling_price AS gross_sales_before_tax,
    m.DISCOUNT,
    eefi.tax AS TAX,
    m.shipping_charge AS SHIPPING_PRICE,
    m.selling_price AS SELLING_PRICE,
    eefi.order_status AS OMS_ORDER_STATUS,
    eefi.shipping_status AS SHIPPING_STATUS,
    eefi.shipping_status AS FINAL_SHIPPING_STATUS,
    m.order_line_id::VARCHAR AS SALEORDERITEMCODE,                         
    m.order_line_id::VARCHAR AS SALES_ORDER_ITEM_ID,                       
    m.ORDER_TRACKING_NUMBER::VARCHAR AS AWB,                               
    null AS payment_gateway,
    eefi.payment_mode AS payment_mode,
    upper(m.courier_code) AS COURIER,
    SHIPPED_DATE AS DISPATCH_DATE,
    CAST(m.DELIVERED_DATE AS DATE) AS delivered_date,
    case when (lower(coalesce(m.order_status,eefi.shipping_status)) = 'delivered' or lower(coalesce(m.order_status,eefi.shipping_status)) = 'completed') then 1 else 0 end AS DELIVERED_STATUS,
    eefi.is_Refund AS RETURN_FLAG,
    case when is_refund = 1 then quantity end AS returned_quantity,
    case when RETURN_FLAG = 1 and lower(eefi.order_status) not in ('cancelled') then ifnull(is_refund,0) end AS returned_sales,
    case when is_refund = 0 and (lower(eefi.order_status) in ('cancelled') or lower(eefi.order_status) in ('cancelled')) then quantity end AS cancelled_quantity,
    NULL AS NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    m.commonsku,
    m.PRODUCT_NAME_FINAL,
    m.category AS PRODUCT_CATEGORY,
    null AS PRODUCT_SUB_CATEGORY,
    coalesce(cast(m.warehouse_id as string),eefi.warehouse_name) AS warehouse,
    ZIPCODE::VARCHAR AS pincode,                                           
    NULL AS source_pincode,
    null as sku_mrp,
    null as product_image_url,
    null as color,
    null as size,
    null as cost

FROM JLT_DB.MAPLEMONK.JLT_DB_MYNTRA_ORDERS_FACT_ITEMS m

LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY reference_code, marketplace_lineitem_id
                                  ORDER BY last_update_date DESC NULLS LAST) AS rw
        FROM JLT_DB.MAPLEMONK.JLT_DB_EasyEcom_FACT_ITEMS
    ) z
    WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%myntra%'
) EEFI
    ON eefi.reference_code = m.order_id AND replace(eefi.marketplace_lineitem_id,'"','') =  m.ordeR_line_id
;

create  or replace table  JLT_DB.MAPLEMONK.Final_customerID as    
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
                    from  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated_intermediate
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
                    from  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated_intermediate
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


create or replace table  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated as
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
    from  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated_intermediate o
    left join 
        (
        select * 
        from 
            (
            select 
                contact_num phone,
                maple_monk_id, 
                row_number() over (partition by contact_num order by maple_monk_id asc) magic 
            from  JLT_DB.MAPLEMONK.Final_customerID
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
        from   JLT_DB.MAPLEMONK.Final_customerID 
        where contact_num is null 
        )d
    on d.email = m.email;


ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated drop COLUMN new_customer_flag ;
ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated ADD COLUMN new_customer_flag varchar(50);
ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated ADD COLUMN new_customer_flag_month varchar(50);

ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated drop COLUMN acquisition_product ;
ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated ADD COLUMN acquisition_product varchar(16777216);

ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated ADD COLUMN acquisition_channel varchar(16777216);
ALTER TABLE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated ADD COLUMN acquisition_marketplace varchar(16777216);

UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated AS A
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
        FROM  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated)AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final;


UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated

SET new_customer_flag =
                        CASE  
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) in ('cancelled') end) THEN 'Yet to make completed order'
     ELSE new_customer_flag 
   END;

   
UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated AS A  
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
                      FROM             JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated)AS B  
WHERE  A.order_id = B.order_id  
AND    A.customer_id_final = B.customer_id_final;

 

UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated
SET    new_customer_flag_month =
      CASE  
             WHEN new_customer_flag_month IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
             ELSE new_customer_flag_month 
       END;  

   
CREATE OR replace temporary TABLE  JLT_DB.MAPLEMONK.temp_source_1 AS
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
    FROM  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated 
    ) res  
WHERE order_date=firstorderdate;



UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated  AS a  
SET a.acquisition_channel=b.channel
FROM    JLT_DB.MAPLEMONK.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;

UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated  AS a  
SET a.acquisition_marketplace=b.marketplace 
FROM  JLT_DB.MAPLEMONK.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;

UPDATE JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated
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


CREATE OR replace temporary TABLE  JLT_DB.MAPLEMONK.temp_product_1 AS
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
        FROM  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated 
        )res  
WHERE order_date=firstorderdate;

UPDATE  JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated AS A  
SET A.acquisition_product=B.product_name_final  
FROM    (
        SELECT *
        FROM    JLT_DB.MAPLEMONK.temp_product_1 
        WHERE  rowid=1
        )B  
WHERE A.customer_id_final = B.customer_id_final;

CREATE table if not exists   JLT_DB.MAPLEMONK.JLT_DB_easyecom_returns_intermediate
(ORDER_ID NUMBER,INVOICE_ID NUMBER,SUBORDER_ID VARIANT,REFERENCE_CODE VARCHAR,CREDIT_NOTE_ID NUMBER,ORDER_DATE TIMESTAMP_NTZ,INVOICE_DATE TIMESTAMP_NTZ,RETURN_DATE TIMESTAMP_NTZ,MANIFEST_DATE TIMESTAMP_NTZ,IMPORT_DATE TIMESTAMP_NTZ,LAST_UPDATE_DATE TIMESTAMP_NTZ,COMPANY_PRODUCT_ID VARIANT,PRODUCTNAME VARCHAR,PRODUCT_ID VARIANT,SKU VARCHAR,MARKETPLACE VARCHAR,MARKETPLACE_ID NUMBER,REPLACEMENT_ORDER NUMBER,RETURN_REASON VARCHAR,RETURNED_QUANTITY FLOAT,RETURN_AMOUNT_WITHOUT_TAX FLOAT,RETURN_TAX FLOAT,RETURN_SHIPPING_CHARGE FLOAT,RETURN_MISC FLOAT,TOTAL_RETURN_AMOUNT FLOAT) ;

Create or replace table JLT_DB.MAPLEMONK.JLT_DB_easyecom_returns_fact_items as

select ifnull(FE.Source,'NA') Marketing_CHANNEL
    ,FR.*
from JLT_DB.MAPLEMONK.JLT_DB_easyecom_returns_intermediate FR
left join (select distinct replace(reference_code,'#','') REFERENCE_CODE, Source from JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated) FE
on FR.REFERENCE_CODE = FE.REFERENCE_CODE;


CREATE table if not exists JLT_DB.MAPLEMONK.JLT_DB_UNICOMMERCE_RETURNS_INTERMEDIATE 
(
 MARKETPLACE    VARCHAR
,SOURCE VARCHAR
,ORDER_ID   VARCHAR
,REFERENCE_CODE VARCHAR
,PHONE  VARCHAR
,NAME   VARCHAR
,EMAIL  VARCHAR
,ORDER_DATE TIMESTAMP_NTZ
,RETURN_DISPLAYCODE VARCHAR
,RETURN_STATUS  VARCHAR
,INVENTORY_RECEIVED_DATE    TIMESTAMP_NTZ
,RETURN_COMPLETE_DATE   TIMESTAMP_NTZ
,RETURN_INVOICE_DISPLAY_CODE    VARCHAR
,RETURN_COURIER VARCHAR
,RETURN_PROVIDER_SHIPPING_STATUS    VARCHAR
,RETURN_TRACKING_NUMBER VARCHAR
,RETURN_TYPE    VARCHAR
,SALEORDERITEMCODE  VARCHAR
,ITEMSKU    VARCHAR
,ITEM_NAME  VARCHAR
,INVENTORY_TYPE VARCHAR
);

create or replace table JLT_DB.MAPLEMONK.JLT_DB_unicommerce_returns_fact_items as

select ifnull(FE.channel,'NA') Marketing_CHANNEL
        ,FE.quantity RETURNED_QUANTITY
        ,FE.selling_price as TOTAL_RETURN_AMOUNT
        ,FE.tax as RETURN_TAX
        ,FE.selling_price - FE.tax as RETURN_AMOUNT_WITHOUT_TAX
        
    ,FR.*
from JLT_DB.MAPLEMONK.JLT_DB_UNICOMMERCE_RETURNS_INTERMEDIATE FR
left join (select replace(reference_code,'#','') REFERENCE_CODE, SALEORDERITEMCODE, channel, Source, sum(quantity) quantity, sum(selling_price) Selling_price, sum(tax) tax from JLT_DB.MAPLEMONK.JLT_DB_sales_consolidated 
group by 1,2,3,4) FE
on FR.REFERENCE_CODE = FE.REFERENCE_CODE and FR.saleOrderItemCode = FE.SALEORDERITEMCODE;


create or replace table JLT_DB.MAPLEMONK.JLT_DB_RETURNS_CONSOLIDATED as

select 
        upper(MARKETPLACE) Marketplace
        ,Return_Date
        ,upper(Marketing_CHANNEL) Marketing_channel
        ,sum(RETURNED_QUANTITY) TOTAL_RETURNED_QUANTITY
        ,sum(TOTAL_CREDIT_NOTE_AMOUNT) TOTAL_RETURN_AMOUNT
        ,NULL as TOTAL_RETURN_TAX
        ,NULL as TOTAL_RETURN_AMOUNT_EXCL_TAX
         
        from JLT_DB.MAPLEMONK.JLT_DB_easyecom_returns_fact_items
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
        from JLT_DB.MAPLEMONK.JLT_DB_UNICOMMERCE_RETURNS_FACT_ITEMS
        group by 1,2,3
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

                select * from JLT_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            