{% set post_hook_sql %}{% raw %}
CREATE or replace TABLE philips_db.maplemonk.shipment_status_mapping (
      SHIPPING_STATUS string(16777216),
      Mapped_Status string(16777216)
);

Insert INTO  philips_db.maplemonk.shipment_status_mapping  values ('DELIVERED','Delivered'),('CANCELLED','Cancelled'),('DELIVERED TO ORIGIN','Returned'),('SHIPMENT CREATED','Shipment Created'),('RETURNED','Returned'),('IN TRANSIT','In Transit'),('DELIVERY DELAYED','In Transit'),('DELIVERED TO ORIGIN','RTO'),('CONFIRMED','Open'),('IN_TRANSIT','In Transit'),('RTO DELIVERED','RTO'),('CANCELED','Cancelled'),('RTO IN TRANSIT','RTO'),('REACHED AT DESTINATION HUB','In Transit'),('PICKED UP','In Transit'),('UNDELIVERED-2ND ATTEMPT','In Transit'),('RTO_OFD','RTO'),('OUT FOR DELIVERY','Out for delivery'),('RTO INITIATED','RTO'),('PICKUP EXCEPTION','Pickup Error'),('CANCELLATION REQUESTED','Pickup Error'),('READY TO SHIP','Ready to Ship'),('OUT_FOR_DELIVERY','Out for delivery'),('SHIPPED','In Transit'),('PICKUP RESCHEDULED','Pickup Error'),('UNDELIVERED-3RD ATTEMPT','In Transit'),('MISROUTED','Misrouted'),('PICKUP SCHEDULED','Pickup Error'),('UNDELIVERED-1ST ATTEMPT','In Transit'),('Not Traceble','Pickup Error'),('UNDELIVERED','In Transit'),('LOST','Lost'),('IN TRANSIT-EN-ROUTE','In Transit'),('Indian Speed Post','Indian Speed Post'),('Exception','Exception'),('Shipment Booked','Pickup Error'),('Assigned','Assigned'),('Pending','Pending'),('PrINT','PrINT'),('IN TRANSIT-AT DESTINATION HUB','In Transit'),('Upcoming','Order Yet To sync'),('RTO-In Transit','RTO'),('PICKUP ERROR','Pickup Error'),('RTO-Out for Delivery','RTO'),('RTO-Delivered','RTO'),('OUT FOR PICKUP','Pickup Error'),('RTO_NDR','RTO'),('RTO-Exception','Exception'),('Delayed','In Transit'),('IN TRANSIT-AT SOURCE HUB','In Transit'),('RTS','Underprocess'),('Manifested','Pickup Error'),('Dispatched','In Transit'),('RTO','RTO'),('Not Picked','Pickup Error'),('DAMAGED','Damaged'),('Closed','Cancelled'),('Open','Open'),('On Hold','On Hold'),('Shipped - Returned to Seller','RTO'),('Shipped - Delivered to Buyer','Delivered'),('Shipped - Picked Up','In Transit'),('Shipped - Rejected by Buyer','RTO'),('Shopify_Processed','Shopify_Processed'),('Ready to dispatch','Ready to Dispatch'),('RTO Undelivered','RTO'),('Shipment Lost','Lost'),('Shipment Error','Shipment Error'),('RTO In-Transit','RTO'),('Dispatch / RTO','RTO'),('Pending Pick-up','Pending'),('Dispatch/Intransit','In Transit'),('Dispatch /Lost and Damange','Lost'),('Dispatch /Undelivered','Undelivered'),('Non serviceable','Non Serviceable'),('Not serviceable','Non Serviceable'),('Dispatch/Delivered','Delivered'),('Refund','Refund'),('F&P','F&P'),('SHIPPED - RETURNING TO SELLER','RTO'),('SHIPPED - LOST IN TRANSIT','Lost'),('SHIPPED - DAMAGED','Damaged'),('SHIPPED - OUT FOR DELIVERY','Out for delivery');

create table if not exists philips_db.maplemonk.facility_pincode(
      facility string,
      pincode string
);

create or replace table philips_db.maplemonk.category_mapping (
    category string,
    final_category string
);

INSERT INTO philips_db.maplemonk.category_mapping (category, final_category) values
    ('OST', 'OST'),
    ('OVERSIZED T-SHIRT', 'OST'),
    ('JGR', 'JGR'),
    ('JOGGERS', 'JGR'),
    ('PNT', 'PNT'),
    ('PANTS', 'PNT'),
    ('HST', 'HST'),
    ('HALF SLEEVE T-SHIRT', 'HST'),
    ('SHR', 'SHR'),
    ('SHIRT', 'SHR'),
    ('HOD', 'HOD'),
    ('HOODIE', 'HOD'),
    ('SWT', 'SWT'),
    ('SWEATSHIRT', 'SWT'),
    ('COMBO', 'COMBO'),
    ('COMBOS', 'COMBO'),
    ('CTP', 'CTP'),
    ('CROP TOP', 'CTP'),
    ('TANK TOP', 'TANK TOP'),
    ('PULLOVER', 'PULLOVER'),
    ('CO-ORD', 'CO-ORD'),
    ('VST', 'VST'),
    ('VEST', 'VST'),
    ('JKT', 'JKT'),
    ('JACKET', 'JKT'),
    ('SRT', 'SRT'),
    ('SHORTS', 'SRT'),
    ('FULL SLEEVE T-SHIRT', 'FULL SLEEVE T-SHIRT'),
    ('GIFT CARDS', 'GIFT CARDS'),
    ('TRY', 'TRY'),
    ('T-SHIRT', 'TRY'),
    ('BDN', 'BDN'),
    ('BODYCON', 'BDN'),
    ('TANK BODYCON', 'TANK BODYCON'),
    ('BXR', 'BXR'),
    ('BOXER', 'BXR'),
    ('RNS', 'RNS'),
    ('RIBBED TOPS', 'RNS'),
    ('NA', 'NA');

CREATE OR REPLACE TABLE philips_db.maplemonk.marketplace_mapping (
    marketplace STRING,
    final_marketplace STRING
);

INSERT INTO philips_db.maplemonk.marketplace_mapping (marketplace, final_marketplace) VALUES
('FLIPKART_UNITO', 'Flipkart'),
('LIMEROAD', 'Limeroad'),
('MYNTRAPPMP', 'Myntra'),
('PERSONAL', 'Personal'),
('SHOPIFY', 'Website'),
('AMAZON_PRONK', 'Amazon'),
('POPCLUB', 'Popclub'),
('NYKAA FASHION', 'Nykaa Fashion'),
('NYKAA_FASHION', 'Nykaa Fashion'),
('CUSTOM', 'Custom'),
('AJIO_OMNI', 'Ajio'),
('NYKAA_COM', 'Nykaa.com'),
('STUMBL', 'Stumbl'),
('BEWAKOOF', 'Bewakoof'),
('FLIPKART', 'Flipkart'),
('OFFLINE', 'Offline'),
('AMAZON.IN', 'Amazon'),
('WEBSITE','Website'); 


create or replace table Maplemonk.philips_db_sales_consolidated_intermediate as 

SELECT
    b.customer_id
    ,UPPER(b.SHOP_NAME) AS SHOP_NAME
    ,UPPER(b.marketplace) AS marketplace
    ,COALESCE(UPPER(b.SHOPIFYQL_MAPPED_SOURCE), UPPER(b.checkout_mapped_source)) AS CHANNEL
    ,COALESCE(UPPER(b.SHOPIFYQL_MAPPED_CHANNEL), UPPER(b.checkout_mapped_channel)) AS SOURCE
    ,b.ORDER_ID
    ,b.order_name AS reference_code
    ,b.PHONE
    ,b.NAME
    ,b.EMAIL
    ,CAST(b.shipping_status_update_date AS TIMESTAMP_NTZ) AS SHIPPING_LAST_UPDATE_DATE
    ,b.SKU
    ,b.PRODUCT_ID
    ,UPPER(b.PRODUCT_NAME) AS PRODUCT_NAME
    ,b.CURRENCY
    ,UPPER(b.CITY) AS CITY
    ,UPPER(b.STATE) AS STATE
    ,UPPER(b.ORDER_STATUS) AS ORDER_STATUS
    ,CAST(b.ORDER_TIMESTAMP AS DATE) AS Order_Date
    ,CAST(b.ORDER_TIMESTAMP AS TIMESTAMP_NTZ) AS Order_Time
    ,b.QUANTITY
    ,b.GROSS_SALES_BEFORE_TAX AS GROSS_SALES_BEFORE_TAX
    ,b.DISCOUNT_BEFORE_TAX AS DISCOUNT
    ,b.TAX
    ,b.SHIPPING_PRICE
    ,b.TOTAL_SALES AS SELLING_PRICE
    ,NULL::VARCHAR AS OMS_order_status
    ,UPPER(b.shipping_status) AS SHIPPING_STATUS
    ,UPPER(COALESCE(shipmap.final_shipping_status, b.shipping_status)) AS FINAL_SHIPPING_STATUS
    ,CAST(b.LINE_ITEM_ID AS VARCHAR) AS SALEORDERITEMCODE
    ,NULL::VARCHAR AS SALES_ORDER_ITEM_ID
    ,b.awb AS AWB
    ,UPPER(REPLACE(COALESCE(GET(b.GATEWAY, 0)::STRING, 'NA'), '"', '')) AS PAYMENT_GATEWAY
    ,NULL::VARCHAR AS Payment_Mode
    ,UPPER(b.courier) AS COURIER
    ,CAST(b.Shipping_created_at AS DATE) AS DISPATCH_DATE
    ,CASE
        WHEN LOWER(b.shipping_status) LIKE '%delivered%'
        THEN CAST(b.shipping_status_update_date AS DATE)
    END AS DELIVERED_DATE
    ,CASE
        WHEN LOWER(COALESCE(shipmap.final_shipping_status, b.shipping_status)) = 'delivered'
        THEN 1
        ELSE 0
    END AS DELIVERED_STATUS
    ,CASE
        WHEN b.IS_REFUND = 1
             AND LOWER(b.order_status) <> 'cancelled'
        THEN 1
    END AS RETURN_FLAG
    ,CASE
        WHEN b.IS_REFUND = 1
             AND LOWER(b.order_status) <> 'cancelled'
        THEN COALESCE(b.refund_quantity, 0)
    END AS returned_quantity
    ,CASE
        WHEN b.IS_REFUND = 1
             AND LOWER(b.order_status) <> 'cancelled'
        THEN COALESCE(b.refund_value, 0)
    END AS returned_sales
    ,CASE
        WHEN LOWER(b.order_status) = 'cancelled'
        THEN CAST(b.quantity AS INTEGER)
    END AS cancelled_quantity
    ,b.shopify_new_customer_flag AS NEW_CUSTOMER_FLAG
    ,UPPER(b.shopify_acquisition_product) AS acquisition_product
    ,CAST(
        CASE
            WHEN LOWER(COALESCE(shipmap.final_shipping_status, b.shipping_status))
                 IN ('delivered', 'delivered to origin')
            THEN DATEDIFF(
                DAY,
                CAST(b.ORDER_TIMESTAMP AS DATE),
                COALESCE(
                    CAST(b.shipping_status_update_date AS DATE),
                    CAST(b.ORDER_TIMESTAMP AS DATE)
                )
            )

            WHEN LOWER(COALESCE(shipmap.final_shipping_status, b.shipping_status))
                 IN ('in transit', 'shipment created')
            THEN DATEDIFF(
                DAY,
                CAST(b.ORDER_TIMESTAMP AS DATE),
                CURRENT_DATE()
            )
        END AS INTEGER
    ) AS Days_in_Shipment
    ,b.shopify_acquisition_date AS acquisition_date
    ,b.SKU_CODE
    ,UPPER(b.PRODUCT_NAME_FINAL) AS PRODUCT_NAME_FINAL
    ,UPPER(COALESCE(cm.final_category, b.PRODUCT_CATEGORY)) AS PRODUCT_CATEGORY
    ,UPPER(b.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY
    ,b.SKU_CODE AS commonsku
    ,NULL::VARCHAR AS WAREHOUSE
    ,b.pincode AS pincode
    ,NULL::VARCHAR AS source_pincode
    ,NULL::VARCHAR AS discount_codes


FROM PHILIPS_DB.MAPLEMONK.PHILIPS_DB_SHOPIFY_FACT_ITEMS b

LEFT JOIN (
    SELECT *
    FROM (
        SELECT
            UPPER(Shipping_status) AS shipping_status
            ,UPPER(mapped_status) AS final_shipping_status
            ,ROW_NUMBER() OVER (
                PARTITION BY LOWER(Shipping_status)
                ORDER BY 1
            ) AS rw
        FROM PHILIPS_DB.MAPLEMONK.SHIPMENT_STATUS_MAPPING
    )
    WHERE rw = 1
) shipmap
    ON LOWER(COALESCE(b.shipping_status, b.ORDER_STATUS))
       = LOWER(shipmap.shipping_status)

LEFT JOIN PHILIPS_DB.MAPLEMONK.CATEGORY_MAPPING cm
    ON UPPER(cm.category) = UPPER(b.product_category)
    

UNION ALL

SELECT
    NULL::VARCHAR AS customer_id
    ,'AMAZON VC' AS shop_name
    ,upper(av.marketplace) as marketplace
    ,upper(channel) as    CHANNEL
    ,upper(source) as SOURCE
    ,ORDER_ID
    ,reference_code
    ,NULL::VARCHAR AS PHONE
    ,NULL::VARCHAR AS NAME
    ,NULL::VARCHAR AS EMAIL
    ,NULL::TIMESTAMP AS SHIPPING_LAST_UPDATE_DATE
    ,upper(sku) AS SKU
    ,upper(ASIN) AS PRODUCT_ID
    ,upper(product_name) AS PRODUCT_NAME
    ,NULL::VARCHAR AS CURRENCY
    ,NULL::VARCHAR AS city_raw
    ,NULL::VARCHAR AS State_raw
    ,'DELIVERED' AS order_status
    ,CAST(startTime AS DATE) AS Order_Date
    ,CAST(startTime AS TIMESTAMP) AS Order_Time
    ,ifnull(shippedunits,0) - ifnull(customerreturns,0) AS QUANTITY
    ,Ordered_Revenue AS gross_sales_before_tax
    ,NULL::NUMBER(38,2) AS DISCOUNT
    ,NULL::NUMBER(38,2) AS TAX
    ,NULL::NUMBER(38,2) AS SHIPPING_PRICE
    ,SELLING_PRICE
    ,'DELIVERED' AS OMS_ORDER_STATUS
    ,'DELIVERED' AS SHIPPING_STATUS
    ,'DELIVERED' AS FINAL_SHIPPING_STATUS
    ,SALEORDERITEMCODE
    ,SALES_ORDER_ITEM_ID
    ,NULL::VARCHAR AS AWB
    ,NULL::VARCHAR AS payment_gateway
    ,NULL::VARCHAR AS payment_mode
    ,'AMAZON VC' AS COURIER
    ,CAST(startTime AS DATE) AS DISPATCH_DATE
    ,CAST(endTime AS DATE) AS delivered_date
    ,1 AS DELIVERED_STATUS
    ,CASE WHEN CustomerReturns > 0 THEN 1 ELSE NULL END AS RETURN_FLAG
    ,ifnull(CustomerReturns,0) AS returned_quantity
    ,null AS returned_sales
    ,NULL::NUMBER AS cancelled_quantity
    ,NULL::VARCHAR AS NEW_CUSTOMER_FLAG
    ,NULL::VARCHAR AS ACQUISITION_PRODUCT
    ,DATEDIFF(day,CAST(startTime AS DATE),CAST(endTime AS DATE)) AS days_in_shipment
    ,NULL::DATE AS ACQUISITION_DATE
    ,upper(sku) AS sku_code
    ,upper(product_name) AS PRODUCT_NAME_FINAL
    ,PRODUCT_CATEGORY
    ,PRODUCT_SUB_CATEGORY
    ,upper(sku) AS commonsku
    ,NULL::VARCHAR AS warehouse
    ,NULL::VARCHAR AS pincode
    ,NULL::VARCHAR AS source_pincode
    ,NULL::VARCHAR AS discount_codes


FROM MAPLEMONK.PHILIPS_AMAZON_VENDOR_PARTNER_SALES av


UNION ALL

SELECT
    NULL::VARCHAR AS customer_id
    ,'FLIPKART' AS shop_name
    ,'FLIPKART' AS marketplace
    ,'FLIPKART' AS CHANNEL
    ,'FLIPKART' AS SOURCE
    ,CONCAT(FSN, ORDER_DATE,SALES_QTY) AS ORDER_ID
    ,CONCAT(FSN, ORDER_DATE,SALES_QTY) AS reference_code
    ,NULL::VARCHAR AS PHONE
    ,NULL::VARCHAR AS NAME
    ,NULL::VARCHAR AS EMAIL
    ,NULL::TIMESTAMP AS SHIPPING_LAST_UPDATE_DATE
    ,SKU
    ,upper(cast(fsn as varchar)) AS PRODUCT_ID
    ,upper(PRODUCT_NAME) as product_name
    ,NULL::VARCHAR AS CURRENCY
    ,NULL::VARCHAR AS city_raw
    ,NULL::VARCHAR AS State_raw
    ,'DELIVERED' AS order_status
    ,cast(ORDER_DATE as date) AS Order_Date
    ,CAST(ORDER_DATE AS TIMESTAMP) AS Order_Time
    ,TRY_TO_NUMBER(SALES_QTY) AS QUANTITY
    ,NULL::NUMBER(38,2) AS gross_SALES_QTY_before_tax
    ,NULL::NUMBER(38,2) AS DISCOUNT
    ,NULL::NUMBER(38,2) AS TAX
    ,NULL::NUMBER(38,2) AS SHIPPING_PRICE
    ,SELLING_PRICE
    ,'DELIVERED' AS OMS_ORDER_STATUS
    ,'DELIVERED' AS SHIPPING_STATUS
    ,'DELIVERED' AS FINAL_SHIPPING_STATUS
    ,CONCAT(FSN,ORDER_DATE,SALES_QTY) AS SALEORDERITEMCODE
    ,CONCAT( FSN, ORDER_DATE,SALES_QTY) AS SALES_QTY_ORDER_ITEM_ID
    ,NULL::VARCHAR AS AWB
    ,NULL::VARCHAR AS payment_gateway
    ,NULL::VARCHAR AS payment_mode
    ,'FLIPKART' AS COURIER
    ,ORDER_DATE AS DISPATCH_DATE
    ,ORDER_DATE AS delivered_date
    ,1 AS DELIVERED_STATUS
    ,NULL::NUMBER AS RETURN_FLAG
    ,NULL::NUMBER AS returned_quantity
    ,NULL::NUMBER(38,2) AS returned_SALES_QTY
    ,NULL::NUMBER AS cancelled_quantity
    ,NULL::VARCHAR AS NEW_CUSTOMER_FLAG
    ,NULL::VARCHAR AS ACQUISITION_PRODUCT
    ,NULL::NUMBER AS days_in_shipment
    ,NULL::DATE AS ACQUISITION_DATE
    ,upper(sku) AS sku_code
    ,upper(product_name) AS PRODUCT_NAME_FINAL
    ,upper(product_category) AS PRODUCT_CATEGORY
    ,upper(product_sub_Category) AS PRODUCT_SUB_CATEGORY
    ,upper(sku) AS commonsku
    ,NULL::VARCHAR AS warehouse
    ,NULL::VARCHAR AS pincode
    ,NULL::VARCHAR AS source_pincode
    ,NULL::VARCHAR AS discount_codes


FROM MAPLEMONK.PHILIPS_FLIPKART_VENDOR_HUB_SALES_FACTITEMS fk


UNION ALL

SELECT
    NULL::VARCHAR AS customer_id
    ,'ZEPTO' AS shop_name
    ,'ZEPTO' AS marketplace
    ,'ZEPTO' AS CHANNEL
    ,'ZEPTO' AS SOURCE
    ,CAST(order_item AS VARCHAR) AS ORDER_ID
    ,NULL::VARCHAR AS reference_code
    ,NULL::VARCHAR AS PHONE
    ,NULL::VARCHAR AS NAME
    ,NULL::VARCHAR AS EMAIL
    ,NULL::TIMESTAMP AS SHIPPING_LAST_UPDATE_DATE
    ,upper(sku) AS SKU
    ,upper(cast(sku_number as varchar)) AS PRODUCT_ID
    ,upper(product_name) AS PRODUCT_NAME
    ,NULL::VARCHAR AS CURRENCY
    ,upper(CAST(CITY AS VARCHAR)) AS city_raw
    ,NULL::VARCHAR AS State_raw
    ,'DELIVERED' AS order_status
    ,CAST(Order_Date AS DATE) AS Order_Date
    ,NULL::TIMESTAMP AS Order_Time
    ,CAST(quantity AS NUMBER) AS QUANTITY
    ,cast(null as number) AS gross_sales_before_tax
    ,NULL::NUMBER(38,2) AS DISCOUNT
    ,NULL::NUMBER(38,2) AS TAX
    ,NULL::NUMBER(38,2) AS SHIPPING_PRICE
    ,SELLING_PRICE
    ,NULL::VARCHAR AS OMS_ORDER_STATUS
    ,NULL::VARCHAR AS SHIPPING_STATUS
    ,NULL::VARCHAR AS FINAL_SHIPPING_STATUS
    ,NULL::VARCHAR AS SALEORDERITEMCODE
    ,NULL::VARCHAR AS SALES_ORDER_ITEM_ID
    ,NULL::VARCHAR AS AWB
    ,NULL::VARCHAR AS payment_gateway
    ,NULL::VARCHAR AS payment_mode
    ,NULL::VARCHAR AS COURIER
    ,NULL::DATE AS DISPATCH_DATE
    ,CAST(Order_Date AS DATE) AS delivered_date
    ,NULL::NUMBER AS DELIVERED_STATUS
    ,NULL::NUMBER AS RETURN_FLAG
    ,NULL::NUMBER AS returned_quantity
    ,NULL::NUMBER(38,2) AS returned_sales
    ,NULL::NUMBER AS cancelled_quantity
    ,NULL::VARCHAR AS NEW_CUSTOMER_FLAG
    ,NULL::VARCHAR AS ACQUISITION_PRODUCT
    ,NULL::NUMBER AS days_in_shipment
    ,NULL::DATE AS ACQUISITION_DATE
    ,upper(sku) AS sku_code
    ,upper(product_name) AS PRODUCT_NAME_FINAL
    ,upper(product_category) AS PRODUCT_CATEGORY
    ,upper(product_sub_category) AS PRODUCT_SUB_CATEGORY
    ,upper(sku) AS commonsku
    ,NULL::VARCHAR AS warehouse
    ,NULL::VARCHAR AS pincode
    ,NULL::VARCHAR AS source_pincode
    ,NULL::VARCHAR AS discount_codes


FROM maplemonk.PHILIPS_zepto_fact_items z


UNION ALL

SELECT
    NULL::VARCHAR AS customer_id
    ,'BLINKIT' AS shop_name
    ,'BLINKIT' AS marketplace
    ,'BLINKIT' AS CHANNEL
    ,'BLINKIT' AS SOURCE
    ,CAST(ORDER_ID AS VARCHAR) AS ORDER_ID
    ,CAST(order_id AS VARCHAR) AS reference_code
    ,NULL::VARCHAR AS PHONE
    ,NULL::VARCHAR AS NAME
    ,NULL::VARCHAR AS EMAIL
    ,NULL::TIMESTAMP AS SHIPPING_LAST_UPDATE_DATE
    ,upper(sku) AS SKU
    ,upper(cast(PRODUCT_ID as varchar)) AS PRODUCT_ID
    ,upper(product_name) AS PRODUCT_NAME
    ,NULL::VARCHAR AS CURRENCY
    ,upper(CAST(city AS VARCHAR)) AS city_raw
    ,NULL::VARCHAR AS State_raw
    ,'DELIVERED' AS order_status
    ,CAST(Order_Date AS DATE) AS Order_Date
    ,CAST(Order_Date AS TIMESTAMP) AS Order_Time
    ,CAST(QUANTITY AS NUMBER) AS QUANTITY
    ,NULL::NUMBER(38,2) AS gross_sales_before_tax
    ,NULL::NUMBER(38,2) AS DISCOUNT
    ,NULL::NUMBER(38,2) AS TAX
    ,NULL::NUMBER(38,2) AS SHIPPING_PRICE
    ,SELLING_PRICE
    ,NULL::VARCHAR AS OMS_ORDER_STATUS
    ,NULL::VARCHAR AS SHIPPING_STATUS
    ,NULL::VARCHAR AS FINAL_SHIPPING_STATUS
    ,NULL::VARCHAR AS SALEORDERITEMCODE
    ,NULL::VARCHAR AS SALES_ORDER_ITEM_ID
    ,NULL::VARCHAR AS AWB
    ,NULL::VARCHAR AS payment_gateway
    ,NULL::VARCHAR AS payment_mode
    ,'BlinkIt' AS COURIER
    ,CAST(Order_Date AS DATE) AS DISPATCH_DATE
    ,CAST(Order_Date AS DATE) AS delivered_date
    ,NULL::NUMBER AS DELIVERED_STATUS
    ,NULL::NUMBER AS RETURN_FLAG
    ,NULL::NUMBER AS returned_quantity
    ,NULL::NUMBER(38,2) AS returned_sales
    ,NULL::NUMBER AS cancelled_quantity
    ,NULL::VARCHAR AS NEW_CUSTOMER_FLAG
    ,NULL::VARCHAR AS ACQUISITION_PRODUCT
    ,NULL::NUMBER AS days_in_shipment
    ,NULL::DATE AS ACQUISITION_DATE
    ,upper(sku) AS sku_code
    ,upper(product_name) AS PRODUCT_NAME_FINAL
    ,upper(product_category) AS PRODUCT_CATEGORY
    ,upper(product_sub_category) AS PRODUCT_SUB_CATEGORY
    ,upper(sku) AS commonsku
    ,NULL::VARCHAR AS warehouse
    ,NULL::VARCHAR AS pincode
    ,NULL::VARCHAR AS source_pincode
    ,NULL::VARCHAR AS discount_codes


FROM MapleMonk.PHILIPS_Blinkit_Fact_items bk


UNION ALL

SELECT
    NULL::VARCHAR AS customer_id
    ,'SWIGGY' AS shop_name
    ,'SWIGGY' AS marketplace
    ,'SWIGGY' AS CHANNEL
    ,'SWIGGY' AS SOURCE
    ,CAST(s.ORDER_ID AS VARCHAR) AS ORDER_ID
    ,CAST(s.ORDER_ID AS VARCHAR) AS reference_code
    ,NULL::VARCHAR AS PHONE
    ,NULL::VARCHAR AS NAME
    ,NULL::VARCHAR AS EMAIL
    ,NULL::TIMESTAMP AS SHIPPING_LAST_UPDATE_DATE
    ,upper(sku) AS SKU
    ,upper(CAST(s.item_code AS VARCHAR)) AS PRODUCT_ID
    ,upper(product_name) AS PRODUCT_NAME
    ,NULL::VARCHAR AS CURRENCY
    ,CAST(s.city AS VARCHAR) AS city_raw
    ,NULL::VARCHAR AS State_raw
    ,'DELIVERED' AS order_status
    ,CAST(s.ORDER_DATE AS DATE) AS Order_Date
    ,CAST(s.ORDER_DATE AS TIMESTAMP) AS ORDER_TIME
    ,CAST(s.QUANTITY AS NUMBER) AS QUANTITY
    ,CAST(s.selling_price AS NUMBER(38,2)) AS gross_sales_before_tax
    ,NULL::NUMBER(38,2) AS DISCOUNT
    ,NULL::NUMBER(38,2) AS TAX
    ,NULL::NUMBER(38,2) AS SHIPPING_PRICE
    ,SELLING_PRICE
    ,'DELIVERED' AS OMS_ORDER_STATUS
    ,'DELIVERED' AS SHIPPING_STATUS
    ,'DELIVERED' AS FINAL_SHIPPING_STATUS
    ,CAST(s.ORDER_ID AS VARCHAR) AS SALEORDERITEMCODE
    ,CAST(s.ORDER_ID AS VARCHAR) AS SALES_ORDER_ITEM_ID
    ,NULL::VARCHAR AS AWB
    ,NULL::VARCHAR AS payment_gateway
    ,NULL::VARCHAR AS payment_mode
    ,NULL::VARCHAR AS COURIER
    ,NULL::DATE AS DISPATCH_DATE
    ,NULL::DATE AS delivered_date
    ,1 AS DELIVERED_STATUS
    ,NULL::NUMBER AS RETURN_FLAG
    ,NULL::NUMBER AS returned_quantity
    ,NULL::NUMBER(38,2) AS returned_sales
    ,NULL::NUMBER AS cancelled_quantity
    ,NULL::VARCHAR AS NEW_CUSTOMER_FLAG
    ,NULL::VARCHAR AS ACQUISITION_PRODUCT
    ,NULL::NUMBER AS days_in_shipment
    ,NULL::DATE AS ACQUISITION_DATE
    ,upper(sku) AS sku_code
    ,upper(product_name) AS PRODUCT_NAME_FINAL
    ,upper(product_category) AS PRODUCT_CATEGORY
    ,upper(product_sub_category) AS PRODUCT_SUB_CATEGORY
    ,upper(sku) AS commonsku
    ,NULL::VARCHAR AS warehouse
    ,NULL::VARCHAR AS pincode
    ,NULL::VARCHAR AS source_pincode
    ,NULL::VARCHAR AS discount_codes

FROM MAPLEMONK.PHILIPS_SWIGGY_SALES_FACT_ITEMS s

UNION ALL

SELECT 
    NULL::VARCHAR AS customer_id,
    'BIG BASKET' AS SHOP_NAME,
    'BIG BASKET' AS marketplace,
    'BIG BASKET' AS CHANNEL,
    'BIG BASKET' AS SOURCE,
    NULL::VARCHAR AS ORDER_ID,
    NULL::VARCHAR AS reference_code,
    NULL::VARCHAR AS PHONE,
    NULL::VARCHAR AS NAME,
    NULL::VARCHAR AS EMAIL,
    CAST(order_date AS TIMESTAMP_NTZ) AS SHIPPING_LAST_UPDATE_DATE,
    COMMONSKU AS SKU,
    PRODUCT_ID AS PRODUCT_ID,
    UPPER(PRODUCT_NAME) AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    UPPER(city) AS CITY,
    UPPER(state) AS STATE,
    'DELIVERED' AS ORDER_STATUS,
    CAST(order_date AS DATE) AS Order_Date,
    CAST(order_date AS TIMESTAMP_NTZ) AS Order_Time,
    quantity AS QUANTITY,
    total_sales AS GROSS_SALES_BEFORE_TAX,
    0 AS DISCOUNT,
    0 AS TAX,
    0 AS SHIPPING_PRICE,
    total_sales AS SELLING_PRICE,
    NULL::VARCHAR AS OMS_order_status,
    'DELIVERED' AS SHIPPING_STATUS,
    'DELIVERED' AS FINAL_SHIPPING_STATUS,
    NULL::VARCHAR AS SALEORDERITEMCODE,
    NULL::VARCHAR AS SALES_ORDER_ITEM_ID,
    NULL::VARCHAR(256) AS AWB,
    NULL::VARCHAR(256) AS PAYMENT_GATEWAY,
    NULL::VARCHAR(256) AS Payment_Mode,
    'BIG BASKET' AS COURIER,
    CAST(order_date AS DATE) AS DISPATCH_DATE,
    CAST(order_date AS DATE) AS DELIVERED_DATE,
    CASE WHEN order_date IS NOT NULL THEN 1 ELSE 0 END AS DELIVERED_STATUS,
    0 AS RETURN_FLAG,
    0 AS returned_quantity,
    0 AS returned_sales,
    0 AS cancelled_quantity,
    NULL::VARCHAR(256) AS NEW_CUSTOMER_FLAG,
    NULL::VARCHAR(256) AS acquisition_product,
    0 AS Days_in_Shipment,
    NULL::DATE AS acquisition_date,
    PRODUCT_ID AS SKU_CODE,
    UPPER(PRODUCT_NAME) AS PRODUCT_NAME_FINAL,
    UPPER(category) AS PRODUCT_CATEGORY,
    NULL::VARCHAR AS PRODUCT_SUB_CATEGORY,
    COMMONSKU AS commonsku,
    NULL::VARCHAR AS WAREHOUSE,
    NULL::VARCHAR AS pincode,
    NULL::VARCHAR AS source_pincode,
    NULL::VARCHAR AS discount_codes

FROM PHILIPS_DB.MAPLEMONK.BIGBASKET_SALES_FACT_ITEMS;
;


create  or replace table  philips_db.Maplemonk.Final_customerID as    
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
                    from  philips_db.Maplemonk.philips_db_sales_consolidated_intermediate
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
                    from  philips_db.Maplemonk.philips_db_sales_consolidated_intermediate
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


create or replace table  philips_db.Maplemonk.philips_db_sales_consolidated as
select 
    coalesce(m.maple_monk_id_phone, d.maple_monk_id) as customer_id_final,  
    min(case when lower(order_status) not in ('cancelled') then order_date end) over(partition by customer_id_final) as first_complete_order_date,
    m.*
from 
    (
    select
        c.maple_monk_id as maple_monk_id_phone,
        o.*   
    from  philips_db.Maplemonk.philips_db_sales_consolidated_intermediate o
    left join 
        (
        select * 
        from 
            (
            select 
                contact_num phone,
                maple_monk_id, 
                row_number() over (partition by contact_num order by maple_monk_id asc) magic 
            from  philips_db.Maplemonk.Final_customerID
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
        from   philips_db.Maplemonk.Final_customerID 
        where contact_num is null 
        )d
    on d.email = m.email;


ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated drop COLUMN new_customer_flag ;
ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated ADD COLUMN new_customer_flag varchar(50);
ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated ADD COLUMN new_customer_flag_month varchar(50);

ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated drop COLUMN acquisition_product ;
ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated ADD COLUMN acquisition_product varchar(16777216);

ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated ADD COLUMN acquisition_channel varchar(16777216);
ALTER TABLE  philips_db.Maplemonk.philips_db_sales_consolidated ADD COLUMN acquisition_marketplace varchar(16777216);

UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated AS A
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
        FROM  philips_db.Maplemonk.philips_db_sales_consolidated)AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final;


UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated

SET new_customer_flag =
                        CASE  
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
     WHEN new_customer_flag IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) in ('cancelled') end) THEN 'Yet to make completed order'
     ELSE new_customer_flag 
   END;

   
UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated AS A  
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
                      FROM             philips_db.Maplemonk.philips_db_sales_consolidated)AS B  
WHERE  A.order_id = B.order_id  
AND    A.customer_id_final = B.customer_id_final;

 

UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated
SET    new_customer_flag_month =
      CASE  
             WHEN new_customer_flag_month IS NULL and (case when lower(order_status) is null then 1=1 else lower(order_status) not in ('cancelled') end) THEN 'New'
             ELSE new_customer_flag_month 
       END;  

   
CREATE OR replace temporary TABLE  philips_db.Maplemonk.temp_source_1 AS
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
    FROM  philips_db.Maplemonk.philips_db_sales_consolidated 
    ) res  
WHERE order_date=firstorderdate;


UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated  AS a  
SET a.acquisition_channel=b.channel
FROM    philips_db.Maplemonk.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;

UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated  AS a  
SET a.acquisition_marketplace=b.marketplace 
FROM  philips_db.Maplemonk.temp_source_1 b  
WHERE  a.customer_id_final = b.customer_id_final;


CREATE OR replace temporary TABLE  philips_db.Maplemonk.temp_product_1 AS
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
        FROM  philips_db.Maplemonk.philips_db_sales_consolidated 
        )res  
WHERE order_date=firstorderdate;

UPDATE  philips_db.Maplemonk.philips_db_sales_consolidated AS A  
SET A.acquisition_product=B.product_name_final  
FROM    (
        SELECT *
        FROM    philips_db.Maplemonk.temp_product_1 
        WHERE  rowid=1
        )B  
WHERE A.customer_id_final = B.customer_id_final;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from PHILIPS_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            