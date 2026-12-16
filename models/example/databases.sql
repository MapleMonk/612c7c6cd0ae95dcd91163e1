{% set post_hook_sql %}{% raw %}
CREATE TABLE IF NOT EXISTS rainandrainbow-wh.maplemonk.rainandrainbow_wh_SHOPIFY_FACT_ITEMS (
   SHOPIFY_CUSTOMER_ID_FINAL INT64,
  SHOPIFY_ACQUISITION_DATE DATE,
  SHOPIFY_FIRST_COMPLETE_ORDER_DATE DATE,
  MAPLE_MONK_ID_PHONE INT64,
  SHOP_NAME STRING,
  MARKETPLACE STRING,
  ORDER_ID STRING,
  ORDER_NAME STRING,
  CUSTOMER_ID STRING,
  NAME STRING,
  EMAIL STRING,
  PHONE STRING,
  TAGS STRING,
  LINE_ITEM_ID STRING, 
  SKU STRING,
  PRODUCT_ID STRING,
  CURRENCY STRING,
  IS_REFUND INT64,
  SHIPPING_CITY STRING,
  SHIPPING_STATE STRING,
  CITY STRING,
  STATE STRING,
  PRODUCT_NAME STRING,
  CATEGORY STRING,
  ORDER_STATUS STRING,
  ORDER_TIMESTAMP DATETIME,
  LINE_ITEM_SALES FLOAT64,
  QUANTITY INT64,
  REFUND_QUANTITY FLOAT64,
  REFUND_VALUE FLOAT64,
  TAX FLOAT64,
  TAX_RATE FLOAT64,
  DISCOUNT FLOAT64,
  DISCOUNT_BEFORE_TAX FLOAT64,
  GROSS_SALES_AFTER_TAX FLOAT64,
  GROSS_SALES_BEFORE_TAX FLOAT64,
  NET_SALES_BEFORE_TAX FLOAT64,
  SHIPPING_PRICE FLOAT64,
  TOTAL_SALES FLOAT64,
  SOURCE STRING,
  MOMENTS_COUNT FLOAT64,
  DAYSTOCONVERT FLOAT64,
  SHOPIFYQL_FIRSTVISIT_UTM_SOURCE STRING,
  SHOPIFYQL_MAPPED_SOURCE STRING,
  SHOPIFYQL_MAPPED_CHANNEL STRING,
  SHOPIFYQL_LAST_MOMENT_UTM_SOURCE STRING,
  SHOPIFYQL_LAST_VISIT_NON_UTM_SOURCE STRING,
  SHOPIFYQL_FIRSTVISIT_UTM_MEDIUM STRING,
  SHOPIFYQL_LAST_MOMENT_UTM_MEDIUM STRING,
  FINAL_UTM_CHANNEL STRING,
  FINAL_UTM_CAMPAIGN STRING,
  FINAL_UTM_SOURCE STRING,
  REFERRER_NAME STRING,
  CHECKOUT_MAPPED_SOURCE STRING,
  CHECKOUT_MAPPED_CHANNEL STRING,
  REFUND_DETAILS ARRAY<STRUCT<
    Refund_Date STRING,
    Refund_Quantity FLOAT64,
    Adjustment_Amount FLOAT64,
    Refund_Amount FLOAT64
    >>,
  AWB STRING,
  COURIER STRING,
  SHIPPING_STATUS STRING,
  SHIPPING_STATUS_UPDATE_DATE STRING,
  TRACKING_URL STRING,
  SHIPPING_CREATED_AT STRING,
  GATEWAY ARRAY<STRING>,
  PAYMENT_MODE STRING,
  SKU_CODE STRING,
  COMMONSKUID STRING,
  PRODUCT_NAME_FINAL STRING,
  PRODUCT_CATEGORY STRING,
  PRODUCT_SUB_CATEGORY STRING,
  SHOPIFY_NEW_CUSTOMER_FLAG STRING,
  SHOPIFY_NEW_CUSTOMER_FLAG_MONTH STRING,
  SHOPIFY_ACQUISITION_PRODUCT STRING,
  SHOPIFY_ACQUISITION_CHANNEL STRING,
  SHOPIFY_ACQUISITION_SOURCE STRING,
  SHIPPING_TAX FLOAT64,
  SHIP_PROMOTION_DISCOUNT FLOAT64,
  GIFT_WRAP_PRICE FLOAT64,
  GIFT_WRAP_TAX FLOAT64,
  pincode STRING,
  commonsku STRING,
  source_name STRING,
  discount_codes STRING
);

CREATE TABLE IF NOT EXISTS rainandrainbow-wh.maplemonk.rainandrainbow_wh_AMAZON_FACT_ITEMS ( 
  Customer_id STRING,
  Shop_name STRING,
  Source STRING,
  order_id STRING,
  phone STRING,
  name STRING,
  email STRING,
  shipping_last_update_date DATE,
  sku STRING,
  product_id STRING,
  product_name STRING,
  currency STRING,
  city STRING,
  state STRING,
  order_status STRING,
  order_timestamp TIMESTAMP,
  shipping_price FLOAT64,
  quantity FLOAT64,
  discount_before_tax FLOAT64,
  tax FLOAT64,
  total_Sales FLOAT64,
  is_refund INT64,
  product_name_final STRING,
  product_category STRING,
  product_sub_category STRING,
  pincode STRING,
  commonsku STRING
);

CREATE TABLE IF NOT EXISTS rainandrainbow-wh.maplemonk.rainandrainbow_wh_UNICOMMERCE_FACT_ITEMS (
  order_id STRING,
  order_Date DATE,
  reference_code STRING,
  name STRING,
  email STRING,
  city STRING,
  state STRING,
  phone STRING,
  saleorderitemcode STRING,
  sales_order_item_id STRING,
  shippingpackagecode STRING,
  SHIPPINGPACKAGESTATUS STRING,
  shipping_status STRING,
  order_status STRING,
  Courier STRING,
  Dispatch_Date DATE,
  Delivered_date DATE,
  Return_flag INT64,
  Return_quantity INT64,
  suborder_quantity INT64,
  cancelled_quantity INT64,
  selling_price FLOAT64,
  shipping_price FLOAT64,
  tax FLOAT64,
  discount FLOAT64,
  shipping_last_update_date DATE,
  days_in_shipment FLOAT64,
  awb STRING,
  marketplace STRING,
  payment_method STRING,
  PAYMENT_MODE STRING,
  PRODUCT_ID STRING,
  SKU STRING,
  SKU_CODE STRING,
  currency STRING,
  NEW_CUSTOMER_FLAG STRING,
  product_name STRING,
  mapped_product_name STRING,
  product_name_final STRING,
  mapped_category STRING,
  product_category STRING,
  mapped_sub_category STRING,
  product_sub_category STRING,
  warehouse_name STRING,
  pincode STRING,
  commonsku STRING
);


CREATE TABLE IF NOT EXISTS rainandrainbow-wh.maplemonk.rainandrainbow_wh_EasyEcom_FACT_ITEMS (
  customer_id STRING,
  Shop_name STRING,
  marketplace STRING,
  Source STRING,
  order_id STRING,
  contact_num STRING,
  customer_name STRING,
  email STRING,
  shipping_last_update_date STRING,
  sku STRING,
  product_id STRING,
  productname STRING,
  currency STRING,
  city STRING,
  state STRING,
  order_status STRING,
  order_Date STRING,
  shipping_price FLOAT64,
  suborder_quantity FLOAT64,
  discount FLOAT64,
  tax FLOAT64,
  selling_price FLOAT64,
  is_refund INT64,
  suborder_id STRING,
  product_name_final STRING,
  product_category STRING,
  product_sub_category STRING,
  new_customer_flag STRING,
  shipping_status STRING,
  days_in_shipment STRING,
  awb STRING,
  Marketplace_LineItem_ID STRING,
  reference_code STRING,
  LAST_UPDATE_DATE DATE,
  PAYMENT_MODE STRING,
  COURIER STRING,
  MANIFEST_DATE DATE,
  DELIVERED_DATE DATE,
  mapped_product_name STRING,
  mapped_category STRING,
  mapped_sub_category STRING,
  warehouse_name STRING,
  pincode STRING,
  source_pincode STRING,
  pickup_pincode STRING,
  commonsku STRING
);


CREATE or replace TABLE rainandrainbow-wh.maplemonk.shipment_status_mapping (
      SHIPPING_STATUS string(16777216),
      Mapped_Status string(16777216)
);

Insert INTO  rainandrainbow-wh.maplemonk.shipment_status_mapping  values ('DELIVERED','Delivered'),('CANCELLED','Cancelled'),('DELIVERED TO ORIGIN','Returned'),('SHIPMENT CREATED','Shipment Created'),('RETURNED','Returned'),('IN TRANSIT','In Transit'),('DELIVERY DELAYED','In Transit'),('DELIVERED TO ORIGIN','RTO'),('CONFIRMED','Open'),('IN_TRANSIT','In Transit'),('RTO DELIVERED','RTO'),('CANCELED','Cancelled'),('RTO IN TRANSIT','RTO'),('REACHED AT DESTINATION HUB','In Transit'),('PICKED UP','In Transit'),('UNDELIVERED-2ND ATTEMPT','In Transit'),('RTO_OFD','RTO'),('OUT FOR DELIVERY','Out for delivery'),('RTO INITIATED','RTO'),('PICKUP EXCEPTION','Pickup Error'),('CANCELLATION REQUESTED','Pickup Error'),('READY TO SHIP','Ready to Ship'),('OUT_FOR_DELIVERY','Out for delivery'),('SHIPPED','In Transit'),('PICKUP RESCHEDULED','Pickup Error'),('UNDELIVERED-3RD ATTEMPT','In Transit'),('MISROUTED','Misrouted'),('PICKUP SCHEDULED','Pickup Error'),('UNDELIVERED-1ST ATTEMPT','In Transit'),('Not Traceble','Pickup Error'),('UNDELIVERED','In Transit'),('LOST','Lost'),('IN TRANSIT-EN-ROUTE','In Transit'),('Indian Speed Post','Indian Speed Post'),('Exception','Exception'),('Shipment Booked','Pickup Error'),('Assigned','Assigned'),('Pending','Pending'),('PrINT','PrINT'),('IN TRANSIT-AT DESTINATION HUB','In Transit'),('Upcoming','Order Yet To sync'),('RTO-In Transit','RTO'),('PICKUP ERROR','Pickup Error'),('RTO-Out for Delivery','RTO'),('RTO-Delivered','RTO'),('OUT FOR PICKUP','Pickup Error'),('RTO_NDR','RTO'),('RTO-Exception','Exception'),('Delayed','In Transit'),('IN TRANSIT-AT SOURCE HUB','In Transit'),('RTS','Underprocess'),('Manifested','Pickup Error'),('Dispatched','In Transit'),('RTO','RTO'),('Not Picked','Pickup Error'),('DAMAGED','Damaged'),('Closed','Cancelled'),('Open','Open'),('On Hold','On Hold'),('Shipped - Returned to Seller','RTO'),('Shipped - Delivered to Buyer','Delivered'),('Shipped - Picked Up','In Transit'),('Shipped - Rejected by Buyer','RTO'),('Shopify_Processed','Shopify_Processed'),('Ready to dispatch','Ready to Dispatch'),('RTO Undelivered','RTO'),('Shipment Lost','Lost'),('Shipment Error','Shipment Error'),('RTO In-Transit','RTO'),('Dispatch / RTO','RTO'),('Pending Pick-up','Pending'),('Dispatch/Intransit','In Transit'),('Dispatch /Lost and Damange','Lost'),('Dispatch /Undelivered','Undelivered'),('Non serviceable','Non Serviceable'),('Not serviceable','Non Serviceable'),('Dispatch/Delivered','Delivered'),('Refund','Refund'),('F&P','F&P'),('SHIPPED - RETURNING TO SELLER','RTO'),('SHIPPED - LOST IN TRANSIT','Lost'),('SHIPPED - DAMAGED','Damaged'),('SHIPPED - OUT FOR DELIVERY','Out for delivery');

create table if not exists rainandrainbow-wh.maplemonk.facility_pincode(
      facility string,
      pincode string
);

create or replace table rainandrainbow-wh.maplemonk.category_mapping (
    category string,
    final_category string
);

INSERT INTO rainandrainbow-wh.maplemonk.category_mapping (category, final_category) values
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

CREATE OR REPLACE TABLE rainandrainbow-wh.maplemonk.marketplace_mapping (
    marketplace STRING,
    final_marketplace STRING
);

INSERT INTO rainandrainbow-wh.maplemonk.marketplace_mapping (marketplace, final_marketplace) VALUES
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


create or replace table  rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated_intermediate as 

      SELECT 
      cast(NULL AS string) customer_id,
      UPPER(afi.SHOP_NAME) AS Shop_name,
      'AMAZON' AS marketplace,
      'AMAZON' AS CHANNEL,
      'AMAZON' AS SOURCE,
      'AMAZON' as utm_campaign,
      afi.ORDER_ID,
      afi.ORDER_ID AS reference_code,
      NULL AS PHONE,
      afi.NAME,
      COALESCE(EEFI.EMAIL, UFI.EMAIL, AFI.EMAIL) AS EMAIL,
      COALESCE(
          CAST(EEFI.shipping_last_update_date AS timestamp), 
          CAST(UFI.shipping_last_update_date AS timestamp)
      ) AS SHIPPING_LAST_UPDATE_DATE,
      afi.SKU,
      cast(afi.PRODUCT_ID as string) PRODUCT_ID,
      afi.PRODUCT_NAME,
      afi.CURRENCY,
      UPPER(afi.CITY) AS CITY,
      UPPER(afi.STATE) AS State,
      UPPER(afi.ORDER_STATUS) AS Order_Status,
      CAST(afi.ORDER_TIMESTAMP AS DATE) AS Order_Date,
      CAST(afi.ORDER_TIMESTAMP AS datetime) Order_Time,
      afi.QUANTITY,
      IFNULL(TOTAL_SALES, 0) - IFNULL(afi.tax, 0) + IFNULL(DISCOUNT_BEFORE_TAX, 0) AS GROSS_SALES_BEFORE_TAX,
      DISCOUNT_BEFORE_TAX AS DISCOUNT,
      0 as mrp_discount,
      0 as mrp,
      afi.TAX,
      afi.SHIPPING_PRICE,
      TOTAL_SALES AS SELLING_PRICE,
      UPPER(COALESCE(EEFI.order_status, UFI.order_status)) AS OMS_order_status,
      UPPER(COALESCE(EEFI.shipping_status, UFI.shipping_status)) AS SHIPPING_STATUS,
      UPPER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) AS FINAL_SHIPPING_STATUS,
      CONCAT(afi.ORDER_ID, '-', afi.PRODUCT_ID) AS SALEORDERITEMCODE,
      CONCAT(afi.ORDER_ID, '-', afi.PRODUCT_ID) AS SALES_ORDER_ITEM_ID,
      COALESCE(EEFI.awb, UFI.awb) AS AWB,
      NULL AS Payment_Gateway,
      UPPER(COALESCE(EEFI.payment_mode, UFI.payment_mode)) AS Payment_Mode,
      UPPER(COALESCE(EEFI.Courier, UFI.courier)) AS COURIER,
      COALESCE(EEFI.manifest_date, UFI.dispatch_date) AS DISPATCH_DATE,
      COALESCE(EEFI.delivered_date , UFI.delivered_date ) AS DELIVERED_DATE,
      CASE 
          WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status, EEFI.shipping_status)) = 'delivered' THEN 1 
          ELSE 0 
      END AS DELIVERED_STATUS,
      afi.IS_REFUND AS RETURN_FLAG,
      CASE 
          WHEN afi.is_refund = 1 THEN CAST(afi.quantity AS INT64) 
      END AS returned_quantity,
      CASE 
          WHEN afi.is_refund = 1 THEN afi.total_sales 
      END AS returned_sales,
      CASE 
          WHEN afi.is_refund = 0 AND LOWER(afi.order_status) = 'cancelled' THEN CAST(afi.quantity AS INT64) 
      END AS cancelled_quantity,
      NULL AS NEW_CUSTOMER_FLAG,
      NULL AS ACQUISITION_PRODUCT,
      CASE
          WHEN LOWER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) IN ('delivered', 'delivered to origin') THEN
              DATE_DIFF(DATE(COALESCE(EEFI.delivered_date , UFI.delivered_date)), CAST(afi.ORDER_TIMESTAMP AS DATE), DAY)
          WHEN LOWER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) IN ('in transit', 'shipment created') THEN
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(afi.ORDER_TIMESTAMP AS DATE), DAY)
      END AS Days_in_Shipment,
      NULL AS ACQUISITION_DATE,
      COALESCE(afi.SKU, UFI.PRODUCT_ID, EEFI.SKU) AS SKU_CODE,
      UPPER(AFI.PRODUCT_NAME_FINAL) AS PRODUCT_NAME_FINAL,
      UPPER(coalesce(cm.final_Category,AFI.PRODUCT_CATEGORY)) AS PRODUCT_CATEGORY,
      UPPER(AFI.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY
      ,CAST(AFI.commonsku AS STRING) AS commonsku
      ,UPPER(coalesce(EEFI.warehouse_name, UFI.warehouse_name)) AS WAREHOUSE,
      COALESCE(AFI.pincode, UFI.pincode, EEFI.pincode) AS pincode,
      coalesce(EEFI.pickup_pincode, fa.pincode) source_pincode
      ,null as discount_codes
      ,null as url
      ,null as reverse_pickup_code
      ,null as reverse_pickup_date
      ,null as Return_date
      ,null as Return_Reason
      ,null as Return_Remarks
      ,'AMAZON' as data_source
  FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_AMAZON_FACT_ITEMS AFI
  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_EasyEcom_FACT_ITEMS
      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%amazon%'
  ) EEFI ON AFI.Order_id = EEFI.reference_code AND AFI.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_UNICOMMERCE_FACT_ITEMS 
          WHERE LOWER(marketplace) LIKE '%amazon%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(AFI.order_id as string) = cast(UFI.order_id as string) AND cast(AFI.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from rainandrainbow-wh.maplemonk.facility_pincode
                            ) 
                        where rw = 1
                    ) fa
        on lower(ufi.warehouse_name) = lower(fa.facility)

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT 
              UPPER(Shipping_status) AS shipping_status,
              UPPER(mapped_status) AS final_shipping_status,
              ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
          FROM rainandrainbow-wh.maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, afi.ORDER_STATUS)) = LOWER(ShipMap.shipping_status)

    LEFT JOIN rainandrainbow-wh.maplemonk.category_mapping cm
    on upper(cm.category) = upper(afi.product_category)

  UNION ALL

   SELECT 
      NULL AS customer_id
      ,UPPER(marketplace) AS shop_name
      ,UPPER(marketplace) AS marketplace
      ,UPPER(coalesce(d.FINAL_UTM_CHANNEL,b.marketplace)) AS CHANNEL
      ,UPPER(coalesce(d.FINAL_UTM_SOURCE,d.source_name,b.marketplace)) AS SOURCE
      ,upper(d.final_utm_campaign) as utm_campaign
      ,b.ORDER_ID
      ,reference_code
      ,d.phone AS PHONE
      ,d.name AS NAME
      ,d.email AS EMAIL
      ,cast(shipping_last_update_date as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,SKU
      ,b.PRODUCT_ID
      ,PRODUCT_NAME AS PRODUCT_NAME
      ,CURRENCY
      ,UPPER(CITY) AS city
      ,UPPER(STATE) AS State
      ,UPPER(ORDER_STATUS) AS order_status
      ,DATE(ORDER_DATE) AS Order_Date
      ,DATETIME(ORDER_DATE) AS ORDER_TIME
      ,SUBORDER_QUANTITY AS QUANTITY
      ,IFNULL(SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax
      ,DISCOUNT AS DISCOUNT
      ,ifnull(sku_mrp,0) - ifnull(selling_price,0) as mrp_discount
      ,ifnull(sku_mrp,0) as mrp
      ,TAX
      ,SHIPPING_PRICE
      ,SELLING_PRICE AS SELLING_PRICE
      ,UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS
      ,UPPER(b.shipping_status) AS SHIPPING_STATUS
      ,UPPER(COALESCE(b.shipping_status, shipmap.final_shipping_status)) AS FINAL_SHIPPING_STATUS
      ,saleOrderItemCode AS SALEORDERITEMCODE
      ,SALES_ORDER_ITEM_ID AS SALES_ORDER_ITEM_ID
      ,AWB
      ,NULL AS payment_gateway
      ,payment_mode
      ,COURIER
      ,DATE(SAFE_CAST(DISPATCH_DATE AS TIMESTAMP)) AS DISPATCH_DATE
      ,DATETIME(delivery_date) AS delivered_date
      ,CASE 
          WHEN UPPER(FINAL_SHIPPING_STATUS) IN ('DELIVERED') THEN 1 
      END AS DELIVERED_STATUS
      ,return_flag
      ,return_quantity
      ,return_sales
      ,CASE 
          WHEN return_flag = 0 AND LOWER(order_status) IN ('cancelled') THEN CAST(suborder_quantity AS INT64) 
      END AS cancelled_quantity
      ,CAST(new_customer_flag AS STRING) AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,CASE 
    WHEN UPPER(order_status) = 'COMPLETE' 
        THEN DATE_DIFF(
            DATE(TIMESTAMP(delivery_date)),
            DATE(TIMESTAMP(order_date)),
            DAY
        )
    ELSE DATE_DIFF(
        CURRENT_DATE(),
        DATE(TIMESTAMP(order_date)),
        DAY
    ) END AS days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,sku_code
      ,UPPER(b.PRODUCT_NAME_Final) AS PRODUCT_NAME_FINAL
      ,UPPER(coalesce(b.Product_category, cm.final_category)) AS PRODUCT_CATEGORY
      ,UPPER(b.mapped_sub_category) AS PRODUCT_SUB_CATEGORY
      ,b.commonsku
      ,UPPER(warehouse_name) AS warehouse
      ,b.shipping_pincode
      ,fa.pincode source_pincode
      ,null discount_codes
      ,url

      ,reverse_pickup_code
      ,datetime(timestamp(reverse_pickup_date)) reverse_pickup_date
      ,cast(Return_date as date) as return_date
      ,Return_Reason
      ,Return_Remarks 
      ,'UNICOMMERCE' as data_source
  FROM rainandrainbow-wh.maplemonk.rar_wh_unicommerce_fact_items b 

  left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from rainandrainbow-wh.maplemonk.facility_pincode
                            ) 
                        where rw = 1
                    ) fa
        on lower(b.warehouse_name) = lower(fa.facility)

  left join (
    select order_name,
           line_item_id,
           FINAL_UTM_CHANNEL,
           final_utm_campaign,
           source_name,
           FINAL_UTM_SOURCE,
           PHONE,
           EMAIL,
           Name
    from maplemonk.rainandrainbow_wh_SHOPIFY_FACT_ITEMS
    qualify row_number() over (partition by order_id,line_item_id order by order_timestamp desc) = 1
  ) d
  on  replace(d.order_name,'#','')=b.reference_code and d.line_item_id=replace(b.saleorderitemcode,'`','') and upper(b.marketplace) = 'SHOPIFY'

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT 
              UPPER(Shipping_status) AS shipping_status,
              UPPER(mapped_status) AS final_shipping_status,
              ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
          FROM rainandrainbow-wh.maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shipping_status, b.order_status)) = LOWER(ShipMap.shipping_status)
  
  LEFT JOIN rainandrainbow-wh.maplemonk.category_mapping cm
    on upper(cm.category) = upper(b.product_category)


UNION ALL

  SELECT
    NULL AS customer_id,
    shop_name,
    marketplace,
    CHANNEL,
    SOURCE,
    null as utm_campaign,
    m.Order_id AS ORDER_ID,
    m.Order_id AS reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    CAST(shipped_date AS TIMESTAMP) AS SHIPPING_LAST_UPDATE_DATE,
    SKU AS SKU,
    CAST(style_id AS STRING) AS PRODUCT_ID,
    PRODUCT_NAME AS PRODUCT_NAME,
    NULL AS CURRENCY,
    UPPER(CITY) AS city,
    UPPER(STATE) AS State,
    UPPER(ORDER_STATUS) AS order_status,
    CAST(created_date AS DATE) AS Order_Date,
    CAST(created_date AS DATETIME) AS ORDER_TIME,
    QUANTITY,
    IFNULL(SELLING_PRICE, 0) - IFNULL(tax_recovery, 0) AS gross_sales_before_tax,
    DISCOUNT AS DISCOUNT,
    ifnull(total_mrp,0) - ifnull(selling_price,0) as mrp_discount,
    total_mrp as mrp,
    tax_recovery AS TAX,
    shipping_charge AS SHIPPING_PRICE,
    SELLING_PRICE AS SELLING_PRICE,
    UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS,
    UPPER(order_status) AS SHIPPING_STATUS,
    UPPER(order_status) AS FINAL_SHIPPING_STATUS,
    cast(m.order_line_id as string) AS SALEORDERITEMCODE,
    cast(m.order_line_id as string) AS SALES_ORDER_ITEM_ID,
    order_tracking_number AS AWB,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    courier_code AS COURIER,
    CAST(shipped_date AS DATE) AS DISPATCH_DATE,
    CAST(delivered_date AS DATE) AS delivered_date,
    CASE WHEN UPPER(order_status) IN ('DELIVERED') THEN 1 
      END  AS  DELIVERED_STATUS,
    case when r.order_line_id is not null then 1 else 0 end AS RETURN_FLAG,
    return_quantity AS returned_quantity,
    case when r.order_line_id is not null then ifnull(selling_price,0) else 0 end AS returned_sales,
    case when upper(order_status) like '%CANCEL%' then ifnull(quantity,0) else 0 end  AS cancelled_quantity,
    NULL AS  NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    myntra_sku_code AS sku_code,
    PRODUCT_NAME AS  PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    NULL AS PRODUCT_SUB_CATEGORY,
    commonsku AS commonsku,
    CAST(seller_warehouse_id AS STRING) AS warehouse,
    zipcode pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
    url,
    return_id as reverse_pickup_code,
    return_initated_date as reverse_pickup_date,
    Return_date,
    Return_Reason,
    null as Return_Remarks,
    'MYNTRA SJIT' as data_source
  FROM Maplemonk.RAR_Myntra_Orders_Fact_Items m
  left join maplemonk.myntra_sjit_customer_returns r
   on cast(m.order_line_id as string) = r.order_line_id

UNION ALL

SELECT
    NULL AS customer_id,
    'NYKAA SOR' as shop_name,
    'NYKAA SOR' as smarketplace,
    'NYKAA SOR' as sCHANNEL,
    'NYKAA SOR' as sSOURCE,
    null as utm_campaign,
    Order_id AS ORDER_ID,
    Order_id AS reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    CAST(null AS TIMESTAMP) AS SHIPPING_LAST_UPDATE_DATE,
    commonsku AS SKU,
    CAST(nykaa_sku AS STRING) AS PRODUCT_ID,
    PRODUCT_NAME_final AS PRODUCT_NAME,
    'INR' AS CURRENCY,
    cast(null as string) AS city,
    cast(null as string) AS State,
    order_status,
    CAST(order_date AS DATE) AS Order_Date,
    CAST(order_date AS DATETIME) AS ORDER_TIME,
    order_QUANTITY,
    IFNULL(total_sales, 0) AS gross_sales_before_tax,
    0 AS DISCOUNT,
    ifnull(mrp,0) - ifnull(total_Sales,0) as mrp_discount,
    mrp as mrp,
    0 AS TAX,
    0 AS SHIPPING_PRICE,
    total_sales AS SELLING_PRICE,
    UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS,
    UPPER(order_status) AS SHIPPING_STATUS,
    UPPER(order_status) AS FINAL_SHIPPING_STATUS,
    cast(null as string) AS SALEORDERITEMCODE,
    cast(null as string) AS SALES_ORDER_ITEM_ID,
    null AS AWB,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    null AS COURIER,
    CAST(null AS DATE) AS DISPATCH_DATE,
    CAST(null AS DATE) AS delivered_date,
    CASE WHEN delivered_quantity > 0 THEN 1 
      END  AS  DELIVERED_STATUS,
    case when returned_quantity > 0 then 1 else 0 end AS RETURN_FLAG,
    returned_quantity,
    case when returned_quantity > 0 then ifnull(total_sales,0) else 0 end AS returned_sales,
    cancelled_quantity,
    NULL AS  NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    nykaa_sku AS sku_code,
    PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    NULL AS PRODUCT_SUB_CATEGORY,
    commonsku AS commonsku,
    warehouse,
    null pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
    image_url,
    null as reverse_pickup_code,
    null as reverse_pickup_date,
    null as Return_date,
    null as Return_Reason,
    null as Return_Remarks,
    'NYKAA SOR' as data_source
  FROM Maplemonk.RAR_Nykaa_SOR_Orders_Fact_Items 
;


CREATE OR REPLACE TABLE rainandrainbow-wh.maplemonk.Final_customerID AS    
        WITH new_phone_numbers AS (
            SELECT 
                phone, 
                contact_num,
                19700000000 + ROW_NUMBER() OVER (ORDER BY contact_num ASC) AS maple_monk_id
            FROM (
                SELECT DISTINCT 
                    RIGHT(REGEXP_REPLACE(phone, '[^a-zA-Z0-9]+', ''), 10) AS contact_num, 
                    phone
                FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated_intermediate
            ) a
        ),
        INT AS (
            SELECT 
                contact_num,
                email,
                COALESCE(maple_monk_id, id2) AS maple_monk_id
            FROM (
                SELECT 
                    contact_num, 
                    email,
                    maple_monk_id,
                    19800000000 + ROW_NUMBER() OVER (PARTITION BY maple_monk_id IS NULL ORDER BY email ASC) AS id2
                FROM (
                    SELECT DISTINCT 
                        COALESCE(p.contact_num, RIGHT(REGEXP_REPLACE(e.contact_num, '[^a-zA-Z0-9]+', ''), 10)) AS contact_num, 
                        e.email,
                        maple_monk_id
                    FROM (
                        SELECT 
                            phone AS contact_num,
                            email 
                        FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated_intermediate
                    ) e
                    LEFT JOIN new_phone_numbers p 
                        ON p.contact_num = RIGHT(REGEXP_REPLACE(e.contact_num, '[^a-zA-Z0-9]+', ''), 10)
                ) a
            ) b        
        ) 
        SELECT 
            contact_num,
            email,
            maple_monk_id
        FROM INT
        WHERE COALESCE(contact_num, email) IS NOT NULL;
        
CREATE OR REPLACE TABLE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated AS
SELECT 
    mm.final_marketplace,
    COALESCE(m.maple_monk_id_phone, d.maple_monk_id) AS customer_id_final,
    MIN(order_date) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS acquisition_date, 
    MIN(CASE WHEN LOWER(order_status) NOT IN ('cancelled') THEN order_date END) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS first_complete_order_date,
    sum(ifnull(quantity, 0)) over(partition by reference_code order by 1) Order_Quantity,
    case WHEN upper(m.final_shipping_status) LIKE '%RTO%' 
        OR upper(m.final_shipping_status) LIKE '%FAILURE%'
        OR upper(m.order_status) LIKE '%UNFULFILLABLE%' 
        OR upper(m.order_status) LIKE '%RETURNED TO SELLER%' 
        OR upper(m.order_status) LIKE '%RETURNING TO SELLER%' 
        OR upper(m.order_status) LIKE '%UNDELIVERED%' 
        OR (upper(m.order_status) LIKE '%CANCEL%' AND upper(m.final_shipping_status) = 'IN TRANSIT') 
        THEN 1 
        ELSE 0 end 
    as RTO_flag,
    case when (upper(m.final_shipping_status) like '%RETURN%' or upper(m.order_status) = 'RETURNED') then 1
         else 0 end
    as DTO_flag,
    case when upper(m.final_shipping_status) like '%RTO%' 
                or upper(m.final_shipping_status) like '%FAILURE%'
                or upper(m.order_status) like '%UNFULFILLABLE%' 
                or upper(m.order_status) like '%RETURNED TO SELLER%' 
                or upper(m.order_status) like '%RETURNING TO SELLER%' 
                or upper(m.order_status) like '%UNDELIVERED%' 
                or (upper(m.order_status) like '%CANCEL%' and upper(m.final_shipping_status) = 'IN TRANSIT') 
    then m.selling_price 
        ELSE 0 end
    as RTO_value,
    case when (upper(m.final_shipping_status) like '%RETURN%' or upper(m.order_status) = 'RETURNED') then m.selling_price  else 0 end as DTO_value,
    SPLIT(m.SKU, '_')[SAFE_OFFSET(0)] AS Style,
    SPLIT(m.SKU, '_')[SAFE_OFFSET(1)] AS Final_Size,
    pic.pic_no,
    pic.myntra_style_id,
    p1.style_url,
    CONCAT('<img src="',p1.style_url, '" width="70">') as Style_Image,
    m.* EXCEPT(acquisition_date)
FROM (
    SELECT
        c.maple_monk_id AS maple_monk_id_phone,
        Case when lower(o.marketplace) like '%myntra%' then 'MYNTRA'
        else o.marketplace end as Grouped_Marketplace,
        o.*   
    FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated_intermediate o
    LEFT JOIN (
        SELECT * 
        FROM (
            SELECT 
                contact_num AS phone,
                maple_monk_id, 
                ROW_NUMBER() OVER (PARTITION BY contact_num ORDER BY maple_monk_id ASC) AS magic 
            FROM rainandrainbow-wh.maplemonk.Final_customerID
        ) 
        WHERE magic = 1 
    ) c ON c.phone = RIGHT(REGEXP_REPLACE(o.phone, '[^a-zA-Z0-9]+', ''), 10)
) m
LEFT JOIN (
    SELECT DISTINCT 
        maple_monk_id, 
        email 
    FROM rainandrainbow-wh.maplemonk.Final_customerID 
    WHERE contact_num IS NULL 
) d ON d.email = m.email
LEFT JOIN rainandrainbow-wh.maplemonk.marketplace_mapping mm
ON lower(m.marketplace) = lower(mm.marketplace)

LEFT JOIN (select upper(trim(vendorskucode)) as vendor_sku_code,
                  upper(trim(pic_no)) as pic_no,
                  upper(trim(Myntra_Style_ID)) as myntra_style_id
           from maplemonk.gs_sku_pic_no_mapping
           qualify row_number() over (partition by upper(trim(vendorskucode)) order by 1 desc) = 1) pic
    on pic.vendor_sku_code = split(m.sku,'_')[OFFSET(0)]

LEFT JOIN (select * 
           from (select  url as style_url,
                         SPLIT(sku_code,'_')[SAFE_OFFSET(0)] as style_code,       
                         row_number()over (partition by SPLIT(sku_code,'_')[SAFE_OFFSET(0)] order by length(url) desc) rw
                 from rainandrainbow-wh.maplemonk.RAR_SKU_MASTER 
                )
          where rw = 1
) p1
    on upper(p1.style_code) = upper(SPLIT(m.sku,'_')[SAFE_OFFSET(0)]);


ALTER TABLE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated 
    DROP COLUMN IF EXISTS new_customer_flag,
    DROP COLUMN IF EXISTS acquisition_product;

ALTER TABLE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated
    ADD COLUMN new_customer_flag STRING,
    ADD COLUMN new_customer_flag_month STRING,
    ADD COLUMN acquisition_product STRING,
    ADD COLUMN acquisition_channel STRING,
    ADD COLUMN acquisition_marketplace STRING;

UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated AS A
SET A.new_customer_flag = B.flag
FROM (
    SELECT order_id,
        customer_id_final,
        Order_Date,
        CASE  
            WHEN Order_Date = first_complete_order_date THEN 'New'
            WHEN Order_Date < first_complete_order_date OR first_complete_order_date IS NULL THEN 'Yet to make completed order'
            WHEN Order_Date > first_complete_order_date THEN 'Repeat'
        END AS Flag,
        row_number() over (partition by order_id, customer_id_final order by order_date) rw
    FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated 
    
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw =1;


UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated
SET new_customer_flag = 
    CASE  
        WHEN new_customer_flag IS NULL AND (LOWER(order_status) IS NULL OR LOWER(order_status) NOT IN ('cancelled')) THEN 'New'
        WHEN new_customer_flag IS NULL AND LOWER(order_status) IN ('cancelled') THEN 'Yet to make completed order'
        ELSE new_customer_flag 
    END
    WHERE new_customer_flag IS NULL;

UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated AS A  
SET A.new_customer_flag_month = B.flag  
FROM (
    SELECT DISTINCT 
        order_id,
        customer_id_final,
        order_date,
        CASE  
            WHEN DATE_TRUNC(order_date, MONTH) = DATE_TRUNC(first_complete_order_date, MONTH) THEN 'New'
            WHEN DATE_TRUNC(order_date, MONTH) < DATE_TRUNC(first_complete_order_date, MONTH) OR acquisition_date IS NULL THEN 'Yet to make completed order'
            WHEN DATE_TRUNC(order_date, MONTH) > DATE_TRUNC(first_complete_order_date, MONTH) THEN 'Repeat'
        END AS flag,
        row_number() over (partition by order_id, customer_id_final order by order_date) rw
    FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw=1;

UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated
SET new_customer_flag_month = 
    CASE  
        WHEN new_customer_flag_month IS NULL AND (LOWER(order_status) IS NULL OR LOWER(order_status) NOT IN ('cancelled')) THEN 'New'
        ELSE new_customer_flag_month 
    END
    WHERE new_customer_flag_month IS NULL;  


CREATE OR REPLACE TEMPORARY TABLE temp_source_1 AS
SELECT customer_id_final,
    channel, 
    shop_name AS marketplace
    FROM (SELECT *
            FROM(
                    SELECT 
                            customer_id_final, 
                            order_date,
                            channel,
                            shop_name,
                            MIN(CASE WHEN LOWER(order_status) <> 'cancelled' THEN order_date END) OVER (PARTITION BY customer_id_final) AS firstOrderDate,
                            row_number() over (partition by customer_id_final order by ORDER_TIME) rw
                FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated 
            ) AS res  
            where rw =1
        )
WHERE order_date = firstOrderDate;

UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated AS a  
SET a.acquisition_channel = b.channel
FROM temp_source_1 AS b  
WHERE a.customer_id_final = b.customer_id_final;

UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated AS a  
SET a.acquisition_marketplace = b.marketplace 
FROM temp_source_1 AS b  
WHERE a.customer_id_final = b.customer_id_final;

CREATE OR replace temporary TABLE  temp_product_1 AS
SELECT 
    customer_id_final,
    product_name_final 
FROM    (
        SELECT 
            customer_id_final,
            order_date,
            product_name_final,
            SELLING_PRICE ,
            Min(case when lower(order_status) <> 'cancelled' then order_date end) OVER (partition BY customer_id_final) firstOrderdate,
            row_number() over (partition by customer_id_final order by ORDER_TIME asc, selling_price desc) rw
        FROM  rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated 
        )res  
WHERE order_date=firstorderdate and rw=1;

UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated AS A  
SET A.acquisition_product = B.product_name_final  
FROM (
    SELECT *
    FROM temp_product_1 
) AS B  
WHERE A.customer_id_final = B.customer_id_final;


UPDATE rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated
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
    WHEN UPPER(state) IN ('NL', 'NAGALAND', 'NA') THEN 'NAGALAND'
    WHEN UPPER(state) IN ('OR', 'ODISHA') THEN 'ODISHA'
    WHEN UPPER(state) IN ('PB', 'PUNJAB') THEN 'PUNJAB'
    WHEN UPPER(state) IN ('RJ', 'RAJASTHAN') THEN 'RAJASTHAN'
    WHEN UPPER(state) IN ('SK', 'SIKKIM') THEN 'SIKKIM'
    WHEN UPPER(state) IN ('TN', 'TAMIL NADU') THEN 'TAMIL NADU'
    WHEN UPPER(state) IN ('TS', 'TL', 'TELANGANA', 'TG') THEN 'TELANGANA'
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
    'NL', 'NA', 'OR', 'PB', 'RJ', 'SK', 'TN', 'TS', 'TL', 'TG', 'TR', 'UP', 'UT', 'UK', 'WB', 'AN', 'CH', 'DN', 'DD',
    'LD', 'DL', 'PY', 'JK', 'JAMMU & KASHMIR', 'ANDAMAN & NICOBAR ISLANDS'
);











CREATE TABLE IF NOT EXISTS rainandrainbow-wh.maplemonk.rainandrainbow_wh_easyecom_returns_intermediate (
    ORDER_ID INT64,
    INVOICE_ID INT64,
    SUBORDER_ID STRING,
    REFERENCE_CODE STRING,
    CREDIT_NOTE_ID INT64,
    ORDER_DATE TIMESTAMP,
    INVOICE_DATE TIMESTAMP,
    RETURN_DATE TIMESTAMP,
    MANIFEST_DATE TIMESTAMP,
    IMPORT_DATE TIMESTAMP,
    LAST_UPDATE_DATE TIMESTAMP,
    COMPANY_PRODUCT_ID STRING,
    PRODUCTNAME STRING,
    PRODUCT_ID STRING,
    SKU STRING,
    MARKETPLACE STRING,
    MARKETPLACE_ID INT64,
    REPLACEMENT_ORDER INT64,
    RETURN_REASON STRING,
    RETURNED_QUANTITY FLOAT64,
    RETURN_AMOUNT_WITHOUT_TAX FLOAT64,
    RETURN_TAX FLOAT64,
    RETURN_SHIPPING_CHARGE FLOAT64,
    RETURN_MISC FLOAT64,
    TOTAL_RETURN_AMOUNT FLOAT64
);

CREATE OR REPLACE TABLE rainandrainbow-wh.maplemonk.rainandrainbow_wh_easyecom_returns_fact_items AS
SELECT 
    IFNULL(FE.Source, 'NA') AS Marketing_CHANNEL,
    FR.*
FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_easyecom_returns_intermediate FR
LEFT JOIN (
    SELECT DISTINCT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        Source 
    FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE;

CREATE TABLE IF NOT EXISTS rainandrainbow-wh.maplemonk.rainandrainbow_wh_unicommerce_returns_intermediate  (
    MARKETPLACE STRING,
    SOURCE STRING,
    ORDER_ID STRING,
    REFERENCE_CODE STRING,
    PHONE STRING,
    NAME STRING,
    EMAIL STRING,
    ORDER_DATE TIMESTAMP,
    RETURN_DISPLAYCODE STRING,
    RETURN_STATUS STRING,
    INVENTORY_RECEIVED_DATE TIMESTAMP,
    RETURN_COMPLETE_DATE TIMESTAMP,
    RETURN_INVOICE_DISPLAY_CODE STRING,
    RETURN_COURIER STRING,
    RETURN_PROVIDER_SHIPPING_STATUS STRING,
    RETURN_TRACKING_NUMBER STRING,
    RETURN_TYPE STRING,
    sale_order_item_code STRING,
    ITEMSKU STRING,
    ITEM_NAME STRING,
    INVENTORY_TYPE STRING
);

CREATE OR REPLACE TABLE rainandrainbow-wh.maplemonk.rainandrainbow_wh_unicommerce_returns_fact_items AS
SELECT 
    IFNULL(FE.channel, 'NA') AS Marketing_CHANNEL,
    FE.quantity AS RETURNED_QUANTITY,
    FE.selling_price AS TOTAL_RETURN_AMOUNT,
    FE.tax AS RETURN_TAX,
    FE.selling_price - FE.tax AS RETURN_AMOUNT_WITHOUT_TAX,
    FR.*
FROM (select * from rainandrainbow-wh.maplemonk.rainandrainbow_wh_unicommerce_returns_intermediate where RETURN_DISPLAYCODE is not null) FR
LEFT JOIN (
    SELECT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        SALEORDERITEMCODE, 
        channel, 
        Source, 
        SUM(quantity) AS quantity, 
        SUM(selling_price) AS Selling_price, 
        SUM(tax) AS tax 
    FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_sales_consolidated 
    GROUP BY REFERENCE_CODE, SALEORDERITEMCODE, channel, Source
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE AND FR.sale_order_item_code = FE.SALEORDERITEMCODE;



CREATE OR REPLACE TABLE rainandrainbow-wh.maplemonk.rainandrainbow_wh_returns_consolidated AS
SELECT 
    UPPER(er.MARKETPLACE) AS Marketplace,
    mm.FINAL_MARKETPLACE,
    cast(RETURN_DATE as datetime) return_Date,
    UPPER(Marketing_CHANNEL) AS Marketing_channel,
    SUM(RETURNED_QUANTITY) AS TOTAL_RETURNED_QUANTITY,
    SUM(TOTAL_RETURN_AMOUNT) AS TOTAL_RETURN_AMOUNT,
    SUM(RETURN_TAX) AS TOTAL_RETURN_TAX,
    SUM(RETURN_AMOUNT_WITHOUT_TAX) AS TOTAL_RETURN_AMOUNT_EXCL_TAX
FROM rainandrainbow-wh.maplemonk.rainandrainbow_wh_easyecom_returns_fact_items er

LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from rainandrainbow-wh.maplemonk.marketplace_mapping
                        ) 
                where rw =1
            ) mm
       ON lower(er.marketplace) = lower(mm.marketplace)

GROUP BY er.Marketplace, mm.final_marketplace, RETURN_DATE, Marketing_channel

UNION ALL

SELECT 
    UPPER(fr.MARKETPLACE) AS Marketplace,
    mm.FINAL_MARKETPLACE,
    cast(RETURN_COMPLETE_DATE as datetime) AS RETURN_DATE,
    UPPER(Marketing_CHANNEL) AS Marketing_channel,
    SUM(RETURNED_QUANTITY) AS TOTAL_RETURNED_QUANTITY,
    SUM(TOTAL_RETURN_AMOUNT) AS TOTAL_RETURN_AMOUNT,
    SUM(RETURN_TAX) AS TOTAL_RETURN_TAX,
    SUM(RETURN_AMOUNT_WITHOUT_TAX) AS TOTAL_RETURN_AMOUNT_EXCL_TAX
FROM  rainandrainbow-wh.maplemonk.rainandrainbow_wh_unicommerce_returns_fact_items fr

LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from rainandrainbow-wh.maplemonk.marketplace_mapping
                        ) 
                where rw =1
            ) mm
       ON lower(fr.marketplace) = lower(mm.marketplace)

GROUP BY fr.Marketplace, mm.FINAL_MARKETPLACE, RETURN_COMPLETE_DATE, Marketing_channel;
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from maplemonk.INFORMATION_SCHEMA.TABLES
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            