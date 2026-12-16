{% set post_hook_sql %}{% raw %}
CREATE TABLE IF NOT EXISTS hyuman-wh.Maplemonk.hyuman_AMAZON_FACT_ITEMS ( 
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

CREATE TABLE IF NOT EXISTS hyuman-wh.Maplemonk.hyuman_UNICOMMERCE_FACT_ITEMS (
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


CREATE TABLE IF NOT EXISTS hyuman-wh.Maplemonk.hyuman_EasyEcom_FACT_ITEMS (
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


CREATE or replace TABLE hyuman-wh.Maplemonk.shipment_status_mapping (
      SHIPPING_STATUS string(16777216),
      Mapped_Status string(16777216)
);

Insert INTO  hyuman-wh.Maplemonk.shipment_status_mapping  values ('DELIVERED','Delivered'),('CANCELLED','Cancelled'),('DELIVERED TO ORIGIN','Returned'),('SHIPMENT CREATED','Shipment Created'),('RETURNED','Returned'),('IN TRANSIT','In Transit'),('DELIVERY DELAYED','In Transit'),('DELIVERED TO ORIGIN','RTO'),('CONFIRMED','Open'),('IN_TRANSIT','In Transit'),('RTO DELIVERED','RTO'),('CANCELED','Cancelled'),('RTO IN TRANSIT','RTO'),('REACHED AT DESTINATION HUB','In Transit'),('PICKED UP','In Transit'),('UNDELIVERED-2ND ATTEMPT','In Transit'),('RTO_OFD','RTO'),('OUT FOR DELIVERY','Out for delivery'),('RTO INITIATED','RTO'),('PICKUP EXCEPTION','Pickup Error'),('CANCELLATION REQUESTED','Pickup Error'),('READY TO SHIP','Ready to Ship'),('OUT_FOR_DELIVERY','Out for delivery'),('SHIPPED','In Transit'),('PICKUP RESCHEDULED','Pickup Error'),('UNDELIVERED-3RD ATTEMPT','In Transit'),('MISROUTED','Misrouted'),('PICKUP SCHEDULED','Pickup Error'),('UNDELIVERED-1ST ATTEMPT','In Transit'),('Not Traceble','Pickup Error'),('UNDELIVERED','In Transit'),('LOST','Lost'),('IN TRANSIT-EN-ROUTE','In Transit'),('Indian Speed Post','Indian Speed Post'),('Exception','Exception'),('Shipment Booked','Pickup Error'),('Assigned','Assigned'),('Pending','Pending'),('PrINT','PrINT'),('IN TRANSIT-AT DESTINATION HUB','In Transit'),('Upcoming','Order Yet To sync'),('RTO-In Transit','RTO'),('PICKUP ERROR','Pickup Error'),('RTO-Out for Delivery','RTO'),('RTO-Delivered','RTO'),('OUT FOR PICKUP','Pickup Error'),('RTO_NDR','RTO'),('RTO-Exception','Exception'),('Delayed','In Transit'),('IN TRANSIT-AT SOURCE HUB','In Transit'),('RTS','Underprocess'),('Manifested','Pickup Error'),('Dispatched','In Transit'),('RTO','RTO'),('Not Picked','Pickup Error'),('DAMAGED','Damaged'),('Closed','Cancelled'),('Open','Open'),('On Hold','On Hold'),('Shipped - Returned to Seller','RTO'),('Shipped - Delivered to Buyer','Delivered'),('Shipped - Picked Up','In Transit'),('Shipped - Rejected by Buyer','RTO'),('Shopify_Processed','Shopify_Processed'),('Ready to dispatch','Ready to Dispatch'),('RTO Undelivered','RTO'),('Shipment Lost','Lost'),('Shipment Error','Shipment Error'),('RTO In-Transit','RTO'),('Dispatch / RTO','RTO'),('Pending Pick-up','Pending'),('Dispatch/Intransit','In Transit'),('Dispatch /Lost and Damange','Lost'),('Dispatch /Undelivered','Undelivered'),('Non serviceable','Non Serviceable'),('Not serviceable','Non Serviceable'),('Dispatch/Delivered','Delivered'),('Refund','Refund'),('F&P','F&P'),('SHIPPED - RETURNING TO SELLER','RTO'),('SHIPPED - LOST IN TRANSIT','Lost'),('SHIPPED - DAMAGED','Damaged'),('SHIPPED - OUT FOR DELIVERY','Out for delivery');

create table if not exists hyuman-wh.Maplemonk.facility_pincode(
      facility string,
      pincode string
);


create or replace table  hyuman-wh.Maplemonk.hyuman_sales_consolidated_intermediate as 
    
    select b.customer_id
        ,upper(b.SHOP_NAME) SHOP_NAME
        ,upper(b.marketplace) as marketplace
        ,Upper(b.FINAL_UTM_CHANNEL) AS CHANNEL
        ,Upper(coalesce(b.source_name,b.FINAL_UTM_SOURCE)) AS SOURCE
        ,b.ORDER_ID
        ,order_name reference_code
        ,b.PHONE
        ,b.NAME
        ,b.EMAIL
        ,coalesce(cast(b.shipping_status_update_date as timestamp),cast(c.shipping_last_update_date as timestamp), cast(d.shipping_last_update_date as timestamp)) AS SHIPPING_LAST_UPDATE_DATE
        ,b.SKU
        ,b.PRODUCT_ID
        ,Upper(b.PRODUCT_NAME) PRODUCT_NAME
        ,b.CURRENCY
        ,Upper(b.CITY) As CITY
        ,Upper(b.STATE) AS State
        ,Upper(b.ORDER_STATUS) ORDER_STATUS
        ,cast(TIMESTAMP(b.ORDER_TIMESTAMP) as date) AS Order_Date
        ,cast(TIMESTAMP(b.ORDER_TIMESTAMP) as datetime) AS Order_Time
        ,b.QUANTITY
        ,b.GROSS_SALES_BEFORE_TAX AS GROSS_SALES_BEFORE_TAX
        ,b.DISCOUNT_BEFORE_TAX AS DISCOUNT
        ,b.TAX
        ,b.SHIPPING_PRICE
        ,b.TOTAL_SALES AS SELLING_PRICE
      
        ,UPPER(coalesce(c.order_status,d.order_status)) as OMS_order_status
        ,UPPER(coalesce(b.shipping_status, c.shipping_status,d.shipping_status)) AS SHIPPING_STATUS
        ,upper(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) FINAL_SHIPPING_STATUS

        ,cast(b.LINE_ITEM_ID as string) as SALEORDERITEMCODE
        ,d.sales_order_item_id as SALES_ORDER_ITEM_ID
      
        ,coalesce(b.awb,c.awb,d.awb) AWB
      
        ,UPPER(REPLACE(IF(ARRAY_LENGTH(GATEWAY) > 0, GATEWAY[OFFSET(0)],'NA'), '"', '')) PAYMENT_GATEWAY
        ,upper(coalesce(c.payment_mode,d.payment_mode)) Payment_Mode
      
        ,Upper(coalesce(c.Courier,d.courier,b.courier)) AS COURIER

        ,coalesce(cast(timestamp(b.Shipping_created_at) as date),cast(timestamp(c.manifest_date) as date),cast(timestamp(d.dispatch_date) as date)) AS DISPATCH_DATE
      
        ,coalesce(cast(timestamp(c.delivered_date) as date),cast(timestamp(d.delivered_date) as date),case when b.shipping_status like 'delivered' then cast(timestamp(b.shipping_status_update_date) as date) end) AS DELIVERED_DATE

        ,case when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) = 'delivered' then 1 else 0 end AS DELIVERED_STATUS
        
        ,coalesce(case when b.IS_REFUND=1 and lower(b.order_status) not in ('cancelled') then 1 end,c.IS_REFUND, d.return_flag) AS RETURN_FLAG
      
        ,case when coalesce(case when b.IS_REFUND=1 and lower(b.order_status) not in ('cancelled') then 1 end,c.IS_REFUND, d.return_flag) = 1 and lower(b.order_status) not in ('cancelled') then ifnull(refund_quantity,0) end returned_quantity
        ,case when coalesce(case when b.IS_REFUND=1 and lower(b.order_status) not in ('cancelled') then 1 end,c.IS_REFUND, d.return_flag) = 1 and lower(b.order_status) not in ('cancelled') then ifnull(refund_value,0) end returned_sales
      
        ,case when lower(b.order_status) in ('cancelled') then cast(quantity as INT64) end cancelled_quantity
      
        ,b.shopify_new_customer_flag as NEW_CUSTOMER_FLAG
        ,Upper(b.shopify_acquisition_product) as acquisition_product
      
        ,cast(case	when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) in ('delivered','delivered to origin') 
                      then date_diff(date(b.ORDER_TIMESTAMP),date(coalesce(cast(b.shipping_status_update_date as timestamp),cast(c.shipping_last_update_date as timestamp), cast(d.shipping_last_update_date as timestamp))),day) 
                    when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) in ('in transit', 'shipment created') 
                      then date_diff(date(b.ORDER_TIMESTAMP), CURRENT_DATE(),day)
                            end as INT64) as Days_in_Shipment
      
        ,b.shopify_acquisition_date AS MARKETPLACE_ACQUISITION_DATE
        ,b.SKU_CODE
        ,UPPER(b.PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL
        ,UPPER(coalesce(b.PRODUCT_CATEGORY)) PRODUCT_CATEGORY
        ,upper(b.PRODUCT_SUB_CATEGORY) PRODUCT_SUB_CATEGORY
        ,b.SKU_CODE commonsku
        ,upper(coalesce(c.warehouse_name,d.warehouse_name)) WAREHOUSE
        ,coalesce(b.pincode,d.pincode,c.pincode) as pincode
        ,coalesce(c.pickup_pincode,fa.pincode) as source_pincode
        ,b.discount_codes
        ,0 as shipping_rate
        ,b.type
        ,'SHOPIFY' as data_source
        
    from  hyuman-wh.Maplemonk.hyuman_SHOPIFY_FACT_ITEMS b

    left join (select * from
                            (
                  select *
                      ,row_number()over(partition by reference_code, Marketplace_LineItem_ID order by last_update_date desc) rw
                  from  hyuman-wh.Maplemonk.hyuman_EasyEcom_FACT_ITEMS
                            ) z
                            where z.rw = 1 and lower(marketplace) like any ('%shopify%')
                  ) c 
            on replace(b.order_name,'#','') = c.reference_code and b.LINE_ITEM_ID=c.Marketplace_LineItem_ID

    left join (select * from (select 
                                    *
                                    ,row_number() over (partition by order_id, SPLIT(saleorderitemcode, '-')[OFFSET(0)] order by shipping_last_update_date desc) rw 
                  from  hyuman-wh.Maplemonk.hyuman_UNICOMMERCE_FACT_ITEMS where lower(marketplace) like any ('%shopify%')) 
                  where rw=1
                  ) d
        on  b.order_id=d.order_id and b.line_item_id=SPLIT(saleorderitemcode, '-')[OFFSET(0)]

        left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from hyuman-wh.Maplemonk.facility_pincode
                            ) 
                        where rw = 1
                    ) fa
        on lower(d.warehouse_name) = lower(fa.facility)

    left join (
        select * 
            from 
            (
                select upper(Shipping_status) shipping_status
                        ,upper(mapped_status) final_shipping_status
                        ,row_number() over (partition by lower(shipping_Status) order by 1) rw
                from hyuman-wh.Maplemonk.shipment_status_mapping
            )
            where rw = 1
        ) ShipMap
    on lower(coalesce(b.shipping_status,c.shipping_status,d.shipping_status,b.ORDER_STATUS)) = lower(ShipMap.shipping_status)



     UNION ALL

      select cast(NULL AS string) customer_id,
      upper(fi.Shop_name) AS Shop_name,
      'FLIPKART FBF' AS marketplace,
      'FLIPKART FBF' AS CHANNEL,
      'FLIPKART FBF' AS SOURCE,
      fi.ORDER_ID,
      fi.ORDER_ID AS reference_code,
      NULL AS PHONE,
      fi.NAME,
      COALESCE(UFI.EMAIL, fi.EMAIL) AS EMAIL,
      CAST(UFI.shipping_last_update_date AS timestamp) AS SHIPPING_LAST_UPDATE_DATE,
      fi.SKU,
      cast(fi.PRODUCT_ID as string) PRODUCT_ID,
      fi.PRODUCT_NAME,
      cast(null as string) as CURRENCY,
      UPPER(fi.CITY) AS CITY,
      UPPER(fi.STATE) AS State,
      UPPER(fi.order_item_status) AS Order_Status,
      CAST(fi.ORDER_date AS DATE) AS Order_Date,
      CAST(fi.ORDER_date AS datetime) Order_Time,
      fi.QUANTITY,
      (fi.line_item_sales - fi.tax) as GROSS_SALES_BEFORE_TAX,
      fi.DISCOUNT AS DISCOUNT,
      fi.TAX,
      fi.SHIPPING_PRICE,
      line_item_sales AS SELLING_PRICE,
      UPPER(UFI.order_status) AS OMS_order_status,
      UPPER(UFI.shipping_status) AS SHIPPING_STATUS,
      UPPER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) AS FINAL_SHIPPING_STATUS,
      line_item_id AS SALEORDERITEMCODE,
      line_item_id AS SALES_ORDER_ITEM_ID,
      UFI.awb AS AWB,
      NULL AS Payment_Gateway,
      UPPER(coalesce(fi.payment_mode,UFI.payment_mode)) AS Payment_Mode,
      UPPER(coalesce(fi.courier,UFI.courier)) AS COURIER,
      coalesce(fi.dispatch_date,UFI.dispatch_date) AS DISPATCH_DATE,
      coalesce(fi.delivery_date,UFI.delivered_date) AS DELIVERED_DATE,
      CASE 
          WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) = 'delivered' THEN 1 
          ELSE 0 
      END AS DELIVERED_STATUS,
      fi.IS_REFUND AS RETURN_FLAG,
      CASE 
          WHEN fi.is_refund = 1 THEN CAST(fi.quantity AS INT64) 
      END AS returned_quantity,
      CASE 
          WHEN fi.is_refund = 1 THEN fi.line_item_sales 
      END AS returned_sales,
      CASE 
          WHEN fi.is_refund = 0 AND LOWER(fi.order_item_status) = 'cancelled' THEN CAST(fi.quantity AS INT64) 
      END AS cancelled_quantity,
      NULL AS NEW_CUSTOMER_FLAG,
      NULL AS ACQUISITION_PRODUCT,
      CASE 
          WHEN LOWER(COALESCE(shipmap.final_shipping_status,UFI.shipping_status)) IN ('delivered', 'delivered to origin') THEN 
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(fi.ORDER_date AS DATE), DAY)
          WHEN LOWER(COALESCE(shipmap.final_shipping_status, UFI.shipping_status)) IN ('in transit', 'shipment created') THEN 
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(fi.ORDER_date AS DATE), DAY)
      END AS Days_in_Shipment,
      NULL AS ACQUISITION_D,
      COALESCE(fi.SKU, UFI.PRODUCT_ID) AS SKU_CODE,
      UPPER(fi.PRODUCT_NAME_final) AS PRODUCT_NAME_FINAL,
      UPPER(fi.CATEGORY) AS PRODUCT_CATEGORY,
      cast(null as string) AS PRODUCT_SUB_CATEGORY,
      fi.commonsku,
      UPPER(coalesce(fi.warehouse_id,UFI.warehouse_name)) AS WAREHOUSE,
      COALESCE(fi.pincode, UFI.pincode) AS pincode,
      fa.pincode source_pincode,
      cast(null as string) as discount_codes,
      fi.shipping_rate,
      fi.type,
      'FLIPKART FBF' as data_source


from maplemonk.hyuman_flipkart_fact_items fi

LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM hyuman-wh.Maplemonk.hyuman_EasyEcom_FACT_ITEMS
      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%flipkart%'
  ) EEFI ON fi.Order_id = EEFI.reference_code AND fi.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM hyuman-wh.Maplemonk.hyuman_UNICOMMERCE_FACT_ITEMS 
          WHERE LOWER(marketplace) LIKE '%flipkart%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(fi.order_id as string) = cast(UFI.order_id as string) AND cast(fi.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from hyuman-wh.Maplemonk.facility_pincode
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
          FROM hyuman-wh.Maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, fi.ORDER_item_STATUS)) = LOWER(ShipMap.shipping_status)
   
WHERE fi.shop_name <> 'Flipkart NON-FBF'

    UNION ALL

      SELECT 
      cast(NULL AS string) customer_id,
      UPPER(afi.SHOP_NAME) AS Shop_name,
      'AMAZON' AS marketplace,
      'AMAZON' AS CHANNEL,
      'AMAZON' AS SOURCE,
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
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(afi.ORDER_TIMESTAMP AS DATE), DAY)
          WHEN LOWER(COALESCE(shipmap.final_shipping_status, EEFI.shipping_status, UFI.shipping_status)) IN ('in transit', 'shipment created') THEN 
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(afi.ORDER_TIMESTAMP AS DATE), DAY)
      END AS Days_in_Shipment,
      NULL AS ACQUISITION_DATE,
      COALESCE(afi.SKU, UFI.PRODUCT_ID, EEFI.SKU) AS SKU_CODE,
      UPPER(AFI.PRODUCT_NAME_FINAL) AS PRODUCT_NAME_FINAL,
      UPPER(coalesce(AFI.PRODUCT_CATEGORY)) AS PRODUCT_CATEGORY,
      UPPER(AFI.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY
      ,CAST(AFI.commonsku AS STRING) AS commonsku
      ,UPPER(coalesce(EEFI.warehouse_name, UFI.warehouse_name)) AS WAREHOUSE,
      COALESCE(AFI.pincode, UFI.pincode, EEFI.pincode) AS pincode,
      coalesce(EEFI.pickup_pincode, fa.pincode) source_pincode
      ,null as discount_codes
      ,null as shipping_rate
      ,null as type
      ,'AMAZON' as data_source

  FROM hyuman-wh.Maplemonk.hyuman_AMAZON_FACT_ITEMS AFI
  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM hyuman-wh.Maplemonk.hyuman_EasyEcom_FACT_ITEMS
      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%amazon%'
  ) EEFI ON AFI.Order_id = EEFI.reference_code AND AFI.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM hyuman-wh.Maplemonk.hyuman_UNICOMMERCE_FACT_ITEMS 
          WHERE LOWER(marketplace) LIKE '%amazon%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(AFI.order_id as string) = cast(UFI.order_id as string) AND cast(AFI.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from hyuman-wh.Maplemonk.facility_pincode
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
          FROM hyuman-wh.Maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, afi.ORDER_STATUS)) = LOWER(ShipMap.shipping_status)

  UNION ALL

 SELECT 
      NULL AS customer_id
      ,UPPER(marketplace) AS shop_name
      ,UPPER(marketplace) AS marektplace
      ,UPPER(marketplace) AS CHANNEL
      ,UPPER(marketplace) AS SOURCE
      ,ORDER_ID
      ,reference_code
      ,phone AS PHONE
      ,name AS NAME
      ,email AS EMAIL
      ,cast(shipping_last_update_date as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,SKU
      ,b.PRODUCT_ID
      ,PRODUCT_NAME AS PRODUCT_NAME
      ,CURRENCY
      ,UPPER(CITY) AS city
      ,UPPER(STATE) AS State
      ,UPPER(ORDER_STATUS) AS order_status
      ,CAST(ORDER_DATE AS DATE) AS Order_Date
      ,CAST(ORDER_DATE AS datetime) ORDER_TIME
      ,SUBORDER_QUANTITY AS QUANTITY
      ,IFNULL(SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax
      ,DISCOUNT AS DISCOUNT
      ,TAX
      ,SHIPPING_PRICE
      ,SELLING_PRICE AS SELLING_PRICE
      ,UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS
      ,UPPER(b.shippingpackagestatus) AS SHIPPING_STATUS
      ,UPPER(COALESCE(shipmap.final_shipping_status, b.shippingpackagestatus)) AS FINAL_SHIPPING_STATUS
      ,saleOrderItemCode AS SALEORDERITEMCODE
      ,SALES_ORDER_ITEM_ID AS SALES_ORDER_ITEM_ID
      ,AWB
      ,NULL AS payment_gateway
      ,payment_mode
      ,COURIER
      ,DISPATCH_DATE AS DISPATCH_DATE
      ,delivered_date AS delivered_date
      ,CASE 
          WHEN UPPER(FINAL_SHIPPING_STATUS) IN ('DELIVERED') THEN 1 
      END AS DELIVERED_STATUS
      ,return_flag AS RETURN_FLAG
      ,CASE 
          WHEN return_flag = 1 and lower(order_Status) not in ('cancelled') THEN CAST(suborder_quantity AS INT64) 
      END AS returned_quantity
      ,CASE 
          WHEN return_flag = 1 and lower(order_Status) not in ('cancelled') THEN CAST(selling_price AS FLOAT64) 
      END AS returned_sales
      ,CASE 
          WHEN LOWER(order_status) IN ('cancelled') THEN CAST(suborder_quantity AS INT64) 
      END AS cancelled_quantity
      ,CAST(new_customer_flag AS STRING) AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,CASE 
          WHEN order_status = 'COMPLETE' THEN date_diff(CAST(delivered_date AS DATE), CAST(order_date AS DATE),day)
          ELSE date_diff(CURRENT_DATE(), CAST(order_date AS DATE),day) 
      END AS days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,sku_code
      ,UPPER(b.product_name_final) AS PRODUCT_NAME_FINAL
      ,UPPER(coalesce(b.Product_Category)) AS PRODUCT_CATEGORY
      ,UPPER(b.product_sub_category) AS PRODUCT_SUB_CATEGORY
      ,b.sku as commonsku
      ,UPPER(warehouse_name) AS warehouse
      ,b.pincode 
      ,fa.pincode source_pincode
      ,null discount_codes 
      ,b.shipping_rate
      ,b.type
      ,'UNIWARE' as data_source
  FROM hyuman-wh.Maplemonk.hyuman_unicommerce_fact_items b

  left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from hyuman-wh.Maplemonk.facility_pincode
                            ) 
                        where rw = 1
                    ) fa
        on lower(b.warehouse_name) = lower(fa.facility)

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT 
              UPPER(Shipping_status) AS shipping_status,
              UPPER(mapped_status) AS final_shipping_status,
              ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
          FROM hyuman-wh.Maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shippingpackagestatus, b.order_status)) = LOWER(ShipMap.shipping_status)
  
  
  WHERE NOT (LOWER(b.marketplace) LIKE ANY ('%shopify%','%flipkart%','%amazon%','%ajio%','%myntra%'))
  and not(reference_code in (select distinct order_id from maplemonk.Hyuman_Myntra_Fact_Items))

 UNION ALL

      SELECT 
      cast(NULL AS string) customer_id,
      replace(trim(upper(warehouse_name)),'_','') AS Shop_name,
      replace(trim(upper(warehouse_name)),'_','') as marketplace,
      marketplace AS CHANNEL,
      SOURCE,
      ORDER_ID,
      ORDER_ID AS reference_code,
      NULL AS PHONE,
      NAME,
      EMAIL,
      timestamp(null) AS SHIPPING_LAST_UPDATE_DATE,
      SKU,
      PRODUCT_ID,
      PRODUCT_NAME,
      CURRENCY,
      CITY,
      State,
      Order_Status,
      CAST(order_date AS DATE) AS Order_Date,
      CAST(order_date AS datetime) Order_Time,
      suborder_quantity as QUANTITY,
      IFNULL(SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax,
      discount AS DISCOUNT,
      TAX,
      SHIPPING_PRICE,
      SELLING_PRICE AS SELLING_PRICE,
      UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS,
      cast(null as string) AS SHIPPING_STATUS,
      cast(null as string) AS FINAL_SHIPPING_STATUS,
      CONCAT(ORDER_ID, '-', PRODUCT_ID) AS SALEORDERITEMCODE,
      CONCAT(ORDER_ID, '-', PRODUCT_ID) AS SALES_ORDER_ITEM_ID,
      cast(null as string) AS AWB,
      payment_method as Payment_Gateway,
      payment_mode as Payment_Mode,
      cast(null as string) AS COURIER,
      cast(null as date) AS DISPATCH_DATE,
      cast(null as date) AS DELIVERED_DATE,
      null AS DELIVERED_STATUS,
      RETURN_FLAG,
      case when lower(order_Status) not in ('cancelled') then return_quantity end as  returned_quantity,
      case when lower(order_Status) not in ('cancelled') then return_sales end AS returned_sales,
      cast(cancelled_quantity as int64) as cancelled_quantity,
      null AS NEW_CUSTOMER_FLAG,
      NULL AS ACQUISITION_PRODUCT,
      null AS Days_in_Shipment,
      NULL AS ACQUISITION_DATE,
      upper(SKU) AS SKU_CODE,
      UPPER(PRODUCT_NAME_FINAL) AS PRODUCT_NAME_FINAL,
      UPPER(coalesce(PRODUCT_CATEGORY)) AS PRODUCT_CATEGORY,
      cast(null as string) AS PRODUCT_SUB_CATEGORY,
      CAST(commonsku AS STRING) AS commonsku,
      case when UPPER(warehouse_name) like 'HYUMAN OFF LINE' then 'MYHUMANOFFLINE' end AS WAREHOUSE,
      pincode AS pincode,
      cast(null as string) as source_pincode,
      null as discount_codes,
      null as shipping_rate,
      null as type,
      'UNIWARE B2B' as source

  FROM maplemonk.hyuman_unicommerce_b2b_sales_report_fact_items
  where warehouse_name in ('Hyuman Off Line')


 UNION ALL

    SELECT 
      cast(NULL AS string) customer_id,
      'MYNTRA PPMP' AS Shop_name,
      'MYNTRA PPMP' as marketplace,
      'MYNTRA PPMP' AS CHANNEL,
      'MYNTRA PPMP' as SOURCE,
      ORDER_ID,
      ORDER_ID AS reference_code,
      NULL AS PHONE,
      NULL AS NAME,
      NULL AS EMAIL,
      timestamp(null) AS SHIPPING_LAST_UPDATE_DATE,
      seller_sku_code as SKU,
      myntra_sku_code as PRODUCT_ID,
      PRODUCT_NAME,
      'INR' as CURRENCY,
      CITY,
      State,
      Order_Status,
      CAST(order_date AS DATE) AS Order_Date,
      CAST(order_date AS datetime) Order_Time,
      QUANTITY,
      IFNULL(SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax,
      discount_price AS DISCOUNT,
      TAX,
      cast(shipping_charge as float64) as SHIPPING_PRICE,
      SELLING_PRICE AS SELLING_PRICE,
      UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS,
      cast(null as string) AS SHIPPING_STATUS,
      cast(null as string) AS FINAL_SHIPPING_STATUS,
      CONCAT(ORDER_ID, '-', PRODUCT_ID) AS SALEORDERITEMCODE,
      CONCAT(ORDER_ID, '-', PRODUCT_ID) AS SALES_ORDER_ITEM_ID,
      cast(null as string) AS AWB,
      cast(null as string) as Payment_Gateway,
      cast(null as string) as Payment_Mode,
      cast(null as string) AS COURIER,
      cast(null as date) AS DISPATCH_DATE,
      cast(null as date) AS DELIVERED_DATE,
      null AS DELIVERED_STATUS,
      case when return_creation_date is not null then 1 else 0 end as RETURN_FLAG,
      cast(return_quantity as int64) as  returned_quantity,
      case when return_creation_date is not null then selling_price else 0 end AS returned_sales,
      case when cancelled_date is not null then cast(quantity as int64) end as cancelled_quantity,
      null AS NEW_CUSTOMER_FLAG,
      NULL AS ACQUISITION_PRODUCT,
      null AS Days_in_Shipment,
      NULL AS ACQUISITION_DATE,
      upper(seller_sku_code) AS SKU_CODE,
      cast(null as string) AS PRODUCT_NAME_FINAL,
      cast(null as string) AS PRODUCT_CATEGORY,
      cast(null as string) AS PRODUCT_SUB_CATEGORY,
      CAST(null AS STRING) AS commonsku,
      cast(null as string) AS WAREHOUSE,
      zipcode AS pincode,
      cast(null as string) as source_pincode,
      null as discount_codes,
      null as shipping_rate,
      null as type,
      'MYNTRA PPMP' as source

  FROM maplemonk.Hyuman_Myntra_Fact_Items

UNION ALL

    SELECT 
      cast(NULL AS string) customer_id,
      'BLINKIT' AS Shop_name,
      'BLINKIT' as marketplace,
      'BLINKIT' AS CHANNEL,
      'BLINKIT' as SOURCE,
      ORDER_ID,
      ORDER_ID AS reference_code,
      NULL AS PHONE,
      NULL AS NAME,
      NULL AS EMAIL,
      timestamp(Order_Date) AS SHIPPING_LAST_UPDATE_DATE,
     cast(commonsku as string) as SKU,
      PRODUCT_ID,
      PRODUCT_NAME,
      'INR' as CURRENCY,
      CITY,
      State,
      Order_Status,
      CAST(order_date AS DATE) AS Order_Date,
      CAST(order_date AS datetime) Order_Time,
      QUANTITY,
      IFNULL(Gross_Amount, 0) - IFNULL(tax, 0) AS gross_sales_before_tax,
      null AS DISCOUNT,
      TAX,
      cast(null as float64) as SHIPPING_PRICE,
      SELLING_PRICE AS SELLING_PRICE,
      UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS,
      cast(null as string) AS SHIPPING_STATUS,
      cast(null as string) AS FINAL_SHIPPING_STATUS,
      CONCAT(ORDER_ID, '-', PRODUCT_ID) AS SALEORDERITEMCODE,
      CONCAT(ORDER_ID, '-', PRODUCT_ID) AS SALES_ORDER_ITEM_ID,
      cast(null as string) AS AWB,
      cast(null as string) as Payment_Gateway,
      cast(null as string) as Payment_Mode,
      cast(null as string) AS COURIER,
      cast(null as date) AS DISPATCH_DATE,
      cast(null as date) AS DELIVERED_DATE,
      null AS DELIVERED_STATUS,
      case when quantity < 0 then 1 else 0 end as RETURN_FLAG,
      case when quantity < 0 then cast(quantity as int64) else 0 end as  returned_quantity,
      case when quantity < 0 then selling_price else 0 end AS returned_sales,
      null as cancelled_quantity,
      null AS NEW_CUSTOMER_FLAG,
      NULL AS ACQUISITION_PRODUCT,
      null AS Days_in_Shipment,
      NULL AS ACQUISITION_DATE,
      upper(cast(commonsku as string)) AS SKU_CODE,
      cast(PRODUCT_NAME as string) AS PRODUCT_NAME_FINAL,
      cast(null as string) AS PRODUCT_CATEGORY,
      cast(null as string) AS PRODUCT_SUB_CATEGORY,
      commonsku,
      concat('BLINKIT - ',upper(city)) AS WAREHOUSE,
      null AS pincode,
      cast(null as string) as source_pincode,
      null as discount_codes,
      null as shipping_rate,
      null as type,
      'BLINKIT' as data_source

  FROM maplemonk.Hyuman_Blinkit_Fact_items

union all

select 
cast(NULL AS string) customer_id,
marketplace as Shop_name,
marketplace as marketplace,
marketplace as CHANNEL,
SOURCE,
b.order_id,
reference_code,
phone,
name,
email,
cast(SHIPPING_LAST_UPDATE_DATE as timestamp) SHIPPING_LAST_UPDATE_DATE,
sku,
product_id,
product_name,
currency,
city,
state,
ORDER_STATUS,
CAST(order_date AS DATE) AS Order_Date,
CAST(order_date AS datetime) Order_Time,
SUBORDER_QUANTITY as quantity,
IFNULL(b.SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax,
discount,
tax,
shipping_price,
b.SELLING_PRICE,
sale_order_status,
b.shipping_status,
final_shipping_status,
saleOrderItemCode,
SALES_ORDER_ITEM_ID,
AWB,
payment_method,
payment_mode,
courier,
Dispatch_date,
Delivered_Date,
CASE 
    WHEN UPPER(FINAL_SHIPPING_STATUS) IN ('DELIVERED') THEN 1 
END AS DELIVERED_STATUS,
RETURN_FLAG,
return_quantity AS returned_quantity,
CASE WHEN return_flag = 1 THEN CAST(b.selling_price AS FLOAT64) 
END AS returned_sales,
CASE WHEN LOWER(order_status) IN ('cancelled') THEN CAST(suborder_quantity AS INT64) 
END AS cancelled_quantity,
cast(null as string) new_customer_flag,
acquisition_product,
days_in_shipment,
acquisition_date,
sku as sku_code,
PRODUCT_NAME_FINAL,
PRODUCT_CATEGORY,
PRODUCT_SUB_CATEGORY,
commonsku,
UPPER(warehouse_name) AS warehouse,
pincode ,
null as source_pincode,
null discount_codes,
case when upper(b.marketplace) like '%MYNTRA%' then (m.selling_price - b.selling_price) else shipping_rate end as shipping_rate,
type,
'ESHOPBOX' as data_source 
from hyuman-wh.maplemonk.hyuman_ESHOPBOX_fact_items b

LEFT JOIN (
      SELECT * 
      FROM (
          SELECT 
              UPPER(Shipping_status) AS shipping_status,
              UPPER(mapped_status) AS final_shipping_status,
              ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
          FROM hyuman-wh.Maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shippingpackagestatus, b.order_status)) = LOWER(ShipMap.shipping_status)

left join (select order_id,order_line_id,selling_price
          from Maplemonk.Hyuman_Myntra_Orders_Fact_Items
          qualify row_number() over (partition by order_id,order_line_id order by 1 desc)=1) m
    on m.order_id = b.order_id and cast(m.order_line_id as string) = split(b.saleOrderItemCode,'-')[offset(0)]

where lower(marketplace) like any ('%flipkart%','%ajio%','%myntra%','%amazon%')
and b.saleOrderItemCode not in (select distinct saleOrderItemCode from hyuman-wh.maplemonk.hyuman_ESHOPBOX_returns_fact_items)

union all

select 
cast(NULL AS string) customer_id,
marketplace as Shop_name,
marketplace as marketplace,
marketplace as CHANNEL,
SOURCE,
b.order_id,
reference_code,
phone,
name,
email,
cast(SHIPPING_LAST_UPDATE_DATE as timestamp) SHIPPING_LAST_UPDATE_DATE,
sku,
product_id,
product_name,
currency,
city,
state,
ORDER_STATUS,
CAST(order_date AS DATE) AS Order_Date,
CAST(order_date AS datetime) Order_Time,
SUBORDER_QUANTITY as quantity,
IFNULL(b.SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax,
discount,
tax,
shipping_price,
b.SELLING_PRICE,
sale_order_status,
b.shipping_status,
final_shipping_status,
saleOrderItemCode,
SALES_ORDER_ITEM_ID,
AWB,
payment_method,
payment_mode,
courier,
Dispatch_date,
Delivered_Date,
CASE 
    WHEN UPPER(FINAL_SHIPPING_STATUS) IN ('DELIVERED') THEN 1 
END AS DELIVERED_STATUS,
RETURN_FLAG,
return_quantity AS returned_quantity,
CASE WHEN return_flag = 1 THEN CAST(b.selling_price AS FLOAT64) 
END AS returned_sales,
CASE WHEN LOWER(order_status) IN ('cancelled') THEN CAST(suborder_quantity AS INT64) 
END AS cancelled_quantity,
cast(null as string) new_customer_flag,
acquisition_product,
days_in_shipment,
acquisition_date,
sku as sku_code,
PRODUCT_NAME_FINAL,
PRODUCT_CATEGORY,
PRODUCT_SUB_CATEGORY,
commonsku,
UPPER(warehouse_name) AS warehouse,
pincode ,
null as source_pincode,
null discount_codes,
case when upper(b.marketplace) like '%MYNTRA%' then (m.selling_price - b.selling_price) else shipping_rate end as shipping_rate,
type,
'ESHOPBOX' AS DATA_SOURCE
from hyuman-wh.maplemonk.hyuman_ESHOPBOX_returns_fact_items b

LEFT JOIN (
      SELECT * 
      FROM (
          SELECT 
              UPPER(Shipping_status) AS shipping_status,
              UPPER(mapped_status) AS final_shipping_status,
              ROW_NUMBER() OVER (PARTITION BY LOWER(shipping_Status) ORDER BY 1) AS rw
          FROM hyuman-wh.Maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shippingpackagestatus, b.order_status)) = LOWER(ShipMap.shipping_status)

left join (select order_id,order_line_id,selling_price
          from Maplemonk.Hyuman_Myntra_Orders_Fact_Items
          qualify row_number() over (partition by order_id,order_line_id order by 1 desc)=1) m
    on m.order_id = b.order_id and cast(m.order_line_id as string) = split(b.saleOrderItemCode,'-')[offset(0)]

where lower(marketplace) like any ('%flipkart%','%ajio%','%myntra%','%amazon%')
;


CREATE OR REPLACE TABLE hyuman-wh.Maplemonk.Final_customerID AS    
        WITH new_phone_numbers AS (
            SELECT 
                phone, 
                contact_num,
                19700000000 + ROW_NUMBER() OVER (ORDER BY contact_num ASC) AS maple_monk_id
            FROM (
                SELECT DISTINCT 
                    RIGHT(REGEXP_REPLACE(phone, '[^a-zA-Z0-9]+', ''), 10) AS contact_num, 
                    phone
                FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated_intermediate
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
                        FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated_intermediate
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

CREATE OR REPLACE TABLE hyuman-wh.Maplemonk.hyuman_sales_consolidated AS
SELECT 
    COALESCE(m.maple_monk_id_phone, d.maple_monk_id) AS customer_id_final,
    MIN(order_date) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS acquisition_date, 
    MIN(CASE WHEN LOWER(order_status) NOT IN ('cancelled') THEN order_date END) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS first_complete_order_date,
    sum(ifnull(quantity, 0)) over(partition by reference_code order by 1) Order_Quantity,
    m.*
FROM (
    SELECT
        c.maple_monk_id AS maple_monk_id_phone,
        o.*   
    FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated_intermediate o
    LEFT JOIN (
        SELECT * 
        FROM (
            SELECT 
                contact_num AS phone,
                maple_monk_id, 
                ROW_NUMBER() OVER (PARTITION BY contact_num ORDER BY maple_monk_id ASC) AS magic 
            FROM hyuman-wh.Maplemonk.Final_customerID
        ) 
        WHERE magic = 1 
    ) c ON c.phone = RIGHT(REGEXP_REPLACE(o.phone, '[^a-zA-Z0-9]+', ''), 10)
) m
LEFT JOIN (
    SELECT DISTINCT 
        maple_monk_id, 
        email 
    FROM hyuman-wh.Maplemonk.Final_customerID 
    WHERE contact_num IS NULL 
) d ON d.email = m.email
;


ALTER TABLE hyuman-wh.Maplemonk.hyuman_sales_consolidated 
    DROP COLUMN IF EXISTS new_customer_flag,
    DROP COLUMN IF EXISTS acquisition_product;

ALTER TABLE hyuman-wh.Maplemonk.hyuman_sales_consolidated
    ADD COLUMN new_customer_flag STRING,
    ADD COLUMN new_customer_flag_month STRING,
    ADD COLUMN acquisition_product STRING,
    ADD COLUMN acquisition_channel STRING,
    ADD COLUMN acquisition_marketplace STRING;

UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated AS A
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
    FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated 
    
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw =1;


UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated
SET new_customer_flag = 
    CASE  
        WHEN new_customer_flag IS NULL AND (LOWER(order_status) IS NULL OR LOWER(order_status) NOT IN ('cancelled')) THEN 'New'
        WHEN new_customer_flag IS NULL AND LOWER(order_status) IN ('cancelled') THEN 'Yet to make completed order'
        ELSE new_customer_flag 
    END
    WHERE new_customer_flag IS NULL;

UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated AS A  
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
    FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw=1;

UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated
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
                FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated 
            ) AS res  
            where rw =1
        )
WHERE order_date = firstOrderDate;

UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated AS a  
SET a.acquisition_channel = b.channel
FROM temp_source_1 AS b  
WHERE a.customer_id_final = b.customer_id_final;

UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated AS a  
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
        FROM  hyuman-wh.Maplemonk.hyuman_sales_consolidated 
        )res  
WHERE order_date=firstorderdate and rw=1;

UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated AS A  
SET A.acquisition_product = B.product_name_final  
FROM (
    SELECT *
    FROM temp_product_1 
) AS B  
WHERE A.customer_id_final = B.customer_id_final;


UPDATE hyuman-wh.Maplemonk.hyuman_sales_consolidated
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


CREATE TABLE IF NOT EXISTS hyuman-wh.Maplemonk.hyuman_easyecom_returns_intermediate (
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

CREATE OR REPLACE TABLE hyuman-wh.Maplemonk.hyuman_easyecom_returns_fact_items AS
SELECT 
    IFNULL(FE.Source, 'NA') AS Marketing_CHANNEL,
    FR.*
FROM hyuman-wh.Maplemonk.hyuman_easyecom_returns_intermediate FR
LEFT JOIN (
    SELECT DISTINCT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        Source 
    FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE;

CREATE TABLE IF NOT EXISTS hyuman-wh.Maplemonk.hyuman_unicommerce_returns_intermediate  (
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

CREATE OR REPLACE TABLE hyuman-wh.Maplemonk.hyuman_unicommerce_returns_fact_items AS
SELECT 
    IFNULL(FE.channel, 'NA') AS Marketing_CHANNEL,
    FE.quantity AS RETURNED_QUANTITY,
    FE.selling_price AS TOTAL_RETURN_AMOUNT,
    FE.tax AS RETURN_TAX,
    FE.selling_price - FE.tax AS RETURN_AMOUNT_WITHOUT_TAX,
    FR.*
FROM (select * from hyuman-wh.Maplemonk.hyuman_unicommerce_returns_intermediate where return_display_code is not null) FR
LEFT JOIN (
    SELECT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        SALEORDERITEMCODE, 
        channel, 
        Source, 
        SUM(quantity) AS quantity, 
        SUM(selling_price) AS Selling_price, 
        SUM(tax) AS tax 
    FROM hyuman-wh.Maplemonk.hyuman_sales_consolidated 
    GROUP BY REFERENCE_CODE, SALEORDERITEMCODE, channel, Source
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE AND FR.return_saleOrderItemCode = FE.SALEORDERITEMCODE;



CREATE OR REPLACE TABLE hyuman-wh.Maplemonk.hyuman_returns_consolidated AS

SELECT 
    UPPER(fr.MARKETPLACE) AS Marketplace,
    cast(RETURN_COMPLETE_DATE as datetime) AS RETURN_DATE,
    cast(order_date as date) as order_date,
    UPPER(Marketing_CHANNEL) AS Marketing_channel,
    SUM(RETURNED_QUANTITY) AS TOTAL_RETURNED_QUANTITY,
    SUM(TOTAL_RETURN_AMOUNT) AS TOTAL_RETURN_AMOUNT,
    SUM(RETURN_TAX) AS TOTAL_RETURN_TAX,
    SUM(RETURN_AMOUNT_WITHOUT_TAX) AS TOTAL_RETURN_AMOUNT_EXCL_TAX
FROM  hyuman-wh.Maplemonk.hyuman_unicommerce_returns_fact_items fr
WHERE NOT (LOWER(fr.marketplace) LIKE ANY ('%flipkart%','%amazon%','%ajio%','%myntra%'))
GROUP BY fr.Marketplace, RETURN_COMPLETE_DATE, Marketing_channel,order_date

union all

SELECT 
    UPPER(esr.MARKETPLACE) AS Marketplace,
    cast(first_return_timestamp as datetime) AS RETURN_DATE,
    cast(order_Date as datetime) AS order_Date,
    UPPER(MARKETPLACE) AS Marketing_channel,
    SUM(ifnull(RETURN_QUANTITY,0)) AS TOTAL_RETURNED_QUANTITY,
    SUM(case when return_flag = 1 then ifnull(SELLING_PRICE,0) else 0 end) AS TOTAL_RETURN_AMOUNT,
    SUM(case when return_flag = 1 then ifnull(tax,0) else 0 end) AS TOTAL_RETURN_TAX,
    SUM(case when return_flag = 1 then (ifnull(SELLING_PRICE,0)) - (ifnull(tax,0)) else 0 end) AS TOTAL_RETURN_AMOUNT_EXCL_TAX
FROM  hyuman-wh.Maplemonk.hyuman_ESHOPBOX_returns_fact_items esr
where lower(marketplace) like any ('%flipkart%','%ajio%','%myntra%','%amazon%')
GROUP BY Marketplace, cast(first_return_timestamp as datetime), MARKETPLACE,order_date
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

                select * from maplemonk.INFORMATION_SCHEMA.TABLES
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            