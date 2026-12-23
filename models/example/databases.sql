{% set post_hook_sql %}{% raw %}
CREATE or replace TABLE asaya-data-room-487110.Maplemonk.shipment_status_mapping (
      SHIPPING_STATUS string(16777216),
      Mapped_Status string(16777216)
);

Insert INTO  asaya-data-room-487110.Maplemonk.shipment_status_mapping  values ('DELIVERED','Delivered'),('CANCELLED','Cancelled'),('DELIVERED TO ORIGIN','Returned'),('SHIPMENT CREATED','Shipment Created'),('RETURNED','Returned'),('IN TRANSIT','In Transit'),('DELIVERY DELAYED','In Transit'),('DELIVERED TO ORIGIN','RTO'),('CONFIRMED','Open'),('IN_TRANSIT','In Transit'),('RTO DELIVERED','RTO'),('CANCELED','Cancelled'),('RTO IN TRANSIT','RTO'),('REACHED AT DESTINATION HUB','In Transit'),('PICKED UP','In Transit'),('UNDELIVERED-2ND ATTEMPT','In Transit'),('RTO_OFD','RTO'),('OUT FOR DELIVERY','Out for delivery'),('RTO INITIATED','RTO'),('PICKUP EXCEPTION','Pickup Error'),('CANCELLATION REQUESTED','Pickup Error'),('READY TO SHIP','Ready to Ship'),('OUT_FOR_DELIVERY','Out for delivery'),('SHIPPED','In Transit'),('PICKUP RESCHEDULED','Pickup Error'),('UNDELIVERED-3RD ATTEMPT','In Transit'),('MISROUTED','Misrouted'),('PICKUP SCHEDULED','Pickup Error'),('UNDELIVERED-1ST ATTEMPT','In Transit'),('Not Traceble','Pickup Error'),('UNDELIVERED','In Transit'),('LOST','Lost'),('IN TRANSIT-EN-ROUTE','In Transit'),('Indian Speed Post','Indian Speed Post'),('Exception','Exception'),('Shipment Booked','Pickup Error'),('Assigned','Assigned'),('Pending','Pending'),('PrINT','PrINT'),('IN TRANSIT-AT DESTINATION HUB','In Transit'),('Upcoming','Order Yet To sync'),('RTO-In Transit','RTO'),('PICKUP ERROR','Pickup Error'),('RTO-Out for Delivery','RTO'),('RTO-Delivered','RTO'),('OUT FOR PICKUP','Pickup Error'),('RTO_NDR','RTO'),('RTO-Exception','Exception'),('Delayed','In Transit'),('IN TRANSIT-AT SOURCE HUB','In Transit'),('RTS','Underprocess'),('Manifested','Pickup Error'),('Dispatched','In Transit'),('RTO','RTO'),('Not Picked','Pickup Error'),('DAMAGED','Damaged'),('Closed','Cancelled'),('Open','Open'),('On Hold','On Hold'),('Shipped - Returned to Seller','RTO'),('Shipped - Delivered to Buyer','Delivered'),('Shipped - Picked Up','In Transit'),('Shipped - Rejected by Buyer','RTO'),('Shopify_Processed','Shopify_Processed'),('Ready to dispatch','Ready to Dispatch'),('RTO Undelivered','RTO'),('Shipment Lost','Lost'),('Shipment Error','Shipment Error'),('RTO In-Transit','RTO'),('Dispatch / RTO','RTO'),('Pending Pick-up','Pending'),('Dispatch/Intransit','In Transit'),('Dispatch /Lost and Damange','Lost'),('Dispatch /Undelivered','Undelivered'),('Non serviceable','Non Serviceable'),('Not serviceable','Non Serviceable'),('Dispatch/Delivered','Delivered'),('Refund','Refund'),('F&P','F&P'),('SHIPPED - RETURNING TO SELLER','RTO'),('SHIPPED - LOST IN TRANSIT','Lost'),('SHIPPED - DAMAGED','Damaged'),('SHIPPED - OUT FOR DELIVERY','Out for delivery');

create table if not exists asaya-data-room-487110.Maplemonk.facility_pincode(
      facility string,
      pincode string
);

create or replace table asaya-data-room-487110.Maplemonk.category_mapping (
    category string,
    final_category string
);

INSERT INTO asaya-data-room-487110.Maplemonk.category_mapping (category, final_category) values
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

CREATE OR REPLACE TABLE asaya-data-room-487110.Maplemonk.marketplace_mapping (
    marketplace STRING,
    final_marketplace STRING
);

INSERT INTO asaya-data-room-487110.Maplemonk.marketplace_mapping (marketplace, final_marketplace) VALUES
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


create or replace table  asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated_intermediate as 
    
    select 0 secondary_ordeR_type_1
        , 0 primary_ordeR_type_1
        ,b.customer_id
        ,upper(b.SHOP_NAME) SHOP_NAME
        ,upper(b.marketplace) as marketplace
        ,Upper(b.FINAL_UTM_CHANNEL) AS CHANNEL
        ,Upper(coalesce(b.source_name,b.FINAL_UTM_SOURCE)) AS SOURCE
        ,upper(b.final_utm_medium) as medium
        ,upper(final_utm_campaign) as utm_campaign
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
        ,cast(TIMESTAMP(b.ORDER_TIMESTAMP) as date) AS Order_Date_1
        ,cast(TIMESTAMP(b.ORDER_TIMESTAMP) as date) AS invoice_date_1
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
      
        ,cast(case  when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) in ('delivered','delivered to origin') 
                      then date_diff(date(b.ORDER_TIMESTAMP),date(coalesce(cast(b.shipping_status_update_date as timestamp),cast(c.shipping_last_update_date as timestamp), cast(d.shipping_last_update_date as timestamp))),day) 
                    when lower(coalesce(shipmap.final_shipping_status,b.shipping_status, c.shipping_status,d.shipping_status)) in ('in transit', 'shipment created') 
                      then date_diff(date(b.ORDER_TIMESTAMP), CURRENT_DATE(),day)
                            end as INT64) as Days_in_Shipment
      
        ,b.shopify_acquisition_date AS MARKETPLACE_ACQUISITION_DATE
        ,b.SKU_CODE
        ,UPPER(b.PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL
        ,UPPER(coalesce(cm.final_category,b.PRODUCT_CATEGORY)) PRODUCT_CATEGORY
        ,upper(b.PRODUCT_SUB_CATEGORY) PRODUCT_SUB_CATEGORY
        ,b.SKU_CODE commonsku
        ,upper(coalesce(c.warehouse_name,d.warehouse_name)) WAREHOUSE
        ,coalesce(b.pincode,d.pincode,c.pincode) as pincode
        ,coalesce(c.pickup_pincode,fa.pincode) as source_pincode
        ,b.discount_codes
        ,b.utm_term
        ,b.utm_content
        ,b.app_website_flag
        ,b.user_id
        ,b.cod_pp_flag
        ,note_attributes
        ,null as cleaned_channel_1
        ,null as customer_gstin
        ,null as sale_ordeR_item_Status
    from  asaya-data-room-487110.Maplemonk.asaya_data_room_487110_SHOPIFY_FACT_ITEMS b

    left join (select * from
                            (
                  select *
                      ,row_number()over(partition by reference_code, Marketplace_LineItem_ID order by last_update_date desc) rw
                  from  asaya-data-room-487110.Maplemonk.asaya_data_room_487110_EasyEcom_FACT_ITEMS
                            ) z
                            where z.rw = 1 and lower(marketplace) like any ('%shopify%')
                  ) c 
            on replace(b.order_name,'#','') = c.reference_code and b.LINE_ITEM_ID=c.Marketplace_LineItem_ID

    left join (select * from (select 
                                    *
                                    ,row_number() over (partition by order_id, SPLIT(saleorderitemcode, '-')[OFFSET(0)] order by shipping_last_update_date desc) rw 
                  from  MAPLEMONK.Asaya_unicommerce_fact_items where lower(marketplace) like any ('%shopify%')) 
                  where rw=1
                  ) d
        on  b.order_id=d.order_id and b.line_item_id=SPLIT(saleorderitemcode, '-')[OFFSET(0)]

        left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from asaya-data-room-487110.Maplemonk.facility_pincode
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
                from asaya-data-room-487110.Maplemonk.shipment_status_mapping
            )
            where rw = 1
        ) ShipMap
    on lower(coalesce(b.shipping_status,c.shipping_status,d.shipping_status,b.ORDER_STATUS)) = lower(ShipMap.shipping_status)
    
    LEFT JOIN asaya-data-room-487110.Maplemonk.category_mapping cm
    on upper(cm.category) = upper(b.product_category)

    UNION ALL

      SELECT 
      1 secondary_ordeR_type_1,
      1 primary_ordeR_type_1,
      cast(NULL AS string) customer_id,
      UPPER(afi.SHOP_NAME) AS Shop_name,
      'AMAZON' AS marketplace,
      'AMAZON' AS CHANNEL,
      'AMAZON' AS SOURCE,
      null as medium,
      null as utm_campaign,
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
      CAST(afi.ORDER_TIMESTAMP AS DATE) AS Order_Date_1,
      CAST(afi.ORDER_TIMESTAMP AS DATE) AS invoice_date_1,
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
      UPPER(coalesce(cm.final_Category,AFI.PRODUCT_CATEGORY)) AS PRODUCT_CATEGORY,
      UPPER(AFI.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY
      ,CAST(AFI.commonsku AS STRING) AS commonsku
      ,UPPER(coalesce(EEFI.warehouse_name, UFI.warehouse_name)) AS WAREHOUSE,
      COALESCE(AFI.pincode, UFI.pincode, EEFI.pincode) AS pincode,
      coalesce(EEFI.pickup_pincode, fa.pincode) source_pincode
      ,null as discount_codes
      ,null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'AMAZON' as cleaned_channel_1
        ,'NA' as customer_gstin
        ,null as sale_ordeR_item_Status
      
  FROM asaya-data-room-487110.Maplemonk.asaya_AMAZON_FACT_ITEMS AFI
  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_EasyEcom_FACT_ITEMS
      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%amazon%'
  ) EEFI ON AFI.Order_id = EEFI.reference_code AND AFI.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM MAPLEMONK.Asaya_unicommerce_fact_items 
          WHERE LOWER(marketplace) LIKE '%amazon%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(AFI.order_id as string) = cast(UFI.order_id as string) AND cast(AFI.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from asaya-data-room-487110.Maplemonk.facility_pincode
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
          FROM asaya-data-room-487110.Maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, afi.ORDER_STATUS)) = LOWER(ShipMap.shipping_status)

    LEFT JOIN asaya-data-room-487110.Maplemonk.category_mapping cm
    on upper(cm.category) = upper(afi.product_category)

  UNION ALL

  SELECT 
      case when upper(marketplace) in ('SHOPIFY','CRED_IMMD') then 1 else 0 end secondary_ordeR_type_1,
      case when upper(cleaned_channel) in ('FLIPKART') then 0 else 1 end primary_ordeR_type_1
      ,NULL AS customer_id
      ,UPPER(marketplace) AS shop_name
      ,UPPER(marketplace) AS marketplace
      ,UPPER(marketplace) AS CHANNEL
      ,UPPER(marketplace) AS SOURCE
      ,null as medium
      ,null as utm_campaign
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
      ,CAST(invoicedate AS DATE) AS Order_Date_1
      ,cast(invoicedate as date) invoice_Date_1
      ,CAST(ORDER_DATE AS datetime) ORDER_TIME
      ,SUBORDER_QUANTITY AS QUANTITY
      ,IFNULL(SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax
      ,DISCOUNT AS DISCOUNT
      ,TAX
      ,SHIPPING_PRICE
      ,SELLING_PRICE AS SELLING_PRICE
      ,UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS
      ,UPPER(b.shipping_status) AS SHIPPING_STATUS
      ,UPPER(COALESCE(shipmap.final_shipping_status, b.shipping_status)) AS FINAL_SHIPPING_STATUS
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
          WHEN return_flag = 1 THEN CAST(suborder_quantity AS INT64) 
      END AS returned_quantity
      ,CASE 
          WHEN return_flag = 1 THEN CAST(selling_price AS FLOAT64) 
      END AS returned_sales
      ,CASE 
          WHEN return_flag = 0 AND LOWER(order_status) IN ('cancelled') THEN CAST(suborder_quantity AS INT64) 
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
      ,UPPER(coalesce(cm.final_category,b.Product_Category)) AS PRODUCT_CATEGORY
      ,null AS PRODUCT_SUB_CATEGORY
      ,b.commonsku
      ,UPPER(warehouse_name) AS warehouse
      ,b.pincode
      ,fa.pincode source_pincode
      ,null discount_codes
      ,null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,case when marketplace = 'SHOPIFY' then 'SHOPIFY' 
              when lower(marketplace) = 'cred_immd' then 'CRED'
              else upper(cleaned_channel) end cleaned_channel_1
        ,case when upper(marketplace) in ('SHOPIFY','CRED_IMMD','MYNTRAPPMP') then 'NA' else customer_gstin end as customer_gstin
        ,sale_ordeR_item_Status
  FROM 

  (select * from 
    asaya-data-room-487110.maplemonk.unicommerce_b2b_sales_report_fact_items
    where marketplace in ('CUSTOM_B2B_Jammu', 'B2B_CUSTOM', 'CUSTOM_B2B NEW','CUSTOM_GT' 'CRED_IMMD', 'SHOPIFY')
    and invoice_code  != '' ) b

  left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from asaya-data-room-487110.Maplemonk.facility_pincode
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
          FROM asaya-data-room-487110.Maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shipping_status, b.order_status)) = LOWER(ShipMap.shipping_status)
  
  LEFT JOIN asaya-data-room-487110.Maplemonk.category_mapping cm
    on upper(cm.category) = upper(b.product_category)

 union all

  SELECT
    1 secondary_ordeR_type_1,
    0 primary_ordeR_type_1,
    CAST(NULL AS string) AS customer_id,
    NULL AS Shop_name,
    'RK WORLDINFOCOM PRIVATE LIMITED' marketplace,
    'RK WORLDINFOCOM PRIVATE LIMITED' CHANNEL,
    SOURCE,
    null as medium,
    null as utm_campaign,
    ORDER_ID,
    reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    NULL AS SHIPPING_LAST_UPDATE_DATE,
    NULL AS SKU,
    asin AS PRODUCT_ID,
    NULL AS PRODUCT_NAME,
    NULL AS CURRENCY,
    NULL AS CITY,
    NULL AS State,
    NULL AS Order_Status,
    CAST(startTime AS DATE) AS Order_Date_1,
    CAST(startTime AS DATE) AS invoice_Date_1,
    CAST(startTime AS DATE) AS Order_Time,
    Ordered_Units AS QUANTITY,
    Ordered_Revenue AS GROSS_SALES_BEFORE_TAX,
    null AS DISCOUNT,
    NULL AS TAX,
    NULL AS SHIPPING_PRICE,
    (ifnull(Ordered_Revenue,0) - ifnull(returned_revenue,0))*1.18 AS SELLING_PRICE,
    NULL AS OMS_order_status,
    NULL AS SHIPPING_STATUS,
    NULL AS FINAL_SHIPPING_STATUS,
    SALEORDERITEMCODE,
    SALES_ORDER_ITEM_ID,
    NULL AS AWB,
    NULL AS Payment_Gateway,
    NULL AS Payment_Mode,
    NULL AS COURIER,
    NULL AS DISPATCH_DATE,
    CAST(endTime AS DATE) AS DELIVERED_DATE,
    NULL AS DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS Days_in_Shipment,
    NULL AS ACQUISITION_DATE,
    ASIN AS SKU_CODE,
    null as product_name_final,
    null as product_category,
    null as product_sub_category,
    NULL AS commonsku,
    NULL AS WAREHOUSE,
    NULL AS pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
    null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'RK WORLDINFOCOM PRIVATE LIMITED' as cleaned_channel_1
        ,null as customer_gstin
        ,null as sale_ordeR_item_Status

FROM MAPLEMONK.asaya_AMAZON_VENDOR_PARTNER_SALES

union all

SELECT
  1 secondary_ordeR_type_1,
    0 primary_ordeR_type_1,
  NULL AS customer_id,
  NULL AS SHOP_NAME,
  'ZEPTO' AS marketplace,
  'ZEPTO' AS CHANNEL,
  'ZEPTO' AS SOURCE,
  null as medium,
  null as utm_campaign,
  order_item AS ORDER_ID,
  NULL AS reference_code,
  NULL AS PHONE,
  NULL AS NAME,
  NULL AS EMAIL,
  NULL AS SHIPPING_LAST_UPDATE_DATE,
  CAST(SKU_number AS STRING) AS SKU,
  NULL AS PRODUCT_ID,
  CAST(product_name AS STRING) PRODUCT_NAME,
  NULL AS CURRENCY,
  UPPER(City) AS CITY,
  NULL AS State,
  NULL AS ORDER_STATUS,
  CAST(Order_Date AS DATE) AS Order_Date_1,
  CAST(Order_Date AS DATE) AS invoice_Date_1,
  NULL AS Order_Time,
  CAST(quantity AS INT64)AS QUANTITY,
  CAST(Selling_Price AS FLOAT64) AS GROSS_SALES_BEFORE_TAX,
  (cast(MRP AS INT64) - Selling_Price) AS DISCOUNT,
  NULL AS TAX,
  NULL AS SHIPPING_PRICE,
  CAST(Selling_Price AS FLOAT64) AS SELLING_PRICE,
  NULL AS OMS_order_status,
  NULL AS SHIPPING_STATUS,
  NULL AS FINAL_SHIPPING_STATUS,
  NULL AS SALEORDERITEMCODE,
  NULL AS SALES_ORDER_ITEM_ID,
  NULL AS AWB,
  NULL AS PAYMENT_GATEWAY,
  NULL AS PAYMENT_MODE,
  NULL AS COURIER,
  NULL AS DISPATCH_DATE,
  NULL AS DELIVERED_DATE,
  NULL AS DELIVERED_STATUS,
  NULL AS RETURN_FLAG,
  NULL AS returned_quantity,
  NULL AS returned_sales,
  NULL AS cancelled_quantity,
  NULL AS NEW_CUSTOMER_FLAG,
  NULL AS ACQUISITION_PRODUCT,
  NULL AS DAYS_IN_SHIPMENT,
  NULL AS ACQUISITION_DATE,
  CAST(SKU_number AS STRING) AS SKU_CODE,
  PRODUCT_NAME AS PRODUCT_NAME_FINAL,
  UPPER(SKU_Category) AS PRODUCT_CATEGORY,
  UPPER(SKU_sub_Category) AS PRODUCT_SUB_CATEGORY,
  NULL AS commonsku,
  NULL AS WAREHOUSE,
  NULL AS pincode,
  NULL AS source_pincode,
  NULL AS discount_codes,
  null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'ZEPTO' as cleaned_channel_1
        ,null as customer_gstin
        ,null as sale_ordeR_item_Status

FROM maplemonk.asaya_zepto_fact_items

union all

SELECT 
    1 secondary_ordeR_type_1,
    0 primary_ordeR_type_1,
    cast(NULL AS string) customer_id,
    'SWIGGYINSTAMART' AS shop_name,
    'SWIGGYINSTAMART' AS marketplace,
    'SWIGGYINSTAMART' AS CHANNEL,
    'SWIGGYINSTAMART' AS SOURCE,
    null as medium,
    null as utm_campaign,
    Order_ID AS ORDER_ID,
    Order_ID AS reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    NULL AS SHIPPING_LAST_UPDATE_DATE,
    item_code AS SKU,
    NULL AS PRODUCT_ID,
    NULL AS PRODUCT_NAME,
    NULL AS CURRENCY,
    UPPER(CITY) AS city,
    NULL AS State,
    'DELIVERED' AS order_status,
    CAST(Order_Date AS DATE) AS Order_Date_1,
    CAST(Order_Date AS DATE) AS invoice_Date_1,
    CAST(Order_Date AS DATETIME) AS Order_Time,
    Quantity  AS QUANTITY,
    selling_price AS gross_sales_before_tax,
    NULL AS DISCOUNT,
    CAST(NULL AS FLOAT64) AS TAX,
    NULL AS SHIPPING_PRICE,
    selling_price AS SELLING_PRICE,
    NULL AS OMS_ORDER_STATUS,
    NULL AS SHIPPING_STATUS,
    NULL AS FINAL_SHIPPING_STATUS,
    Order_ID AS SALEORDERITEMCODE,
    Order_ID AS SALES_ORDER_ITEM_ID,
    CAST(NULL AS STRING) AS AWB,
    NULL AS payment_gateway,
    CAST(NULL AS STRING) AS payment_mode,
    NULL AS COURIER,
    NULL AS DISPATCH_DATE,
    NULL AS delivered_date,
    CAST(NULL AS INT64) AS DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    CAST(NULL AS INT64) AS cancelled_quantity,
    NULL AS NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    CAST(NULL AS INT64) AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    NULL AS sku_code,
    null as product_name,
    PRODUCT_CATEGORY,
    product_sub_category,
    NULL AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
    null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'SWIGGYINSTAMART' as cleaned_channel_1
        ,null as customer_gstin
        ,null as sale_ordeR_item_Status
    FROM Maplemonk.asaya_SWIGGY_SALES_FACT_ITEMS

union all

 select
      1 secondary_ordeR_type_1,
        1 primary_ordeR_type_1,
      cast(NULL AS string) customer_id,
      upper(fi.Shop_name) AS Shop_name,
      'FLIPKART' AS marketplace,
      'FLIPKART' AS CHANNEL,
      'FLIPKART' AS SOURCE,
      null as medium,
      null as utm_campaign,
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
      CAST(fi.buyer_invoice_date AS DATE) AS Order_Date_1,
      CAST(fi.buyer_invoice_date AS DATE) AS invoice_Date_1,
      CAST(fi.buyer_invoice_date AS datetime) Order_Time,
      fi.QUANTITY,
      (fi.line_item_sales - fi.tax) as GROSS_SALES_BEFORE_TAX,
      fi.DISCOUNT AS DISCOUNT,
      fi.TAX,
      fi.SHIPPING_PRICE,
      CASE WHEN fi.is_refund = 1 THEN -1 ELSE 1 END
            * (IFNULL(fi.total_sales,0) + IFNULL(fi.shipping_price,0))  AS SELLING_PRICE,
      UPPER(fi.order_item_status) AS OMS_order_status,
      UPPER(fi.order_item_status) AS SHIPPING_STATUS,
      UPPER(COALESCE(fi.order_item_status,shipmap.final_shipping_status, UFI.shipping_status)) AS FINAL_SHIPPING_STATUS,
      line_item_id AS SALEORDERITEMCODE,
      line_item_id AS SALES_ORDER_ITEM_ID,
      fi.fk_awb AS AWB,
      NULL AS Payment_Gateway,
      UPPER(coalesce(fi.payment_mode,UFI.payment_mode)) AS Payment_Mode,
      UPPER(coalesce(fi.courier,UFI.courier)) AS COURIER,
      cast(fi.dispatch_date as datetime) AS DISPATCH_DATE,
      cast(fi.delivery_date as datetime) AS DELIVERED_DATE,
      CASE 
          WHEN LOWER(COALESCE(fi.order_item_status,shipmap.final_shipping_status, UFI.shipping_status)) = 'delivered' THEN 1 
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
          WHEN LOWER(COALESCE(fi.order_item_status,shipmap.final_shipping_status,UFI.shipping_status)) IN ('delivered', 'delivered to origin') THEN 
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(fi.ORDER_date AS DATE), DAY)
          WHEN LOWER(COALESCE(fi.order_item_status,shipmap.final_shipping_status, UFI.shipping_status)) IN ('in transit', 'shipment created') THEN 
              DATE_DIFF(CAST(CURRENT_DATE() AS DATE), CAST(fi.ORDER_date AS DATE), DAY)
      END AS Days_in_Shipment,
      NULL AS ACQUISITION_DATE,
      COALESCE(fi.SKU, UFI.PRODUCT_ID) AS SKU_CODE,
      UPPER(fi.PRODUCT_NAME) AS PRODUCT_NAME_FINAL,
      UPPER(fi.CATEGORY) AS PRODUCT_CATEGORY,
      cast(null as string) AS PRODUCT_SUB_CATEGORY,
      fi.sku as commonsku,
      UPPER(fi.warehouse_id) AS WAREHOUSE,
      COALESCE(fi.pincode, UFI.pincode) AS pincode,
      fa.pincode source_pincode,
      cast(null as string) as discount_codes,
      null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'FLIPKART' as cleaned_channel_1
        ,null as customer_gstin
        ,null as sale_ordeR_item_Status

from maplemonk.asaya_flipkart_fact_items fi

LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM  MAPLEMONK.asaya_data_room_487110_EasyEcom_FACT_ITEMS

      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%flipkart%'
  ) EEFI ON fi.Order_id = EEFI.reference_code AND fi.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM  MAPLEMONK.Asaya_unicommerce_fact_items 

          WHERE LOWER(marketplace) LIKE '%flipkart%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(fi.order_id as string) = cast(UFI.order_id as string) AND cast(fi.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from  Maplemonk.facility_pincode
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
          FROM  Maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, fi.ORDER_item_STATUS)) = LOWER(ShipMap.shipping_status)


  union all

  SELECT 
  1 secondary_ordeR_type_1,
    0 primary_ordeR_type_1,
    NULL AS customer_id,
    'BLINKIT' AS shop_name,
    'BLINKIT' AS marketplace,
    'BLINKIT' AS CHANNEL,
    'BLINKIT' AS SOURCE,
    null as medium,
      null as utm_campaign,
    ORDER_ID,
    order_id AS reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    NULL AS SHIPPING_LAST_UPDATE_DATE,
    product_id AS SKU,
    product_id PRODUCT_ID,
    PRODUCT_NAME,
    NULL AS CURRENCY,
    city city_raw,
    NULL AS State_raw,
    'DELIVERED' AS order_status,
    order_date Order_Date_1,
    order_date invoice_Date_1,
    CAST(Order_Date AS DATETIME) AS Order_Time,
    QUANTITY,
    null AS gross_sales_before_tax,
    NULL AS DISCOUNT,
    NULL AS TAX,
    NULL AS SHIPPING_PRICE,
    mrp*0.85 SELLING_PRICE,
    NULL AS OMS_ORDER_STATUS,
    NULL AS SHIPPING_STATUS,
    NULL AS FINAL_SHIPPING_STATUS,
    NULL AS SALEORDERITEMCODE,
    NULL AS SALES_ORDER_ITEM_ID,
    NULL AS AWB,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    'BlinkIt' AS COURIER,
    Order_Date AS DISPATCH_DATE,
    Order_Date AS delivered_date,
    null AS DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    product_id AS sku_code,
    product_name PRODUCT_NAME_FINAL,
    null PRODUCT_CATEGORY,
    null PRODUCT_SUB_CATEGORY,
    product_id,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
   null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'BLINKIT' as cleaned_channel_1
        ,null as customer_gstin
        ,null as sale_ordeR_item_Status
    FROM MapleMonk.Asaya_Blinkit_Fact_items

  UNION ALL

   SELECT
    1 as secondary_order_type_1,
    1 as primary_order_type_1,
    NULL AS customer_id,
    shop_name,
    marketplace,
    CHANNEL,
    SOURCE,
    null as medium,
    null as utm_campaign,
    Order_id AS ORDER_ID,
    Order_id AS reference_code,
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
    CAST(created_date AS DATE) AS Order_Date_1,
    CAST(created_date AS DATE) AS invoice_Date_1,
    CAST(created_date AS DATETIME) AS ORDER_TIME,
    QUANTITY,
    IFNULL(SELLING_PRICE, 0) - IFNULL(tax_recovery, 0) AS gross_sales_before_tax,
    DISCOUNT AS DISCOUNT,
    tax_recovery AS TAX,
    shipping_charge AS SHIPPING_PRICE,
    SELLING_PRICE AS SELLING_PRICE,
    UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS,
    UPPER(order_status) AS SHIPPING_STATUS,
    UPPER(order_status) AS FINAL_SHIPPING_STATUS,
    NULL AS SALEORDERITEMCODE,
    NULL AS SALES_ORDER_ITEM_ID,
    NULL AWB,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    courier_code AS COURIER,
    CAST(shipped_date AS DATE) AS DISPATCH_DATE,
    CAST(delivered_date AS DATE) AS delivered_date,
    CASE WHEN UPPER(order_status) IN ('DELIVERED') THEN 1 
      END  AS  DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL  AS cancelled_quantity,
    NULL AS  NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    myntra_sku_code AS sku_code,
    PRODUCT_NAME AS  PRODUCT_NAME_FINAL,
    PRODUCT_CATEGORY,
    NULL AS PRODUCT_SUB_CATEGORY,
    NULL AS commonsku,
    CAST(seller_warehouse_id AS STRING) AS warehouse,
    zipcode pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
    null as utm_term,
    null as utm_content,
    null as app_website_flag,
    null as user_id,
    null as cod_pp_flag,
    null as note_attributes,
    'MYNTRA' as cleaned_channel_1,
    null as customer_gstin
    ,null as sale_ordeR_item_Status
 
  FROM Maplemonk.Asaya_Myntra_Orders_Fact_Items

  union all

   SELECT
    1 as secondary_order_type_1,
    0 as primary_order_type_1,
    NULL AS customer_id,
    upper(platform) as shop_name,
    upper(platform) as marketplace,
    upper(platform) as CHANNEL,
    upper(platform) as SOURCE,
    null as medium,
    null as utm_campaign,
    Order_id AS ORDER_ID,
    Order_id AS reference_code,
    NULL AS PHONE,
    NULL AS NAME,
    NULL AS EMAIL,
    null AS SHIPPING_LAST_UPDATE_DATE,
    SKU_NAME AS SKU,
    CAST(sku_code AS STRING) AS PRODUCT_ID,
    PRODUCT_NAME_FINAL AS PRODUCT_NAME,
    NULL AS CURRENCY,
    null AS city,
    null AS State,
    'DELIVERED' AS order_status,
    CAST(order_date AS DATE) AS Order_Date_1,
    CAST(order_date AS DATE) AS Invoice_Date_1,
    CAST(order_date AS DATETIME) AS ORDER_TIME,
    QUANTITY,
    SELLING_PRICE AS gross_sales_before_tax,
    (cast(MRP AS INT64) - Selling_Price) AS DISCOUNT,
    null AS TAX,
    null AS SHIPPING_PRICE,
    SELLING_PRICE AS SELLING_PRICE,
    null AS OMS_ORDER_STATUS,
    null AS SHIPPING_STATUS,
    null AS FINAL_SHIPPING_STATUS,
    NULL AS SALEORDERITEMCODE,
    NULL AS SALES_ORDER_ITEM_ID,
    NULL AWB,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    null AS COURIER,
    null AS DISPATCH_DATE,
    null AS delivered_date,
    null as  DELIVERED_STATUS,
    NULL AS RETURN_FLAG,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS  NEW_CUSTOMER_FLAG,
    NULL AS ACQUISITION_PRODUCT,
    NULL AS days_in_shipment,
    NULL AS ACQUISITION_DATE,
    sku_code,
    PRODUCT_NAME_FINAL as PRODUCT_NAME,
    PRODUCT_CATEGORY,
    SUB_CATEGORY AS PRODUCT_SUB_CATEGORY,
    NULL AS commonsku,
    CAST(seller_code AS STRING) AS warehouse,
    null as pincode,
    NULL AS source_pincode,
    NULL AS discount_codes,
    null as utm_term,
    null as utm_content,
    null as app_website_flag,
    null as user_id,
    null as cod_pp_flag,
    null as note_attributes,
    'NYKAA' as cleaned_channel_1,
    null as customer_gstin
    ,null as sale_ordeR_item_Status
 
  FROM `Maplemonk.asaya_nykaa_sales_fact_items`  


  
    UNION ALL

      SELECT 
      1 secondary_ordeR_type_1,
      1 primary_ordeR_type_1,
      cast(NULL AS string) customer_id,
      UPPER(afi.SHOP_NAME) AS Shop_name,
      'AMAZON USA' AS marketplace,
      'AMAZON USA' AS CHANNEL,
      'AMAZON USA' AS SOURCE,
      null as medium,
      null as utm_campaign,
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
      CAST(afi.ORDER_TIMESTAMP AS DATE) AS Order_Date_1,
      CAST(afi.ORDER_TIMESTAMP AS DATE) AS invoice_date_1,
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
      UPPER(coalesce(cm.final_Category,AFI.PRODUCT_CATEGORY)) AS PRODUCT_CATEGORY,
      UPPER(AFI.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY
      ,CAST(AFI.commonsku AS STRING) AS commonsku
      ,UPPER(coalesce(EEFI.warehouse_name, UFI.warehouse_name)) AS WAREHOUSE,
      COALESCE(AFI.pincode, UFI.pincode, EEFI.pincode) AS pincode,
      coalesce(EEFI.pickup_pincode, fa.pincode) source_pincode
      ,null as discount_codes
      ,null as utm_term
      ,null as utm_content
      ,null as app_website_flag
        ,null as user_id
        ,null as cod_pp_flag
        ,null as note_attributes
        ,'AMAZON USA' as cleaned_channel_1
        ,'NA' as customer_gstin
        ,null as sale_ordeR_item_Status
      
  FROM asaya-data-room-487110.Maplemonk.asaya_AMAZON_USA_FACT_ITEMS AFI
  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_EasyEcom_FACT_ITEMS
      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%amazon%'
  ) EEFI ON AFI.Order_id = EEFI.reference_code AND AFI.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM MAPLEMONK.Asaya_unicommerce_fact_items 
          WHERE LOWER(marketplace) LIKE '%amazon%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(AFI.order_id as string) = cast(UFI.order_id as string) AND cast(AFI.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from asaya-data-room-487110.Maplemonk.facility_pincode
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
          FROM asaya-data-room-487110.Maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, afi.ORDER_STATUS)) = LOWER(ShipMap.shipping_status)

    LEFT JOIN asaya-data-room-487110.Maplemonk.category_mapping cm
    on upper(cm.category) = upper(afi.product_category)

;


CREATE OR REPLACE TABLE asaya-data-room-487110.Maplemonk.Final_customerID AS    
        WITH new_phone_numbers AS (
            SELECT 
                phone, 
                contact_num,
                19700000000 + ROW_NUMBER() OVER (ORDER BY contact_num ASC) AS maple_monk_id
            FROM (
                SELECT DISTINCT 
                    RIGHT(REGEXP_REPLACE(phone, '[^a-zA-Z0-9]+', ''), 10) AS contact_num, 
                    phone
                FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated_intermediate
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
                        FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated_intermediate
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

CREATE OR REPLACE TABLE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated AS
SELECT 
    mm.final_marketplace,
    COALESCE(m.maple_monk_id_phone, d.maple_monk_id) AS customer_id_final,
    MIN(Order_Date_1) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS acquisition_date, 
    MIN(CASE WHEN LOWER(order_status) NOT IN ('cancelled') THEN Order_Date_1 END) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS first_complete_order_date,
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

    m.*
FROM (
    SELECT
        c.maple_monk_id AS maple_monk_id_phone,
        o.*   
    FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated_intermediate o
    LEFT JOIN (
        SELECT * 
        FROM (
            SELECT 
                contact_num AS phone,
                maple_monk_id, 
                ROW_NUMBER() OVER (PARTITION BY contact_num ORDER BY maple_monk_id ASC) AS magic 
            FROM asaya-data-room-487110.Maplemonk.Final_customerID
        ) 
        WHERE magic = 1 
    ) c ON c.phone = RIGHT(REGEXP_REPLACE(o.phone, '[^a-zA-Z0-9]+', ''), 10)
) m
LEFT JOIN (
    SELECT DISTINCT 
        maple_monk_id, 
        email 
    FROM asaya-data-room-487110.Maplemonk.Final_customerID 
    WHERE contact_num IS NULL 
) d ON d.email = m.email
LEFT JOIN asaya-data-room-487110.Maplemonk.marketplace_mapping mm
ON lower(m.marketplace) = lower(mm.marketplace);


ALTER TABLE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated 
    DROP COLUMN IF EXISTS new_customer_flag,
    DROP COLUMN IF EXISTS acquisition_product;

ALTER TABLE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
    ADD COLUMN new_customer_flag STRING,
    ADD COLUMN new_customer_flag_month STRING,
    ADD COLUMN acquisition_product STRING,
    ADD COLUMN acquisition_channel STRING,
    ADD COLUMN acquisition_marketplace STRING;

UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated AS A
SET A.new_customer_flag = B.flag
FROM (
    SELECT order_id,
        customer_id_final,
        Order_Date_1,
        CASE  
            WHEN Order_Date_1 = first_complete_order_date THEN 'New'
            WHEN Order_Date_1 < first_complete_order_date OR first_complete_order_date IS NULL THEN 'Yet to make completed order'
            WHEN Order_Date_1 > first_complete_order_date THEN 'Repeat'
        END AS Flag,
        row_number() over (partition by order_id, customer_id_final order by Order_Date_1) rw
    FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated 
    
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw =1;


UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
SET new_customer_flag = 
    CASE  
        WHEN new_customer_flag IS NULL AND (LOWER(order_status) IS NULL OR LOWER(order_status) NOT IN ('cancelled')) THEN 'New'
        WHEN new_customer_flag IS NULL AND LOWER(order_status) IN ('cancelled') THEN 'Yet to make completed order'
        ELSE new_customer_flag 
    END
    WHERE new_customer_flag IS NULL;

UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated AS A  
SET A.new_customer_flag_month = B.flag  
FROM (
    SELECT DISTINCT 
        order_id,
        customer_id_final,
        Order_Date_1,
        CASE  
            WHEN DATE_TRUNC(Order_Date_1, MONTH) = DATE_TRUNC(first_complete_order_date, MONTH) THEN 'New'
            WHEN DATE_TRUNC(Order_Date_1, MONTH) < DATE_TRUNC(first_complete_order_date, MONTH) OR acquisition_date IS NULL THEN 'Yet to make completed order'
            WHEN DATE_TRUNC(Order_Date_1, MONTH) > DATE_TRUNC(first_complete_order_date, MONTH) THEN 'Repeat'
        END AS flag,
        row_number() over (partition by order_id, customer_id_final order by Order_Date_1) rw
    FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw=1;

UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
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
                            Order_Date_1,
                            channel,
                            shop_name,
                            MIN(CASE WHEN LOWER(order_status) <> 'cancelled' THEN Order_Date_1 END) OVER (PARTITION BY customer_id_final) AS firstOrderDate,
                            row_number() over (partition by customer_id_final order by ORDER_TIME) rw
                FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated 
            ) AS res  
            where rw =1
        )
WHERE Order_Date_1 = firstOrderDate;

UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated AS a  
SET a.acquisition_channel = b.channel
FROM temp_source_1 AS b  
WHERE a.customer_id_final = b.customer_id_final;

UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated AS a  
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
            Order_Date_1,
            product_name_final,
            SELLING_PRICE ,
            Min(case when lower(order_status) <> 'cancelled' then Order_Date_1 end) OVER (partition BY customer_id_final) firstOrderdate,
            row_number() over (partition by customer_id_final order by ORDER_TIME asc, selling_price desc) rw
        FROM  asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated 
        )res  
WHERE Order_Date_1=firstorderdate and rw=1;

UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated AS A  
SET A.acquisition_product = B.product_name_final  
FROM (
    SELECT *
    FROM temp_product_1 
) AS B  
WHERE A.customer_id_final = B.customer_id_final;


UPDATE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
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


CREATE TABLE IF NOT EXISTS asaya-data-room-487110.Maplemonk.asaya_data_room_487110_easyecom_returns_intermediate (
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

CREATE OR REPLACE TABLE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_easyecom_returns_fact_items AS
SELECT 
    IFNULL(FE.Source, 'NA') AS Marketing_CHANNEL,
    FR.*
FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_easyecom_returns_intermediate FR
LEFT JOIN (
    SELECT DISTINCT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        Source 
    FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE;

CREATE TABLE IF NOT EXISTS asaya-data-room-487110.Maplemonk.asaya_data_room_487110_unicommerce_returns_intermediate  (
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

CREATE OR REPLACE TABLE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_unicommerce_returns_fact_items AS
SELECT 
    IFNULL(FE.channel, 'NA') AS Marketing_CHANNEL,
    FE.quantity AS RETURNED_QUANTITY,
    FE.selling_price AS TOTAL_RETURN_AMOUNT,
    FE.tax AS RETURN_TAX,
    FE.selling_price - FE.tax AS RETURN_AMOUNT_WITHOUT_TAX,
    FR.*
FROM (select * from asaya-data-room-487110.Maplemonk.asaya_data_room_487110_unicommerce_returns_intermediate where RETURN_DISPLAYCODE is not null) FR
LEFT JOIN (
    SELECT 
        REPLACE(reference_code, '#', '') AS REFERENCE_CODE, 
        SALEORDERITEMCODE, 
        channel, 
        Source, 
        SUM(quantity) AS quantity, 
        SUM(selling_price) AS Selling_price, 
        SUM(tax) AS tax 
    FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated 
    GROUP BY REFERENCE_CODE, SALEORDERITEMCODE, channel, Source
) FE ON FR.REFERENCE_CODE = FE.REFERENCE_CODE AND FR.sale_order_item_code = FE.SALEORDERITEMCODE;



CREATE OR REPLACE TABLE asaya-data-room-487110.Maplemonk.asaya_data_room_487110_returns_consolidated AS
SELECT 
    UPPER(er.MARKETPLACE) AS Marketplace,
    mm.FINAL_MARKETPLACE,
    cast(RETURN_DATE as datetime) return_Date,
    UPPER(Marketing_CHANNEL) AS Marketing_channel,
    SUM(RETURNED_QUANTITY) AS TOTAL_RETURNED_QUANTITY,
    SUM(TOTAL_RETURN_AMOUNT) AS TOTAL_RETURN_AMOUNT,
    SUM(RETURN_TAX) AS TOTAL_RETURN_TAX,
    SUM(RETURN_AMOUNT_WITHOUT_TAX) AS TOTAL_RETURN_AMOUNT_EXCL_TAX
FROM asaya-data-room-487110.Maplemonk.asaya_data_room_487110_easyecom_returns_fact_items er

LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from asaya-data-room-487110.Maplemonk.marketplace_mapping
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
FROM  asaya-data-room-487110.Maplemonk.asaya_data_room_487110_unicommerce_returns_fact_items fr

LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from asaya-data-room-487110.Maplemonk.marketplace_mapping
                        ) 
                where rw =1
            ) mm
       ON lower(fr.marketplace) = lower(mm.marketplace)

GROUP BY fr.Marketplace, mm.FINAL_MARKETPLACE, RETURN_COMPLETE_DATE, Marketing_channel;


create or replace table asaya-data-room-487110.Maplemonk.asaya_sales_dashboard as

with order_data as (

select 
*
from asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
 where lower(ifnull(reference_code,'a')) not like '%stn%' 
and lower(ifnull(reference_code,'a')) not like '%asayainf%'
and lower(ifnull(reference_code,'a')) not like '%asayass%'
and upper(ifnull(ordeR_status,'a')) not in ('CANCELLED')
and upper(ifnull(sale_ordeR_item_Status,'a')) not in ('CANCELLED')
and cast(order_date_1 as date) < current_date()

),

primary_target as
(select
1 as primary_order_type,
cast(date as date) date,
POC,
channels marketplace,
cast(replace(target_value,',','') as float64) primary_target
from asaya-data-room-487110.Maplemonk.gs_mapping_sales_target
where target_type = 'Primary Target'
qualify row_number() over (partition by date, channels order by replace(target_value,',','') desc) = 1
),

secondary_target as 
(select
1 as secondary_order_type,
cast(date as date) date,
POC,
channels marketplace,
cast(replace(target_value,',','') as float64) secondary_target
from asaya-data-room-487110.Maplemonk.gs_mapping_sales_target
where target_type = 'Secondary Target'
qualify row_number() over (partition by date, channels order by replace(target_value,',','') desc) = 1
)

select o.*, 
coalesce(o.primary_ordeR_type_1, pt.primary_ordeR_type) primary_order_type,
coalesce(o.secondary_ordeR_type_1, st.secondary_ordeR_type) secondary_order_type,
coalesce(o.order_date_1, pt.date,st.date) order_date,
coalesce(pt.poc, st.poc) poc,
coalesce(o.cleaned_channel_1, pt.marketplace, st.marketplace) cleaned_channel, 
safe_divide(pt.primary_target,count(*) over (partition by coalesce(date_trunc(o.order_date_1, month),pt.date),coalesce(o.cleaned_channel_1, pt.marketplace), coalesce(o.primary_ordeR_type_1, pt.primary_ordeR_type) )) primary_target, 
safe_divide(st.secondary_target,count(*) over (partition by coalesce(date_trunc(o.order_date_1, month),st.date),coalesce(o.cleaned_channel_1, st.marketplace), coalesce(o.secondary_ordeR_type_1, st.secondary_ordeR_type))) secondary_target
from order_data o

full outer join primary_target pt
on date_trunc(o.order_date_1, month) = cast(pt.date as date) and upper(o.cleaned_channel_1) = upper(pt.marketplace) and o.primary_order_type_1 = pt.primary_ordeR_type

full outer join secondary_target st
on date_trunc(o.order_date_1, month) = cast(st.date as date) and upper(o.cleaned_channel_1) = upper(st.marketplace) and o.secondary_order_type_1 = st.secondary_order_type

;

create or replace table asaya-data-room-487110.Maplemonk.asaya_sales_dashboard_without_target as

with order_data as (

select 
*
from asaya-data-room-487110.Maplemonk.asaya_data_room_487110_sales_consolidated
 where lower(ifnull(reference_code,'a')) not like '%stn%' 
and lower(ifnull(reference_code,'a')) not like '%asayainf%'
and lower(ifnull(reference_code,'a')) not like '%asayass%'
and upper(ifnull(ordeR_status,'a')) not in ('CANCELLED')
and upper(ifnull(sale_ordeR_item_Status,'a')) not in ('CANCELLED')

),

primary_target as
(select
1 as primary_order_type,
cast(date as date) date,
POC,
channels marketplace,
cast(replace(target_value,',','') as float64) primary_target
from asaya-data-room-487110.Maplemonk.gs_mapping_sales_target
where target_type = 'Primary Target'
qualify row_number() over (partition by date, channels order by replace(target_value,',','') desc) = 1
),

secondary_target as 
(select
1 as secondary_order_type,
cast(date as date) date,
POC,
channels marketplace,
cast(replace(target_value,',','') as float64) secondary_target
from asaya-data-room-487110.Maplemonk.gs_mapping_sales_target
where target_type = 'Secondary Target'
qualify row_number() over (partition by date, channels order by replace(target_value,',','') desc) = 1
)

select o.*, 
coalesce(o.primary_ordeR_type_1, pt.primary_ordeR_type) primary_order_type,
coalesce(o.secondary_ordeR_type_1, st.secondary_ordeR_type) secondary_order_type,
coalesce(o.order_date_1, pt.date,st.date) order_date,
coalesce(pt.poc, st.poc) poc,
coalesce(o.cleaned_channel_1, pt.marketplace, st.marketplace) cleaned_channel, 
safe_divide(pt.primary_target,count(*) over (partition by coalesce(date_trunc(o.order_date_1, month),pt.date),coalesce(o.cleaned_channel_1, pt.marketplace), coalesce(o.primary_ordeR_type_1, pt.primary_ordeR_type) )) primary_target, 
safe_divide(st.secondary_target,count(*) over (partition by coalesce(date_trunc(o.order_date_1, month),st.date),coalesce(o.cleaned_channel_1, st.marketplace), coalesce(o.secondary_ordeR_type_1, st.secondary_ordeR_type))) secondary_target
from order_data o

full outer join primary_target pt
on date_trunc(o.order_date_1, month) = cast(pt.date as date) and upper(o.cleaned_channel_1) = upper(pt.marketplace) and o.primary_order_type_1 = pt.primary_ordeR_type

full outer join secondary_target st
on date_trunc(o.order_date_1, month) = cast(st.date as date) and upper(o.cleaned_channel_1) = upper(st.marketplace) and o.secondary_order_type_1 = st.secondary_order_type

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
            