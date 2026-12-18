{% set post_hook_sql %}{% raw %}
Create or replace table maplemonk.s3_SKU_Level_Consolidated as 

SELECT 
      cast(NULL as string) AS customer_id
      ,fi.CHANNEL AS shop_name
      ,fi.CHANNEL AS marketplace
      ,mm.CHANNEL AS CHANNEL
      ,fi.CHANNEL AS SOURCE
      ,concat(FSIN, Date) ORDER_ID
      ,concat(FSIN, Date) reference_code
      ,cast(NULL as string)   AS PHONE
      ,cast(NULL as string)   AS NAME
      ,cast(NULL as string)   AS EMAIL
      ,cast(date as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,FSIN as SKU
      ,FSIN as PRODUCT_ID
      ,cast(NULL as string)  AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,cast(NULL as string)  AS city
      ,cast(NULL as string)  AS State
      ,cast('' as string)  AS order_status
      ,date AS Order_Date
      ,date ORDER_TIME
      ,cast(Quantity AS FLOAT64) AS QUANTITY
      ,cast(Selling_Price as float64)  AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(Selling_Price as float64) as SELLING_PRICE
      ,cast(NULL as string)  AS OMS_ORDER_STATUS
      ,cast('' as string)  SHIPPING_STATUS
      ,cast('' as string)  AS FINAL_SHIPPING_STATUS
      ,concat(FSIN, date)  AS SALEORDERITEMCODE
      ,concat(FSIN, date)  AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,cast(NULL as string)  AS payment_gateway
      ,cast(NULL as string)  as payment_mode
      ,cast(NULL as string)   COURIER
      ,cast(NULL as date)  AS DISPATCH_DATE
      ,cast(NULL as date)  AS delivered_date
      ,cast(NULL as int64)  DELIVERED_STATUS
      ,cast(NULL as int64)  AS RETURN_FLAG
      ,cast(NULL as int64)  as returned_quantity
      ,cast(NULL as int64)  as returned_sales
      ,cast(NULL as int64)  as cancelled_quantity

      , cast(NULL as string)  AS NEW_CUSTOMER_FLAG
      ,cast(NULL as string)  AS ACQUISITION_PRODUCT
      ,0  as days_in_shipment
      ,cast(NULL as date)  AS ACQUISITION_DATE
      ,FSIN as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,p.category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,commonsku
      ,cast(NULL as string)  AS warehouse
      ,cast(NULL as string)   as pincode
      ,cast(NULL as string)  source_pincode
      ,FINAL_MARKETPLACE
      ,Marketplace_Segments
      ,TYPE_OF_SALE
      ,Upper(Grouped_Channel) AS Grouped_Channel
      ,p.Product_Bucket as Product_Bucket   
    from  (  
            select trim(sku) AS FSIN,
                       COALESCE(
                        SAFE.PARSE_DATE('%d %B %Y', Date), 
                        SAFE.PARSE_DATE('%d-%b-%y', Date),
                        SAFE.PARSE_DATE('%Y-%m-%d', Date),
                        SAFE.Parse_date('%d-%m-%Y', Date),
                        SAFE.PARSE_DATE('%B %d, %Y', Date)
                    ) AS Date,
                        trim(upper(Channel)) channel,
                        sum(ifnull(safe_cast(replace(CAST(Revenue AS STRING),',','') AS FLOAT64),0)) Selling_Price,  
                        sum(ifnull(safe_cast(replace(CAST(Quantity AS STRING),',','') AS FLOAT64),0)) Quantity                
            from maplemonk.s3_new_zouk_seondary_sales 
            group by 1,2,3
    ) fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , Product_Bucket   
                                            , row_number()over (partition by marketplace_sku order by 1) rw 
                                    from zouk-wh.maplemonk.final_sku_master 
                  )
                            where rw = 1
                    )    p 
    on lower(fi.FSIN) = lower(p.skucode)

    LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from maplemonk.zouk_db_new_marketplace_mapping
                        ) 
                where rw =1
            ) mm
    ON lower(fi.channel) = lower(mm.marketplace)
;


Create or replace table maplemonk.s3_consolidated as 
   SELECT 
      '' AS customer_id
      ,UPPER(marketplace) AS shop_name
      ,UPPER(marketplace) AS marketplace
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
      ,UPPER(b.shipping_status) AS SHIPPING_STATUS
      ,UPPER(COALESCE(shipmap.final_shipping_status, b.shipping_status)) AS FINAL_SHIPPING_STATUS
      ,saleOrderItemCode AS SALEORDERITEMCODE
      ,SALES_ORDER_ITEM_ID AS SALES_ORDER_ITEM_ID
      ,cast(AWB as string) as AWB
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
      ,UPPER(b.Product_Category) AS PRODUCT_CATEGORY
      ,UPPER(b.product_sub_category) AS PRODUCT_SUB_CATEGORY
      ,b.COLLECTION
      ,b.PRINT
      ,b.PRODUCT_TYPE
      ,b.category_code
      ,b.BAU_OFFLINE
      ,b.BAU_ONLINE
      ,b.FINAL_TAX_RATE
      ,b.commonsku
      ,UPPER(warehouse_name) AS warehouse
      ,b.pincode
      ,fa.pincode source_pincode
      ,b.FINAL_MARKETPLACE
      ,b.MARKETPLACE_SEGMENT
      ,b.TYPE_OF_SALE
  FROM maplemonk.zouk_unicommerce_fact_items b

  left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from maplemonk.facility_pincode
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
          FROM maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shipping_status, b.order_status)) = LOWER(ShipMap.shipping_status)
  WHERE LOWER(b.marketplace) like '%blinkit%'  and not(LOWER(TYPE_OF_SALE) LIKE ANY ('na','%stock%'))


UNION ALL
  
  
   SELECT 
      NULL AS customer_id
      ,'SWIGGY_INSTAMART' AS shop_name
      ,'SWIGGY_INSTAMART' AS marketplace
      ,'SWIGGY_INSTAMART' AS CHANNEL
      ,'SWIGGY_INSTAMART' AS SOURCE
      ,concat(ITEM_CODE, ORDERED_DATE,store_id) ORDER_ID
      ,concat(ITEM_CODE, ORDERED_DATE,store_id) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(cast(PARSE_DATE('%d-%m-%Y', ORDERED_DATE)  as date) as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,ITEM_CODE as SKU
      ,ITEM_CODE as PRODUCT_ID
      ,PRODUCT_NAME AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,CITY AS city
      ,NULL AS State
      ,NUll AS order_status
      ,cast(PARSE_DATE('%d-%m-%Y', ORDERED_DATE)  as date) AS Order_Date
      ,CAST(cast(PARSE_DATE('%d-%m-%Y', ORDERED_DATE)  as date) as datetime) ORDER_TIME
      ,cast(UNITS_SOLD AS FLOAT64) AS QUANTITY
      ,cast(BAU_ONLINE as float64)* cast(UNITS_SOLD AS int64)   AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(BAU_ONLINE as float64)*cast(UNITS_SOLD AS INT64)  as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,concat(ITEM_CODE, ORDERED_DATE)  AS SALEORDERITEMCODE
      ,concat(ITEM_CODE, ORDERED_DATE)  AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,ITEM_CODE as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,'SWIGGY_INSTAMART' FINAL_MARKETPLACE
      ,'QUICK-COMMERCE' MARKETPLACE_SEGMENT
      ,'SWIGGY_INSTAMART' TYPE_OF_SALE
      from (select *,
                row_number() over(partition by concat(ITEM_CODE, ORDERED_DATE,store_id) order by 1) rw
            from  maplemonk.zouk_db_zouk_swiggy_instamart_orders
           ) fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , row_number()over (partition by marketplace_sku order by 1) rw 
                                    from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%swiggy%')
                            where rw = 1
                    )    p 
    on lower(fi.ITEM_CODE) = lower(p.skucode)
    where fi.rw = 1


union all


 SELECT 
      NULL AS customer_id
      ,'FLIPKART_SOR' AS shop_name
      ,'FLIPKART_SOR' AS marketplace
      ,'FLIPKART_SOR' AS CHANNEL
      ,'FLIPKART_SOR' AS SOURCE
      ,concat(FSIN, Date) ORDER_ID
      ,concat(FSIN, Date) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(COALESCE(SAFE.PARSE_DATE('%d-%b-%Y', Date),SAFE.PARSE_DATE('%d/%b/%Y', Date)) as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,FSIN as SKU
      ,FSIN as PRODUCT_ID
      ,NULL AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,NULL AS city
      ,NULL AS State
      ,NUll AS order_status
      ,cast(COALESCE(SAFE.PARSE_DATE('%d-%b-%Y', Date),SAFE.PARSE_DATE('%d/%b/%Y', Date))  as date) AS Order_Date
      ,CAST(COALESCE(SAFE.PARSE_DATE('%d-%b-%Y', Date),SAFE.PARSE_DATE('%d/%b/%Y', Date)) as datetime) ORDER_TIME
      ,cast(Quantity AS FLOAT64) AS QUANTITY
      ,cast(Selling_Price as float64)  AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(Selling_Price as float64) as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,concat(FSIN, date)  AS SALEORDERITEMCODE
      ,concat(FSIN, date)  AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,FSIN as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,'FLIPKART_SOR' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
    from  maplemonk.zouk_db_s3_flipkart_sor fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , row_number()over (partition by marketplace_sku order by 1) rw 
                                    from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%flipkart%')
                            where rw = 1
                    )    p 
    on lower(fi.FSIN) = lower(p.skucode)

UNION ALL

    SELECT 
      NULL AS customer_id
      ,'MYNTRA_SOR' AS shop_name
      ,'MYNTRA_SOR' AS marketplace
      ,'MYNTRA_SOR' AS CHANNEL
      ,'MYNTRA_SOR' AS SOURCE
      ,CONCAT(sku_code, CAST(date AS STRING)) ORDER_ID
      ,CONCAT(sku_code, CAST(date AS STRING)) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(PARSE_DATE('%m/%d/%Y', Date) as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,sku_id as SKU
      ,style_id PRODUCT_ID
      ,null AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,NULL AS city
      ,NULL AS State
      ,NUll AS order_status
      ,PARSE_DATE('%m/%d/%Y', Date) AS Order_Date
      ,CAST(PARSE_DATE('%m/%d/%Y', Date) as datetime) ORDER_TIME
      ,cast(sold_quantity as float64)  AS QUANTITY
      ,cast(0 as float64)  AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(0 as float64) as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,cast(concat(sku_code,date) as string) AS SALEORDERITEMCODE
      ,cast(concat(sku_code,date) as string) AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,sku_code as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,'MYNTRA' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
    from maplemonk.zouk_myntra_sor_orders fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , row_number()over (partition by marketplace_sku order by 1) rw 
                                    from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%myntra%')
                            where rw = 1
                    )    p 
    on lower(fi.sku_code) = lower(p.skucode)


    UNION ALL

    
SELECT 
      NULL AS customer_id
      ,'FLIPKART_FBF' AS shop_name
      ,'FLIPKART_FBF' AS marketplace
      ,'FLIPKART_FBF' AS CHANNEL
      ,'FLIPKART_FBF' AS SOURCE
      ,cast(Product_Id as string) ORDER_ID
      ,cast(Product_Id as string) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(Order_Date as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,sku_id as SKU
      ,Product_Id PRODUCT_ID
      ,name AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,null AS city
      ,null AS State
      ,null AS order_status
      ,CAST(date(Order_Date) AS DATE) AS Order_Date
      ,CAST(date(Order_Date) AS datetime) ORDER_TIME
      ,cast(Gross_Units as int64) AS QUANTITY
      ,IFNULL(cast(Final_Sale_Amount as int64),0) - IFNULL(cast(0 as int64), 0) AS gross_sales_before_tax
      ,cast(0 as float64) AS DISCOUNT
      ,cast(0 as float64) TAX
      ,cast(0 as float64) as SHIPPING_PRICE
      ,cast(Final_Sale_Amount as float64) AS SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null as SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,Product_Id AS SALEORDERITEMCODE
      ,Product_Id AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null as  DELIVERED_STATUS
      , case when CAST(Return_Units AS INT64) > 0   then 1 else 0 end AS RETURN_FLAG
      ,CAST(Return_Units AS INT64)  returned_quantity
      ,CAST(Return_Amount AS FLOAT64) AS returned_sales
      ,CAST(Cancellation_Units AS INT64)  cancelled_quantity
      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,sku_id as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,p.category AS PRODUCT_CATEGORY
      ,sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,commonsku
      ,UPPER(Location_Id) AS warehouse
      ,null as pincode
      ,null source_pincode
      ,'FLIPKART' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
    from maplemonk.zouk_flipkart_fbf_orders fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , row_number()over (partition by marketplace_sku order by 1) rw 
                                    from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%flipkart%')
                            where rw = 1
                    )    p 
    on lower(fi.sku_id) = lower(p.skucode)

;

  
create or replace table  maplemonk.zouk_Secondary_sales_consolidated_intermediate as 
 
 select b.customer_id
        ,upper(b.SHOP_NAME) SHOP_NAME
        ,upper(b.marketplace) as marketplace
        ,Upper(coalesce(b.Channel,b.FINAL_UTM_CHANNEL)) AS CHANNEL
        ,Upper(coalesce(b.source,b.FINAL_UTM_SOURCE)) AS SOURCE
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
        ,coalesce(Upper(m.CITY),upper(b.City)) As CITY
        ,coalesce(Upper(m.STATE),upper(b.state)) AS State
        ,'IN' AS Country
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
      
        ,cast(coalesce(b.awb,c.awb,d.awb) as string) AWB
      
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
      
        ,b.shopify_acquisition_date AS Marketplace_ACQUISITION_DATE
        ,b.SKU_CODE
        ,UPPER(b.PRODUCT_NAME_FINAL) PRODUCT_NAME_FINAL
        ,UPPER(b.PRODUCT_CATEGORY) PRODUCT_CATEGORY
        ,upper(b.PRODUCT_SUB_CATEGORY) PRODUCT_SUB_CATEGORY
        ,b.COLLECTION
        ,b.PRINT
        ,b.PRODUCT_TYPE
        ,b.category_code
        ,b.BAU_OFFLINE
        ,b.BAU_ONLINE
        ,b.FINAL_TAX_RATE
        ,b.SKU_CODE commonsku
        ,upper(coalesce(c.warehouse_name,d.warehouse_name)) WAREHOUSE
        ,coalesce(b.pincode,d.pincode,c.pincode) as pincode
        ,coalesce(c.pickup_pincode,fa.pincode) as source_pincode
        ,b.FINAL_MARKETPLACE
        ,b.MARKETPLACE_SEGMENTs as MARKETPLACE_SEGMENT
        ,b.TYPE_OF_SALE
        ,b.Grouped_Channel
        ,b.category_code as child_category_code
        ,'Shopify' AS data_source
        ,b.Product_Bucket AS Product_Bucket   
    from  maplemonk.zouk_SHOPIFY_FACT_ITEMS b

    left join (select * from
                            (
                  select *
                      ,row_number()over(partition by reference_code, Marketplace_LineItem_ID order by last_update_date desc) rw
                  from  maplemonk.zouk_EasyEcom_FACT_ITEMS
                            ) z
                            where z.rw = 1 and lower(marketplace) like any ('%shopify%')
                  ) c 
            on replace(b.order_name,'#','') = c.reference_code and b.LINE_ITEM_ID=c.Marketplace_LineItem_ID

    left join (select * from (select 
                                    *
                                    ,row_number() over (partition by order_id, SPLIT(saleorderitemcode, '-')[OFFSET(0)] order by shipping_last_update_date desc) rw 
                  from  maplemonk.zouk_UNICOMMERCE_FACT_ITEMS where lower(marketplace) like any ('%shopify%')) 
                  where rw=1
                  ) d
        on  b.order_id=d.order_id and b.line_item_id=SPLIT(saleorderitemcode, '-')[OFFSET(0)]

        left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from maplemonk.facility_pincode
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
                from maplemonk.shipment_status_mapping
            )
            where rw = 1
        ) ShipMap
    on lower(coalesce(b.shipping_status,c.shipping_status,d.shipping_status,b.ORDER_STATUS)) = lower(ShipMap.shipping_status)

    left join `MapleMonk.Zouk_offline_EBO_Store_Master` m
        on lower(b.source) = lower(m.Store_Name)
        or b.location_id = cast(m.Location_ID as int64)
  WHERE LOWER(IFNULL(b.CATEGORY, '')) != 'shopping bags'
 UNION ALL

SELECT
    NULL AS customer_id,
    'SHOPPERSSTOP' AS shop_name,
    'SHOPPERSSTOP' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(ss.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', ss.date)) AS order_id,
    CONCAT(ss.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', ss.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%d-%b-%Y', ss.date),
        SAFE.PARSE_DATE('%d-%b-%y', ss.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d-%b-%Y', ss.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%b-%y', ss.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(ss.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(ss.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(ss.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', ss.date)) AS saleorderitemcode,
    CONCAT(ss.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', ss.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' AS Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_S3_Shoppers_Stop_Sales` ss
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(ss.store_code) = zsm.store_code
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(ss.EAN_Code) = LOWER(fsm.EAN)

 UNION ALL

SELECT
    NULL AS customer_id,
    'EMAMI_OFFLINE' AS shop_name,
    'EMAMI_OFFLINE' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', es.date)) AS order_id,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', es.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
            SAFE.PARSE_DATE('%d-%m-%Y', date),
            SAFE.PARSE_DATE('%d-%b-%Y', date),
            SAFE.PARSE_DATE('%d/%m/%Y', date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d-%b-%Y', es.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%b-%y', es.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(es.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(es.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', es.date)) AS saleorderitemcode,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', es.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' AS Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_S3_Emami_Sales` es
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(es.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(es.EAN_Code) = LOWER(fsm.EAN)

 UNION ALL

SELECT
    NULL AS customer_id,
    '8887_B2B' AS shop_name,
    '8887_B2B' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS order_id,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%d/%m/%Y', es.date),
        SAFE.PARSE_DATE('%d-%m-%y', es.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d/%m/%Y', es.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%m-%y', es.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(es.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(es.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS saleorderitemcode,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' AS Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_8887_Data_Upload` es
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(es.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(es.EAN_Code) = LOWER(fsm.EAN)

UNION ALL

SELECT
    NULL AS customer_id,
    'WAVPOINT_B2B' AS shop_name,
    'WAVPOINT_B2B' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS order_id,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%d-%m-%Y', es.date),
        SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d/%m/%Y', es.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%m-%Y', es.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(es.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(REPLACE(es.Net_Retail_Value,",","") AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS saleorderitemcode,
    CONCAT(es.EAN_Code, SAFE.PARSE_DATE('%d/%m/%Y', es.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' as Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket  
FROM `MapleMonk.Zouk_S3_waypoint_Upload` es
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(es.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(es.EAN_Code) = LOWER(fsm.EAN)

UNION ALL

SELECT
    NULL AS customer_id,
    'THE_CHENNAI_SILK' AS shop_name,
    'THE_CHENNAI_SILK' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(c.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', c.date)) AS order_id,
    CONCAT(c.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', c.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%m/%d/%Y', c.date),
        SAFE.PARSE_DATE('%m/%d/%y', c.date),SAFE.PARSE_DATE('%d/%m/%Y',c.date),SAFE.PARSE_DATE('%d.%m.%Y',c.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%m/%d/%Y', c.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%m/%d/%y', c.date) AS DATETIME),CAST(SAFE.PARSE_DATE('%d.%m.%Y',c.date)AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(c.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(c.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(c.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', c.date)) AS saleorderitemcode,
    CONCAT(c.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', c.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' AS Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_Chennai_Silk_Secondary_Upload` c
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(c.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(REPLACE(c.EAN_Code,'-','')) = LOWER(fsm.EAN)


  UNION ALL


SELECT
    NULL AS customer_id,
    'STYLE_PLUS_B2B' AS shop_name,
    'STYLE_PLUS_B2B' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(s.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', s.date)) AS order_id,
    CONCAT(s.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', s.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%d-%b-%y', s.date),
        SAFE.PARSE_DATE('%d-%m-%Y', s.date),safe.parse_date('%m/%d/%Y',s.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d-%b-%y', s.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%b-%Y', s.date) AS DATETIME),cast(safe.parse_date('%m/%d/%Y',s.date) as datetime)) AS ORDER_TIME,
    SAFE_CAST(s.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(s.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(s.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', s.date)) AS saleorderitemcode,
    CONCAT(s.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', s.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    "Modern Trade" As Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_Style_Plus_Secondary_Upload` s
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(s.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(REPLACE(s.EAN_Code,'-','')) = LOWER(fsm.EAN)

UNION ALL

SELECT
    NULL AS customer_id,
    'BRANDS_UNLIMITED_OFFLINE' AS shop_name,
    'BRANDS_UNLIMITED_OFFLINE' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(bu.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', bu.date)) AS order_id,
    CONCAT(bu.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', bu.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%m/%d/%Y', bu.date),
        SAFE.PARSE_DATE('%m/%d/%y', bu.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%m/%d/%Y', bu.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%m/%d/%y', bu.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(bu.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(bu.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(bu.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', bu.date)) AS saleorderitemcode,
    CONCAT(bu.EAN_Code, SAFE.PARSE_DATE('%m/%d/%Y', bu.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' AS Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_S3_BU_Sales` bu
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(bu.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(bu.EAN_Code) = LOWER(fsm.EAN)

UNION ALL

SELECT
    NULL AS customer_id,
    'CROSSWORD_OFFLINE' AS shop_name,
    'CROSSWORD_OFFLINE' AS marketplace,
    'OFFLINE_MT' AS channel,
    UPPER(zsm.source) AS source,
    CONCAT(cs.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', cs.date)) AS order_id,
    CONCAT(cs.EAN_Code, SAFE.PARSE_DATE('%d-%b-%Y', cs.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    city,
    state,
    'IN' AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%d-%b-%Y', cs.date),
        SAFE.PARSE_DATE('%d-%b-%y', cs.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d-%b-%Y', cs.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%b-%y', cs.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(cs.Qty_Sold AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    SAFE_CAST(cs.Net_Retail_Value AS FLOAT64) AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(cs.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', cs.date)) AS saleorderitemcode,
    CONCAT(cs.EAN_Code, SAFE.PARSE_DATE('%d-%b-%y', cs.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    NULL AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'OFFLINE_MT' AS final_marketplace,
    'OFFLINE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Modern Trade' AS Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_S3_Crossword_Sales` cs
LEFT JOIN (
    SELECT 
        LOWER(Store_Name) AS channel, 
        lower(Store_Name) AS source
        ,Store_Code
        ,Upper(City) AS City
        ,Upper(State) AS State
    FROM maplemonk.Zouk_Store_Mapping_Sheet
) zsm
ON LOWER(cs.store_code) = lower(zsm.store_code)
LEFT JOIN (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (PARTITION BY EAN ORDER BY 1) AS rw
        FROM zouk-wh.maplemonk.final_sku_master
    )
    WHERE rw = 1
) fsm
ON LOWER(cs.EAN_Code) = LOWER(fsm.EAN)

UNION ALL

SELECT
    NULL AS customer_id,
    'COCOBLU_GCC' AS shop_name,
    'COCOBLU_GCC' AS marketplace,
    'AMAZON' AS channel,
    'AMAZON' AS source,
    CONCAT(cg.ASIN, SAFE.PARSE_DATE('%d-%m-%Y', cg.date)) AS order_id,
    CONCAT(cg.ASIN, SAFE.PARSE_DATE('%d-%m-%Y', cg.date)) AS reference_code,
    NULL AS phone,
    NULL AS name,
    NULL AS email,
    NULL AS shipping_last_update_date,
    fsm.commonsku AS SKU,
    NULL AS product_id,
    fsm.name AS product_name,
    'IN' AS currency,
    NULL AS city,
    NULL AS state,
    UPPER(cg.Country) AS Country,
    NULL AS order_status,
    COALESCE(
        SAFE.PARSE_DATE('%d-%m-%y', cg.date),
        SAFE.PARSE_DATE('%d-%m-%Y', cg.date)) AS order_date,
    COALESCE(
        CAST(SAFE.PARSE_DATE('%d-%m-%y', cg.date) AS DATETIME),
        CAST(SAFE.PARSE_DATE('%d-%m-%Y', cg.date) AS DATETIME)) AS ORDER_TIME,
    SAFE_CAST(cg.Shipped_Units AS FLOAT64) AS quantity,
    NULL AS gross_sales_before_tax,
    0.0 AS discount,
    0.0 AS tax,
    0.0 AS shipping_price,
    0 AS selling_price,
    NULL AS oms_order_status,
    '' AS shipping_status,
    '' AS final_shipping_status,
    CONCAT(cg.ASIN, SAFE.PARSE_DATE('%d-%m-%y', cg.date)) AS saleorderitemcode,
    CONCAT(cg.ASIN, SAFE.PARSE_DATE('%d-%m-%y', cg.date)) AS sales_order_item_id,
    NULL AS awb,
    NULL AS payment_gateway,
    NULL AS payment_mode,
    NULL AS courier,
    NULL AS dispatch_date,
    NULL AS delivered_date,
    NULL AS delivered_status,
    NULL AS return_flag,
    NULL AS returned_quantity,
    NULL AS returned_sales,
    NULL AS cancelled_quantity,
    NULL AS new_customer_flag,
    NULL AS acquisition_product,
    0 AS days_in_shipment,
    NULL AS acquisition_date,
    fsm.commonsku_master AS sku_code,
    UPPER(fsm.name) AS product_name_final,
    UPPER(fsm.category) AS product_category,
    UPPER(fsm.sub_category) AS product_sub_category,
    fsm.collection AS collection,
    fsm.print AS print,
    fsm.product_type AS product_type,
    fsm.category_code AS category_code,
    fsm.bau_offline AS bau_offline,
    fsm.bau_online AS bau_online,
    fsm.tax_rate AS final_tax_rate,
    fsm.commonsku AS commonsku,
    NULL AS warehouse,
    NULL AS pincode,
    NULL AS source_pincode,
    'AMAZON_B2B' AS final_marketplace,
    'E-COMMERCE' AS marketplace_segment,
    'PRIMARY' AS type_of_sale,
    'Amazon B2B' as Grouped_Channel,
    NULL AS child_category_code,
    'AWS' AS data_source,   
    fsm.Product_Bucket AS Product_Bucket   
FROM `MapleMonk.Zouk_Cocoblu_GCC_Secondary_Sales` cg
left join (select * 
                        from (select *, row_number() over (partition by lower(channel_product_id) order by length(ifnull(Category_Code,'')) desc ) rw 
                                   from zouk-wh.maplemonk.final_sku_master)
                        where rw = 1
                )    fsm 
  on lower(replace(cg.asin,' ','')) = lower(replace(fsm.channel_product_id,' ',''))

UNION ALL

SELECT 
      NULL AS customer_id
      ,'MYNTRA_SJIT' AS shop_name
      ,'MYNTRA_SJIT' AS marketplace
      ,'MYNTRA' AS CHANNEL
      ,'MYNTRA_SJIT' AS SOURCE
      ,cast(seller_order_id as string) ORDER_ID
      ,cast(order_id_fk as string) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,safe_cast(created_on as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,sku_id as SKU
      ,style_id PRODUCT_ID
      ,style_name AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,UPPER(CITY) AS city
      ,UPPER(STATE) AS State
      ,'IN' AS Country
      ,CASE WHEN UPPER(ORDER_STATUS) like any ('F','RTO') then 'CANCELLED' ELSE upper(ORDER_STATUS) end AS order_status
      ,DATE(SAFE_CAST(created_on AS DATETIME)) AS Order_Date
      ,SAFE_CAST(created_on AS DATETIME) AS ORDER_TIME
      ,1 AS QUANTITY
      ,IFNULL(cast(final_amount as float64),0) - IFNULL(cast(tax_recovery as float64), 0) AS gross_sales_before_tax
      ,cast(DISCOUNT as float64) AS DISCOUNT
      ,cast(tax_recovery as float64) TAX
      ,cast(shipping_charge as float64) as SHIPPING_PRICE
      ,cast(final_amount as float64) AS SELLING_PRICE
      ,UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS
      ,UPPER(ORDER_STATUS) AS SHIPPING_STATUS
      ,CASE WHEN UPPER(ORDER_STATUS) like any ('F','RTO') then 'CANCELLED' ELSE upper(ORDER_STATUS) end AS FINAL_SHIPPING_STATUS
      ,order_line_id AS SALEORDERITEMCODE
      ,order_line_id AS SALES_ORDER_ITEM_ID
      ,cast(order_tracking_number as string) as AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      , courier_code COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,CASE 
          WHEN UPPER(ORDER_STATUS) IN ('DELIVERED') THEN 1 
      END AS DELIVERED_STATUS
      , case when return_creation_date is null then 0 else 1 end AS RETURN_FLAG
      ,CASE 
          WHEN (case when return_creation_date is null then 0 else 1 end ) = 1 THEN CAST(1 AS INT64) 
      END AS returned_quantity
      ,CASE 
          WHEN (case when return_creation_date is null then 0 else 1 end ) = 1 THEN CAST(final_amount AS FLOAT64) 
      END AS returned_sales
      ,CASE 
          WHEN return_creation_date is null  AND cancelled_on is not null THEN CAST(1 AS INT64) 
      END AS cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,CASE 
          WHEN order_status = 'COMPLETE' THEN date_diff(safe_cast(delivered_on AS DATE), safe_cast(created_on AS DATE),day)
          ELSE date_diff(CURRENT_DATE(), safe_cast(created_on AS DATE),day) 
      END AS days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,myntra_sku_code as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,commonsku
      ,UPPER(warehouse_id) AS warehouse
      ,zipcode as pincode
      ,null source_pincode
      ,'MYNTRA' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
      ,'Myntra B2C' AS Grouped_Channel
      ,null as child_category_code
      ,'AWS' AS data_source
      ,p.Product_Bucket AS Product_Bucket   
    from maplemonk.new_zouk_myntra_sjit_orders fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , Product_Bucket   
                                            , row_number()over (partition by marketplace_sku 
                                            order by 
                    (case when commonsku is not null and commonsku != '' then 0 else 1 end) asc,
                    (case when name is not null then 0 else 1 end) asc) rw 
                                    from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%myntra%')
                            where rw = 1
                    )    p 
    on lower(REPLACE(fi.vendor_article_number, '- ', '-')) = lower(p.skucode)

UNION ALL

    SELECT 
        NULL AS customer_id
        ,'MYNTRA_SJIT' AS shop_name
        ,'MYNTRA_SJIT' AS marketplace
        ,'MYNTRA' AS CHANNEL
        ,'MYNTRA_SJIT' AS SOURCE
        ,cast(seller_order_id as string) ORDER_ID
        ,cast(order_id_fk as string) reference_code
        ,null  AS PHONE
        ,null  AS NAME
        ,null  AS EMAIL
        ,safe_cast(created_on as timestamp) AS SHIPPING_LAST_UPDATE_DATE
        ,sku_id as SKU
        ,style_id PRODUCT_ID
        ,style_name AS PRODUCT_NAME
        ,'IN' CURRENCY
        ,UPPER(CITY) AS city
        ,UPPER(STATE) AS State
        ,'IN' AS Country
        ,CASE WHEN UPPER(ORDER_STATUS) like any ('F','RTO') then 'CANCELLED' ELSE upper(ORDER_STATUS) end AS order_status
        ,DATE(SAFE_CAST(created_on AS DATETIME)) AS Order_Date
        ,SAFE_CAST(created_on AS DATETIME) AS ORDER_TIME
        ,1 AS QUANTITY
        ,IFNULL(cast(final_amount as float64),0) - IFNULL(cast(tax_recovery as float64), 0) AS gross_sales_before_tax
        ,cast(DISCOUNT as float64) AS DISCOUNT
        ,cast(tax_recovery as float64) TAX
        ,cast(shipping_charge as float64) as SHIPPING_PRICE
        ,cast(final_amount as float64) AS SELLING_PRICE
        ,UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS
        ,UPPER(ORDER_STATUS) AS SHIPPING_STATUS
        ,CASE WHEN UPPER(ORDER_STATUS) like any ('F','RTO') then 'CANCELLED' ELSE upper(ORDER_STATUS) end AS FINAL_SHIPPING_STATUS
        ,order_line_id AS SALEORDERITEMCODE
        ,order_line_id AS SALES_ORDER_ITEM_ID
        ,cast(order_tracking_number as string) as AWB
        ,NULL AS payment_gateway
        ,null as payment_mode
        , courier_code COURIER
        ,null AS DISPATCH_DATE
        ,null AS delivered_date
        ,CASE 
            WHEN UPPER(ORDER_STATUS) IN ('DELIVERED') THEN 1 
        END AS DELIVERED_STATUS
        , case when return_creation_date is null then 0 else 1 end AS RETURN_FLAG
        ,CASE 
            WHEN (case when return_creation_date is null then 0 else 1 end ) = 1 THEN CAST(1 AS INT64) 
        END AS returned_quantity
        ,CASE 
            WHEN (case when return_creation_date is null then 0 else 1 end ) = 1 THEN CAST(final_amount AS FLOAT64) 
        END AS returned_sales
        ,CASE 
            WHEN return_creation_date is null  AND cancelled_on is not null THEN CAST(1 AS INT64) 
        END AS cancelled_quantity

        ,null AS NEW_CUSTOMER_FLAG
        ,NULL AS ACQUISITION_PRODUCT
        ,CASE 
            WHEN order_status = 'COMPLETE' THEN date_diff(safe_cast(delivered_on AS DATE), safe_cast(created_on AS DATE),day)
            ELSE date_diff(CURRENT_DATE(), safe_cast(created_on AS DATE),day) 
        END AS days_in_shipment
        ,NULL AS ACQUISITION_DATE
        ,myntra_sku_code as sku_code
        ,name AS PRODUCT_NAME_FINAL
        ,category AS PRODUCT_CATEGORY
        ,sub_category AS PRODUCT_SUB_CATEGORY
        ,collection as COLLECTION
        ,print as PRINT
        ,PRODUCT_TYPE as PRODUCT_TYPE
        ,category_code category_code
        ,BAU_OFFLINE BAU_OFFLINE
        ,BAU_ONLINE BAU_ONLINE
        ,TAX_RATE as FINAL_TAX_RATE
        ,commonsku
        ,UPPER(warehouse_id) AS warehouse
        ,zipcode as pincode
        ,null source_pincode
        ,'MYNTRA' FINAL_MARKETPLACE
        ,'E-COMMERCE' MARKETPLACE_SEGMENT
        ,'SALES' TYPE_OF_SALE
        ,'Myntra B2C' as Grouped_Channel
        ,null as child_category_code
        ,'AWS' as data_source
        ,p.Product_Bucket AS Product_Bucket   
        from `MapleMonk.Zouk_New_Myntra_SJIT_Upload` fi
        left join (select * 
                    from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                                , Product_Bucket   
                                                , row_number()over (partition by marketplace_sku 
                                                order by 
                    (case when commonsku is not null and commonsku != '' then 0 else 1 end) asc,
                    (case when name is not null then 0 else 1 end) asc) rw 
                                        from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%myntra%')
                                where rw = 1
                        )    p 
        on lower(REPLACE(fi.vendor_article_number, '- ', '-')) = lower(p.skucode)
    where lower(po_type) like any ('%sjit%','fbm')

 UNION ALL

  select cast(null as string) as customer_id,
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
      'IN' AS Country,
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
      cast(COALESCE(EEFI.awb, UFI.awb)as string ) AS AWB,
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
      UPPER(AFI.PRODUCT_CATEGORY) AS PRODUCT_CATEGORY,
      UPPER(AFI.PRODUCT_SUB_CATEGORY) AS PRODUCT_SUB_CATEGORY,
      AFI.COLLECTION
      ,AFI.PRINT
      ,AFI.PRODUCT_TYPE
      ,AFI.category_code
      ,AFI.BAU_OFFLINE
      ,AFI.BAU_ONLINE
      ,AFI.FINAL_TAX_RATE
      ,AFI.commonsku
      ,UPPER(coalesce(EEFI.warehouse_name, UFI.warehouse_name)) AS WAREHOUSE,
      COALESCE(AFI.pincode, UFI.pincode, EEFI.pincode) AS pincode,
      coalesce(EEFI.pickup_pincode, fa.pincode) source_pincode
      ,'AMAZON' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
      ,'Amazon B2C' as Grouped_Channel
      ,AFI.category_code as child_category_code
      ,'Amazon Seller Partner' AS data_source
      ,AFI.Product_Bucket AS Product_Bucket   
  FROM maplemonk.zouk_AMAZON_FACT_ITEMS AFI
  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY reference_code, SKU ORDER BY last_update_date DESC) AS rw
          FROM maplemonk.zouk_EasyEcom_FACT_ITEMS
      ) z
      WHERE z.rw = 1 AND LOWER(marketplace) LIKE '%amazon%'
  ) EEFI ON AFI.Order_id = EEFI.reference_code AND AFI.SKU = EEFI.sku

  LEFT JOIN (
      SELECT * 
      FROM (
          SELECT *,
              ROW_NUMBER() OVER (PARTITION BY order_id, product_id ORDER BY shipping_last_update_date DESC) AS rw 
          FROM maplemonk.zouk_UNICOMMERCE_FACT_ITEMS 
          WHERE LOWER(marketplace) LIKE '%amazon%'
      ) ufi
      WHERE ufi.rw = 1
  ) UFI ON cast(AFI.order_id as string) = cast(UFI.order_id as string) AND cast(AFI.product_id as string) = cast(UFI.PRODUCT_ID as string)

    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from maplemonk.facility_pincode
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
          FROM maplemonk.shipment_status_mapping
      ) shipmap
      WHERE shipmap.rw = 1
  ) ShipMap ON LOWER(COALESCE(EEFI.shipping_status, UFI.shipping_status, afi.ORDER_STATUS)) = LOWER(ShipMap.shipping_status)

union all

  SELECT 
      NULL AS customer_id
      ,UPPER(marketplace) AS shop_name
      ,UPPER(marketplace) AS marketplace
      ,UPPER(channel) AS CHANNEL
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
      ,'IN' AS Country
      ,UPPER(ORDER_STATUS) AS order_status
      ,CAST(ORDER_DATE AS DATE) AS Order_Date
      ,CAST(ORDER_DATE AS datetime) ORDER_TIME
      ,SUBORDER_QUANTITY AS QUANTITY
      ,IFNULL(SELLING_PRICE, 0) - IFNULL(tax, 0) AS gross_sales_before_tax
      ,DISCOUNT AS DISCOUNT
      ,TAX
      ,SHIPPING_PRICE
      ,CASE 
        WHEN UPPER(marketplace) = 'COCOBLUE_DF_CLOUDTAIL' 
            THEN IFNULL(SELLING_PRICE, 0) / 0.83
        WHEN UPPER(marketplace) = 'FLIPKART' 
            THEN IFNULL(SELLING_PRICE, 0) + IFNULL(discount, 0)
        ELSE SELLING_PRICE
        END AS SELLING_PRICE
      ,UPPER(ORDER_STATUS) AS OMS_ORDER_STATUS
      ,UPPER(b.shipping_status) AS SHIPPING_STATUS
      ,UPPER(COALESCE(shipmap.final_shipping_status, b.shipping_status)) AS FINAL_SHIPPING_STATUS
      ,saleOrderItemCode AS SALEORDERITEMCODE
      ,SALES_ORDER_ITEM_ID AS SALES_ORDER_ITEM_ID
      ,cast(AWB as string) awb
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
      ,UPPER(b.Product_Category) AS PRODUCT_CATEGORY
      ,UPPER(b.product_sub_category) AS PRODUCT_SUB_CATEGORY
      ,b.COLLECTION
      ,b.PRINT
      ,b.PRODUCT_TYPE
      ,b.category_code
      ,b.BAU_OFFLINE
      ,b.BAU_ONLINE
      ,b.FINAL_TAX_RATE
      ,b.commonsku
      ,UPPER(warehouse_name) AS warehouse
      ,b.pincode
      ,fa.pincode source_pincode
      ,b.FINAL_MARKETPLACE
      ,b.MARKETPLACE_SEGMENT
      ,b.TYPE_OF_SALE
      ,b.Grouped_Channel
      ,coalesce(b.child_category_code,b.category_code) as child_category_code
      ,'Unicommerce' as data_source
      ,b.Product_Bucket AS Product_Bucket   
  FROM maplemonk.zouk_unicommerce_fact_items b

  left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(facility) order by 1) rw 
                                from maplemonk.facility_pincode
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
          FROM maplemonk.shipment_status_mapping
      ) ShipMap
      WHERE ShipMap.rw = 1
  ) ShipMap ON LOWER(COALESCE(b.shipping_status, b.order_status)) = LOWER(ShipMap.shipping_status)
  WHERE NOT (LOWER(b.marketplace) LIKE ANY ('%shopify%') or LOWER(marketplace) LIKE ANY ('%amazon%','%blinkit%', '%gofynd','zilo%','%myntra_sor%','myntra_b2b','%myntra_mnow%','myntra_sjit','%flipkart sor%','instamart%','cocoblu_or%','cocoblu_gcc','cocoblue_df%','cocoblu_now%','flipkart_sor%','flipkart_b2b','%zepto%','%shopperstop%','%shoppersstop%','%crossword%','%myntra_international_channel%','%brands_unlimited%','%emami%','%chennai%','%slikk%','ajio_or%','knot','%style_plus%','%wavpoint%','scapia%','klydo','%styleplus%','%8887%','relay%','roshan_bags%') or LOWER(TYPE_OF_SALE) LIKE ANY ('na','%stock%'))

union all

 SELECT 
      NULL AS customer_id
      ,'AMAZON_VENDOR' AS shop_name
      ,'AMAZON_VENDOR' AS marketplace
      ,'AMAZON' AS CHANNEL
      ,'AMAZON_VENDOR' AS SOURCE
      ,concat(asin, STARTDATE) ORDER_ID
      ,concat(asin, STARTDATE) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(cast(STARTDATE as date) as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,ASIN as SKU
      ,null PRODUCT_ID
      ,null AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,NULL AS city
      ,NULL AS State
      ,'IN' AS Country
      ,NUll AS order_status
      ,cast(STARTDATE as date) AS Order_Date
      ,CAST(cast(STARTDATE as date) as datetime) ORDER_TIME
      ,cast(SHIPPEDUNITS AS FLOAT64) AS QUANTITY
      ,cast(JSON_EXTRACT_SCALAR(orderedRevenue,'$.amount') as float64) * CASE 
    WHEN cast(startdate as Date) < '2025-09-22' THEN 1.12 ELSE 1.05 END AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(JSON_EXTRACT_SCALAR(orderedRevenue,'$.amount') as float64) * CASE 
    WHEN cast(startdate as Date) < '2025-09-22' THEN 1.12 ELSE 1.05 END as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,concat(asin, STARTDATE)  AS SALEORDERITEMCODE
      ,concat(asin, STARTDATE) AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity
      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,asin as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,fi.commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,'AMAZON B2B' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
      ,'Amazon B2B' as Grouped_Channel
      ,category_code as child_category_code
      ,'Amazon Vendor Partner' AS data_source
      ,p.Product_Bucket AS Product_Bucket   
    from 
    (
        select TSR.*, pl.COMMONSKU
            from maplemonk.zouk_avp_get_vendor_sales_report TSR
            left join (
                select * 
                    from 
                    (select upper(replace(SKU_Code,' ','')) COMMONSKU
                                ,upper(Channel_Product_Id) as product_id
                                ,row_number() over (partition by upper(Channel_Product_Id),upper(replace(SKU_Code,' ','')) order by 1 desc) rw
                        from maplemonk.zouk_unicommerce_get_product_listing 
                    )
                    where rw = 1
            )pl
            on lower(tsr.asin) = lower(pl.product_id)
            where cast(STARTDATE as date)  <= '2024-09-15'
    )fi
    left join (select * 
                  from (select marketplace_sku skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , Product_Bucket   
                                            , row_number()over (partition by marketplace_sku order by 1) rw 
                                    from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%amazon%')
                            where rw = 1
                    )    p 
    on lower(fi.commonsku) = lower(p.skucode)

UNION ALL

SELECT 
      NULL AS customer_id
      ,'AMAZON_VENDOR' AS shop_name
      ,'AMAZON_VENDOR' AS marketplace
      ,'AMAZON' AS CHANNEL
      ,'AMAZON_VENDOR' AS SOURCE
      ,concat(asin, STARTDATE) ORDER_ID
      ,concat(asin, STARTDATE) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(cast(STARTDATE as date) as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,ASIN as SKU
      ,null PRODUCT_ID
      ,null AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,NULL AS city
      ,NULL AS State
      ,'IN' AS Country
      ,NUll AS order_status
      ,cast(STARTDATE as date) AS Order_Date
      ,CAST(cast(STARTDATE as date) as datetime) ORDER_TIME
      ,cast(Units AS FLOAT64) AS QUANTITY
      ,cast(Revenue as float64) * CASE 
    WHEN cast(startdate as Date) < '2025-09-22' THEN 1.12 ELSE 1.05 END AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(Revenue as float64) * CASE 
    WHEN cast(startdate as Date) < '2025-09-22' THEN 1.12 ELSE 1.05 END as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,concat(asin, STARTDATE)  AS SALEORDERITEMCODE
      ,concat(asin, STARTDATE) AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,asin as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,p.commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,'AMAZON B2B' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
      ,'Amazon B2B' AS Grouped_Channel
      ,category_code as child_category_code
      ,'Amazon Vendor Partner' AS data_source
      ,p.Product_Bucket AS Product_Bucket   
    from (
        select ASIN
                , cast(DATETIME(TIMESTAMP(endTime), "Asia/Kolkata") as date) STARTDATE
                , pl.COMMONSKU
                , sum(orderedUnits) Units 
                ,sum(orderedRevenue) Revenue
            from MapleMonk.ZOUK_AVP_GET_VENDOR_REAL_TIME_SALES_REPORT TSR
            left join (
                select * 
                    from 
                    (select upper(replace(SKU_Code,' ','')) COMMONSKU
                                ,upper(Channel_Product_Id) as product_id
                                ,row_number() over (partition by upper(Channel_Product_Id),upper(replace(SKU_Code,' ','')) order by 1 desc) rw
                        from maplemonk.zouk_unicommerce_get_product_listing 
                    )
                    where rw = 1
            )pl
            on lower(tsr.asin) = lower(pl.product_id)
            where cast(DATETIME(TIMESTAMP(endTime), "Asia/Kolkata") as date) > '2024-09-15'
            group by 1,2,3

    ) fi
    left join (select * 
                  from (select channel_product_id skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                            , Product_Bucket   
                                            , row_number()over (partition by channel_product_id 
                                            order by 
                    (case when commonsku is not null and commonsku != '' then 0 else 1 end) asc,
                    (case when name is not null then 0 else 1 end) asc) rw 
                                    from zouk-wh.maplemonk.final_sku_master )
                            where rw = 1
                    )    p 
    on lower(fi.asin) = lower(p.skucode)


UNION ALL

SELECT 
      NULL AS customer_id
      ,marketplace AS shop_name
      ,marketplace AS marketplace
      ,marketplace AS CHANNEL
      ,marketplace AS SOURCE
      ,null as ORDER_ID
      ,null reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,null AS SHIPPING_LAST_UPDATE_DATE
      ,null as SKU
      ,null as PRODUCT_ID
      ,NULL AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,NULL AS city
      ,NULL AS State
      ,'IN' AS Country
      ,NUll AS order_status
      ,cast(COALESCE(SAFE.PARSE_DATE('%d-%m-%Y', Date),SAFE.PARSE_DATE('%d/%m/%Y', Date))  as date) AS Order_Date
      ,CAST(COALESCE(SAFE.PARSE_DATE('%d-%m-%Y', Date),SAFE.PARSE_DATE('%d/%m/%Y', Date)) as datetime) ORDER_TIME
      ,cast(Quantity AS FLOAT64) AS QUANTITY
      ,cast(Revenue as float64)  AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(Revenue as float64) as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,null  AS SALEORDERITEMCODE
      ,null AS SALES_ORDER_ITEM_ID
      ,cast(null as string) as AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,null as sku_code
      ,null AS PRODUCT_NAME_FINAL
      ,null AS PRODUCT_CATEGORY
      ,null AS PRODUCT_SUB_CATEGORY
      ,null as COLLECTION
      ,null as PRINT
      ,null as PRODUCT_TYPE
      ,null category_code
      ,null BAU_OFFLINE
      ,null BAU_ONLINE
      ,null as FINAL_TAX_RATE
      ,null commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,FINAL_MARKETPLACE
      ,MARKETPLACE_SEGMENT
      ,TYPE_OF_SALE
      ,Grouped_Channel
      ,null as child_category_code
      ,'AWS' as data_source
      ,cast(null as string) AS Product_Bucket   
      from 
      (
         select date
         ,replace(Revenue,',','') as Revenue
         ,quantity
         ,'FLIPKART_SOR' FINAL_MARKETPLACE
         ,'E-COMMERCE' MARKETPLACE_SEGMENT
         ,'FLIPKART' Channel
         ,'SALES' TYPE_OF_SALE 
         ,'Flipkart B2B' AS Grouped_Channel
         ,'FLIPKART_SOR' AS marketplace
         from MapleMonk.zouk_db_FLipkart_SOR
         
         union all

         select date
         ,replace(Revenue,',','') as Revenue
         ,quantity
         ,'FLIPKART' FINAL_MARKETPLACE
         ,'E-COMMERCE' MARKETPLACE_SEGMENT
         ,'FLIPKART' Channel
         ,replace('SALES',',','')  TYPE_OF_SALE 
         ,'Flipkart B2C' as Grouped_Channel
         ,'FLIPKART_FBF' AS marketplace
         from MapleMonk.zouk_db_FLipkart_FBF

        UNION ALL

        select date
         ,replace(Revenue,',','') as Revenue
         ,quantity
         ,'MYNTRA_B2B' FINAL_MARKETPLACE
         ,'E-COMMERCE' MARKETPLACE_SEGMENT
         ,'MYNTRA' Channel
         ,replace('SALES',',','')  TYPE_OF_SALE 
         ,'Mynta B2C' as Grouped_Channel
         ,'MYNTRA_SJIT' AS marketplace
         from MapleMonk.zouk_db_Myntra_SJIT

         UNION ALL

        select date
         ,replace(Revenue,',','') as Revenue
         ,quantity
         ,'MYNTRA_B2B' FINAL_MARKETPLACE
         ,'E-COMMERCE' MARKETPLACE_SEGMENT
         ,'MYNTRA' Channel
         ,replace('SALES',',','')  TYPE_OF_SALE 
         ,'Myntra B2B' as Grouped_Channel
         ,'MYNTRA_SOR' AS marketplace
         from MapleMonk.zouk_db_Myntra_SOR

         UNION ALL

        select date
         ,replace(Revenue,',','') as Revenue
         ,quantity
         ,'SWIGGY_INSTAMART' FINAL_MARKETPLACE
         ,'QUICK-COMMERCE' MARKETPLACE_SEGMENT
         ,'INSTAMART' Channel
         ,replace('SALES',',','')  TYPE_OF_SALE 
         ,'Swiggy Instamart B2B' as Grouped_Channel
         ,'SWIGGY_INSTAMART' AS marketplace
         from MapleMonk.zouk_db_Swiggy_Instamart

         UNION ALL

        select date
         ,replace(Revenue,',','') as Revenue
         ,quantity
         ,'BLINKIT' FINAL_MARKETPLACE
         ,'QUICK-COMMERCE' MARKETPLACE_SEGMENT
         ,'BLINKIT' Channel
         ,replace('SALES',',','')  TYPE_OF_SALE 
         ,'Blinkit B2B' AS Grouped_Channel
         ,'BLINKIT' AS marketplace
         from MapleMonk.zouk_db_Blinkit

      )
      where lower(concat(cast(last_day(COALESCE(SAFE.PARSE_DATE('%d-%m-%Y', Date),SAFE.PARSE_DATE('%d/%m/%Y', Date))) as string),MARKETPLACE))
      not in ( select distinct lower(concat(cast(last_day(order_date) as string),MARKETPLACE)) from maplemonk.s3_SKU_Level_Consolidated )

UNION ALL

SELECT 
      customer_id
      ,shop_name
      ,s.marketplace
      ,CHANNEL
      ,SOURCE
      ,ORDER_ID
      ,reference_code
      ,PHONE
      ,s.NAME
      ,EMAIL
      ,SHIPPING_LAST_UPDATE_DATE
      ,SKU
      ,PRODUCT_ID
      ,PRODUCT_NAME
      ,'IN' CURRENCY
      ,city
      ,State
      ,'IN' AS Country
      ,order_status
      , Order_Date
      , ORDER_TIME
      , QUANTITY
      , gross_sales_before_tax
      , DISCOUNT
      , TAX
      , SHIPPING_PRICE
      , SELLING_PRICE
      , OMS_ORDER_STATUS
      , SHIPPING_STATUS
      , FINAL_SHIPPING_STATUS
      ,SALEORDERITEMCODE
      ,SALES_ORDER_ITEM_ID
      ,CAST(NULL AS STRING) AS AWB
      ,cast(payment_gateway as string) as payment_gateway
      , payment_mode
      , COURIER
      , DISPATCH_DATE
      ,delivered_date
      , DELIVERED_STATUS
      , RETURN_FLAG
      , returned_quantity
      , returned_sales
      , cancelled_quantity
      , NEW_CUSTOMER_FLAG
      , cast(ACQUISITION_PRODUCT as string)  as ACQUISITION_PRODUCT
      , days_in_shipment
      ,null as ACQUISITION_DATE 
      , sku_code
      , PRODUCT_NAME_FINAL
      , coalesce(fsm.CATEGORY,s.PRODUCT_CATEGORY) AS PRODUCT_CATEGORY
      , PRODUCT_SUB_CATEGORY
      , COALESCE(fsm.COLLECTION,s.Collection) AS COLLECTION
      , COALESCE(fsm.PRINT,s.PRINT) AS PRINT
      , coalesce(fsm.PRODUCT_TYPE, s.PRODUCT_TYPE) AS PRODUCT_TYPE
      , coalesce(fsm.category_code, s.category_code) as category_code
      , s.BAU_OFFLINE
      , s.BAU_ONLINE
      , FINAL_TAX_RATE
      , COALESCE(fsm.commonsku,s.commonsku) AS Commonsku
      ,  warehouse
      ,   pincode
      , source_pincode
      ,FINAL_MARKETPLACE
      ,MARKETPLACE_SEGMENTs
      ,TYPE_OF_SALE
      ,Grouped_Channel
      ,s.category_code as child_category_code
      ,'AWS' as data_source
      ,s.Product_Bucket AS Product_Bucket   
      from maplemonk.s3_SKU_Level_Consolidated s
      LEFT JOIN (
        SELECT *
        FROM `MapleMonk.FINAL_SKU_MASTER`
        QUALIFY ROW_NUMBER() OVER (PARTITION BY LOWER(commonsku) ORDER BY 1) = 1
    ) fsm
    ON LOWER(s.SKU) = LOWER(fsm.commonsku)

    UNION ALL

SELECT 
      NULL AS customer_id
      ,'AMAZON_RETAIL_EZ' AS shop_name
      ,'AMAZON_RETAIL_EZ' AS marketplace
      ,'AMAZON' AS CHANNEL
      ,'RETAIL_EZ' AS SOURCE
      ,concat(asin, STARTDATE) ORDER_ID
      ,concat(asin, STARTDATE) reference_code
      ,null  AS PHONE
      ,null  AS NAME
      ,null  AS EMAIL
      ,cast(cast(STARTDATE as date) as timestamp) AS SHIPPING_LAST_UPDATE_DATE
      ,ASIN as SKU
      ,null PRODUCT_ID
      ,null AS PRODUCT_NAME
      ,'IN' CURRENCY
      ,NULL AS city
      ,NULL AS State
      ,'IN' AS Country
      ,NUll AS order_status
      ,cast(STARTDATE as date) AS Order_Date
      ,CAST(cast(STARTDATE as date) as datetime) ORDER_TIME
      ,cast(Units AS FLOAT64) AS QUANTITY
      ,cast(Revenue as float64) * CASE 
    WHEN cast(startdate as Date) < '2025-09-22' THEN 1.12 ELSE 1.05 END AS gross_sales_before_tax
      ,cast(0 as float64)  AS DISCOUNT
      ,cast(0 as float64)  TAX
      ,cast(0 as float64)  as SHIPPING_PRICE
      ,cast(Revenue as float64) * CASE 
    WHEN cast(startdate as Date) < '2025-09-22' THEN 1.12 ELSE 1.05 END as SELLING_PRICE
      ,null AS OMS_ORDER_STATUS
      ,null SHIPPING_STATUS
      ,null AS FINAL_SHIPPING_STATUS
      ,concat(asin, STARTDATE)  AS SALEORDERITEMCODE
      ,concat(asin, STARTDATE) AS SALES_ORDER_ITEM_ID
      ,cast(null as string) AWB
      ,NULL AS payment_gateway
      ,null as payment_mode
      ,null  COURIER
      ,null AS DISPATCH_DATE
      ,null AS delivered_date
      ,null DELIVERED_STATUS
      , null AS RETURN_FLAG
      ,null as returned_quantity
      ,null as returned_sales
      ,null as cancelled_quantity

      ,null AS NEW_CUSTOMER_FLAG
      ,NULL AS ACQUISITION_PRODUCT
      ,null as days_in_shipment
      ,NULL AS ACQUISITION_DATE
      ,asin as sku_code
      ,name AS PRODUCT_NAME_FINAL
      ,category AS PRODUCT_CATEGORY
      ,p.sub_category AS PRODUCT_SUB_CATEGORY
      ,collection as COLLECTION
      ,print as PRINT
      ,PRODUCT_TYPE as PRODUCT_TYPE
      ,category_code category_code
      ,BAU_OFFLINE BAU_OFFLINE
      ,BAU_ONLINE BAU_ONLINE
      ,TAX_RATE as FINAL_TAX_RATE
      ,p.commonsku
      ,null AS warehouse
      ,null  as pincode
      ,null source_pincode
      ,'AMAZON B2B' FINAL_MARKETPLACE
      ,'E-COMMERCE' MARKETPLACE_SEGMENT
      ,'SALES' TYPE_OF_SALE
      ,'Amazon B2B' as Grouped_Channel
      ,category_code as child_category_code
      ,'Amazon Vendor Partner' as data_source
      ,p.Product_Bucket AS Product_Bucket   
    from (
      
        select ASIN, STARTDATE, COMMONSKU, cast(Units as float64) Units, cast(Revenue as float64) Revenue
        from (
            select ASIN
                    , cast(DATETIME(TIMESTAMP(endTime), "Asia/Kolkata") as date) STARTDATE
                    , pl.COMMONSKU
                    , sum(orderedUnits) Units 
                    ,sum(orderedRevenue) Revenue
                from MapleMonk.Zouk_AVP_EZN_GET_VENDOR_REAL_TIME_SALES_REPORT TSREZ

                left join (
                    select * 
                        from 
                        (select upper(replace(SKU_Code,' ','')) COMMONSKU
                                    ,upper(Channel_Product_Id) as product_id
                                    ,row_number() over (partition by upper(Channel_Product_Id),upper(replace(SKU_Code,' ','')) order by 1 desc) rw
                            from maplemonk.zouk_unicommerce_get_product_listing 
                        )
                        where rw = 1
                )pl
                on lower(tsrez.asin) = lower(pl.product_id)
               where cast(DATETIME(TIMESTAMP(endTime), "Asia/Kolkata") as date) > '2024-09-15'
                group by 1,2,3
        )

        union all

        select ASIN
                , PARSE_DATE('%d-%m-%Y', Date) as STARTDATE
                , cast(null as string) as COMMONSKU
                , cast(sum(SAFE_CAST(REGEXP_REPLACE(Ordered_Units, r'[,\s]', '') as INT64)) as float64) as Units
                , cast(sum(SAFE_CAST(REGEXP_REPLACE(Ordered_Revenue, r'[₹,\s]', '') as FLOAT64)) as float64) as Revenue
            from MapleMonk.Zouk_AZ_Retail_EZ_Historical_Data
            where ASIN is not null and trim(ASIN) != ''

              and PARSE_DATE('%d-%m-%Y', Date) < (select min(cast(DATETIME(TIMESTAMP(endTime), "Asia/Kolkata") as date))
                                                  from MapleMonk.Zouk_AVP_EZN_GET_VENDOR_REAL_TIME_SALES_REPORT)
            group by 1,2
    ) fi
   left join (select * 
                    from (select channel_product_id skucode, name, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE
                                                , Product_Bucket   
                                                , row_number()over (partition by channel_product_id 
                                                order by 
                    (case when commonsku is not null and commonsku != '' then 0 else 1 end) asc,
                    (case when name is not null then 0 else 1 end) asc) rw 
                                        from zouk-wh.maplemonk.final_sku_master where lower(marketplace) like '%amazon%')
                                where rw = 1
                        )    p 
    on trim(lower(fi.asin)) = trim(lower(p.skucode))
;






CREATE OR REPLACE TABLE maplemonk.second_Final_customerID AS    
        WITH new_phone_numbers AS (
            SELECT 
                phone, 
                contact_num,
                19700000000 + ROW_NUMBER() OVER (ORDER BY contact_num ASC) AS maple_monk_id
            FROM (
                SELECT DISTINCT 
                    RIGHT(REGEXP_REPLACE(phone, '[^a-zA-Z0-9]+', ''), 10) AS contact_num, 
                    phone
                FROM maplemonk.zouk_Secondary_sales_consolidated_intermediate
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
                        FROM maplemonk.zouk_Secondary_sales_consolidated_intermediate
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

CREATE OR REPLACE TABLE maplemonk.zouk_Secondary_sales_consolidated AS
SELECT 
    COALESCE(m.maple_monk_id_phone, d.maple_monk_id) AS customer_id_final, 
    MIN(order_date) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS acquisition_date, 
    MIN(CASE WHEN LOWER(order_status) NOT IN ('cancelled') THEN order_date END) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS first_complete_order_date,
    m.*
FROM (
    SELECT
        c.maple_monk_id AS maple_monk_id_phone,
        o.*   
    FROM maplemonk.zouk_Secondary_sales_consolidated_intermediate o
    LEFT JOIN (
        SELECT * 
        FROM (
            SELECT 
                contact_num AS phone,
                maple_monk_id, 
                ROW_NUMBER() OVER (PARTITION BY contact_num ORDER BY maple_monk_id ASC) AS magic 
            FROM maplemonk.second_Final_customerID
        ) 
        WHERE magic = 1 
    ) c ON c.phone = RIGHT(REGEXP_REPLACE(o.phone, '[^a-zA-Z0-9]+', ''), 10)
) m
LEFT JOIN (
    SELECT DISTINCT 
        maple_monk_id, 
        email 
    FROM maplemonk.second_Final_customerID 
    WHERE contact_num IS NULL 
) d ON d.email = m.email;


ALTER TABLE maplemonk.zouk_Secondary_sales_consolidated 
    DROP COLUMN IF EXISTS new_customer_flag,
    DROP COLUMN IF EXISTS acquisition_product;

ALTER TABLE maplemonk.zouk_Secondary_sales_consolidated
    ADD COLUMN new_customer_flag STRING,
    ADD COLUMN new_customer_flag_month STRING,
    ADD COLUMN acquisition_product STRING,
    ADD COLUMN acquisition_channel STRING,
    ADD COLUMN acquisition_marketplace STRING;

UPDATE maplemonk.zouk_Secondary_sales_consolidated AS A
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
    FROM maplemonk.zouk_Secondary_sales_consolidated 
    
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw =1;


UPDATE maplemonk.zouk_Secondary_sales_consolidated
SET new_customer_flag = 
    CASE  
        WHEN new_customer_flag IS NULL AND (LOWER(order_status) IS NULL OR LOWER(order_status) NOT IN ('cancelled')) THEN 'New'
        WHEN new_customer_flag IS NULL AND LOWER(order_status) IN ('cancelled') THEN 'Yet to make completed order'
        ELSE new_customer_flag 
    END
    WHERE new_customer_flag IS NULL;

UPDATE maplemonk.zouk_Secondary_sales_consolidated AS A  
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
    FROM maplemonk.zouk_Secondary_sales_consolidated
) AS B  
WHERE A.order_id = B.order_id  
AND A.customer_id_final = B.customer_id_final and rw=1;

UPDATE maplemonk.zouk_Secondary_sales_consolidated
SET new_customer_flag_month = 
    CASE  
        WHEN new_customer_flag_month IS NULL AND (LOWER(order_status) IS NULL OR LOWER(order_status) NOT IN ('cancelled')) THEN 'New'
        ELSE new_customer_flag_month 
    END
    WHERE new_customer_flag_month IS NULL;  


CREATE OR REPLACE TEMPORARY TABLE temp_source_1 AS
SELECT customer_id_final,
    source AS channel, 
    shop_name AS marketplace
    FROM (SELECT *
            FROM(
                    SELECT 
                            customer_id_final, 
                            order_date,
                            source,
                            shop_name,
                            MIN(CASE WHEN LOWER(order_status) <> 'cancelled' THEN order_date END) OVER (PARTITION BY customer_id_final) AS firstOrderDate,
                            row_number() over (partition by customer_id_final order by ORDER_TIME) rw
                FROM maplemonk.zouk_Secondary_sales_consolidated 
            ) AS res  
            where rw =1
        )
WHERE order_date = firstOrderDate;

UPDATE maplemonk.zouk_Secondary_sales_consolidated AS a  
SET a.acquisition_channel = b.channel
FROM temp_source_1 AS b  
WHERE a.customer_id_final = b.customer_id_final;

UPDATE maplemonk.zouk_Secondary_sales_consolidated AS a  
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
        FROM  maplemonk.zouk_Secondary_sales_consolidated 
        )res  
WHERE order_date=firstorderdate and rw=1;

UPDATE maplemonk.zouk_Secondary_sales_consolidated AS A  
SET A.acquisition_product = B.product_name_final  
FROM (
    SELECT *
    FROM temp_product_1 
) AS B  
WHERE A.customer_id_final = B.customer_id_final;


Create or Replace Table maplemonk.zouk_Secondary_sales_consolidated as

select sc.*
       ,case when DATE_DIFF(current_date(), sc1.first_order_date, DAY) < 365 then 'NPD' else 'NON-NPD' end as SKU_NPD_BUCKET
      ,case when DATE_DIFF(current_date(), scp.first_order_date, DAY) < 365 then 'NPD' else 'NON-NPD' end as CATEGORY_NPD_BUCKET
      ,case when DATE_DIFF(current_date(), scpr.first_order_date, DAY) < 365 then 'NPD' else 'NON-NPD' end as PRINT_NPD_BUCKET
      ,DATE_DIFF(current_date(), sc1.first_order_date, month) as SKU_AGE
      ,DATE_DIFF(current_date(), scp.first_order_date, Month) as CATEGORY_AGE
      ,DATE_DIFF(current_date(), scpr.first_order_date, Month) as PRINT_AGE
      ,DATE_DIFF(current_date(), sc1.first_order_date, Day) as SKU_AGE_DAYS
      ,ABS(DATE_DIFF(scp.first_order_date, sc.Order_date, Month)) AS Category_Launch_Month


from maplemonk.zouk_secondary_sales_consolidated sc 
left join 
(  
    select lower(coalesce(SKU_CODE,sku)) as sku
        ,min(order_date) first_order_date 
    from maplemonk.zouk_secondary_sales_consolidated 
    group by 1
)sc1
on lower(sc1.sku) = lower(coalesce(sc.SKU_CODE,sc.sku))

left join 
(  
    select lower(PRODUCT_CATEGORY) as PRODUCT_CATEGORY
        ,min(order_date) first_order_date 
    from maplemonk.zouk_secondary_sales_consolidated 
    group by 1
)scp
on lower(scp.PRODUCT_CATEGORY) = lower((sc.PRODUCT_CATEGORY))

left join 
(  
    select lower(PRINT) as PRINT
        ,min(order_date) first_order_date 
    from maplemonk.zouk_secondary_sales_consolidated 
    group by 1
)scpr
on lower(scpr.PRINT) = lower((sc.PRINT))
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
            