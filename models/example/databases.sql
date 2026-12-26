{% set post_hook_sql %}{% raw %}
CREATE TABLE IF NOT EXISTS MAPLEMONK.UTM_MAPPING
(
  UTM_SOURCE STRING,
  UTM_MEDIUM STRING,
  SOURCE STRING,
  CHANNEL STRING
)
;


CREATE TABLE IF NOT EXISTS MAPLEMONK.ZOUK_SKU_MASTER
(
  SKUCODE STRING,
  NAME STRING,
  CATEGORY STRING,
  SUB_CATEGORY STRING
)
;

CREATE TABLE IF NOT EXISTS MAPLEMONK.SHOPIFY_ZOUKBAGS_UTM_PARAMETERS
(
  ID STRING,
  NAME STRING,
  CREATEDAT STRING,
  CUSTOMERJOURNEY JSON,
  CUSTOMERJOURNEYSUMMARY JSON,
  REFERRERURL STRING,
  REFERRALCODE STRING,
  LANDINGPAGEURL STRING,
  REFERRERDISPLAYTEXT STRING,
  LANDINGPAGEDISPLAYTEXT STRING
)
;

create or replace table zouk-wh.maplemonk.zouk_Shopify_UTM_Parameters as
        
    select ShopifyQL.*
            ,upper(coalesce(UTM_MAPPING.CHANNEL,ShopifyQL.ShopifyQL_Unmapped_Last_Source, UTM_MAPPING_REF.CHANNEL)) as ShopifyQL_MAPPED_CHANNEL
            ,upper(coalesce(UTM_MAPPING.SOURCE,ShopifyQL.ShopifyQL_Unmapped_Last_Source,UTM_MAPPING_REF.SOURCE)) as ShopifyQL_MAPPED_SOURCE
    from (select *
            from (
              
              select A.id
                        ,A.name
                        ,A.createdat
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.momentsCount') as int) Moments_Count
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.daysToConversion') as int) DaysToConvert
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.utmParameters.source') as string)  LastVisit_UTM_Source
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.utmParameters.medium') as string)  LastVisit_UTM_Medium

                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.source') as string)  LastVisit_NON_UTM_Source
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.utmParameters.campaign') as string)  LastVisit_UTM_Campaign

                        
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.firstVisit.utmParameters.source') as string)  FirstVisit_UTM_Source
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.firstVisit.utmParameters.medium') as string)  FirstVisit_UTM_Medium
                        ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.firstVisit.utmParameters.campaign') as string)  FirstVisit_UTM_Campaign

                        ,replace(JSON_EXTRACT_SCALAR(b,'$.id') ,'gid://shopify/CustomerVisit/','') Moment_ID
                        ,JSON_EXTRACT_SCALAR(b,'$.utmParameters.source')  Last_Moment_UTM_Source
                        ,JSON_EXTRACT_SCALAR(b,'$.utmParameters.medium')  Last_Moment_UTM_Medium
                        ,case when cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.momentsCount') as int) >1 
                              then cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.utmParameters.source') as string) 
                                else cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.firstVisit.utmParameters.source') as string)
                         end CJSummary_utm_source
                        ,referrerdisplaytext Referrer_Name
                        ,customerjourneysummary
                        ,customerjourney
        
                        ,coalesce(JSON_EXTRACT_SCALAR(b,'$.utmParameters.source') 
                                  ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.utmParameters.source') as string)
                                  ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.source') as string) 
                                 ) ShopifyQL_Unmapped_Last_Source 
                        ,coalesce(JSON_EXTRACT_SCALAR(b,'$.utmParameters.medium') 
                                  ,cast (JSON_EXTRACT_SCALAR(A.customerjourneysummary,'$.lastVisit.utmParameters.medium') as string)
                                  ) ShopifyQL_Unmapped_Last_Medium
                        ,rank() over (partition by A.name order by replace(JSON_EXTRACT_SCALAR(b,'$.id') ,'gid://shopify/CustomerVisit/','') desc) rw
                        from zouk-wh.maplemonk.Shopify_zoukbags_UTM_Parameters A
                        left join unnest(JSON_EXTRACT_ARRAY(JSON_EXTRACT(customerjourney, '$.moments'))) b 
            
                )
                where rw=1
            ) ShopifyQL

        left join (select *
                from (select *
                            , row_number() over (partition by lower(concat(ifnull(utm_source,''),ifnull(utm_medium,''))) order by 1) rw
                        from zouk-wh.maplemonk.UTM_MAPPING)
                        where rw=1 and lower(concat(ifnull(utm_source,''),ifnull(utm_medium,''))) is not null
            ) UTM_MAPPING
        on lower(concat(ifnull(ShopifyQL.ShopifyQL_Unmapped_Last_Source,''),ifnull(ShopifyQL_Unmapped_Last_Medium,''))) = lower(concat(ifnull(UTM_MAPPING.utm_source,''),ifnull(UTM_MAPPING.utm_medium,'')))
       
       left join (select *
                        from (select *
                                    , row_number() over (partition by lower(utm_source) order by 1) rw
                                from zouk-wh.maplemonk.utm_mapping)
                                where rw=1 and UTM_Source is not null
                    ) UTM_MAPPING_REF
                on lower(ShopifyQL.referrer_name) = lower(UTM_MAPPING_REF.utm_source)

 ; 
            

create or replace table zouk-wh.maplemonk.zouk_CHECKOUT_SOURCE as

    With CHECKOUT as (
                    WITH 
                        utm_source_cte AS (
                          
                          SELECT S.id, UPPER(JSON_EXTRACT_SCALAR(A,'$.value') ) AS utm_source
                          FROM zouk-wh.maplemonk.Shopify_zoukbags_ORDERS S
                          left join UNNEST(S.note_attributes) AS A
                          WHERE (LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%gokwik%' OR LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%shopflo%' OR
                                LOWER(S.tags) LIKE '%gokwik%' OR LOWER(S.tags) LIKE '%shopflo%')
                          AND LOWER(JSON_EXTRACT_SCALAR(A,'$.name')) = 'utm_source'

                        ),
                        utm_medium_cte AS (
                          
                          SELECT S.id, UPPER(JSON_EXTRACT_SCALAR(A,'$.value') ) AS utm_medium
                          FROM zouk-wh.maplemonk.Shopify_zoukbags_ORDERS S
                          left join UNNEST(S.note_attributes) AS A
                          WHERE (LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%gokwik%' OR LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%shopflo%' OR
                                LOWER(S.tags) LIKE '%gokwik%' OR LOWER(S.tags) LIKE '%shopflo%')
                          AND LOWER(JSON_EXTRACT_SCALAR(A,'$.name')) = 'utm_medium'

                        ),
                        utm_campaign_cte AS (

                         SELECT S.id, UPPER(JSON_EXTRACT_SCALAR(A,'$.value') ) AS utm_campaign
                          FROM zouk-wh.maplemonk.Shopify_zoukbags_ORDERS S
                          left join UNNEST(S.note_attributes) AS A
                          WHERE (LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%gokwik%' OR LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%shopflo%' OR
                                LOWER(S.tags) LIKE '%gokwik%' OR LOWER(S.tags) LIKE '%shopflo%')
                          AND LOWER(JSON_EXTRACT_SCALAR(A,'$.name')) = 'utm_campaign'

                        ),
                        utm_content_cte AS (

                          SELECT S.id, UPPER(JSON_EXTRACT_SCALAR(A,'$.value') ) AS utm_content
                          FROM zouk-wh.maplemonk.Shopify_zoukbags_ORDERS S
                          left join UNNEST(S.note_attributes) AS A
                          WHERE (LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%gokwik%' OR LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%shopflo%' OR
                                LOWER(S.tags) LIKE '%gokwik%' OR LOWER(S.tags) LIKE '%shopflo%')
                          AND LOWER(JSON_EXTRACT_SCALAR(A,'$.name')) = 'utm_content'
                          
                        )
                        
                        SELECT 
                          S.id,
                          S.tags,
                          source_cte.utm_source AS CHECKOUT_UTM_SOURCE,
                          medium_cte.utm_medium AS CHECKOUT_UTM_MEDIUM,
                          campaign_cte.utm_campaign AS CHECKOUT_UTM_CAMPAIGN,
                          content_cte.utm_content AS CHECKOUT_UTM_CONTENT
                        FROM
                          zouk-wh.maplemonk.Shopify_zoukbags_ORDERS S
                        LEFT JOIN utm_source_cte source_cte ON S.id = source_cte.id
                        LEFT JOIN utm_medium_cte medium_cte ON S.id = medium_cte.id
                        LEFT JOIN utm_campaign_cte campaign_cte ON S.id = campaign_cte.id
                        LEFT JOIN utm_content_cte content_cte ON S.id = content_cte.id
                        where (LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%gokwik%' OR LOWER(ARRAY_TO_STRING(note_attributes,',')) LIKE '%shopflo%' OR
                                LOWER(S.tags) LIKE '%gokwik%' OR LOWER(S.tags) LIKE '%shopflo%')
            )

    Select CHECKOUT.*
            ,coalesce(Upper(UTM_MAPPING.CHANNEL), upper(CHECKOUT_UTM_SOURCE),'DIRECT') as CHECKOUT_MAPPED_CHANNEL
            ,coalesce(Upper(UTM_MAPPING.CHANNEL), upper(CHECKOUT_UTM_SOURCE),'DIRECT') as CHECKOUT_MAPPED_SOURCE

    from CHECKOUT
    
    left join (select * 
                        from (select *
                                    , row_number() over (partition by lower(concat(ifnull(utm_source,''),ifnull(utm_medium,''))) order by 1) rw
                                    from zouk-wh.maplemonk.UTM_MAPPING)
                                    where rw=1 and lower(concat(ifnull(utm_source,''),ifnull(utm_medium,''))) is not null
                ) UTM_MAPPING
        on lower(concat(ifnull(CHECKOUT.CHECKOUT_UTM_SOURCE,''),ifnull(CHECKOUT_UTM_MEDIUM,''))) = lower(concat(ifnull(UTM_MAPPING.utm_source,''),ifnull(UTM_MAPPING.utm_medium,'')))
     
 ; 


    
CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_customers AS 
    
         select *,'Shopify_zoukbags' AS Shop_Name from zouk-wh.maplemonk.Shopify_zoukbags_CUSTOMERS
     ; 

create or replace table zouk-wh.maplemonk.Shopify_All_orders as


    select AO.*
            ,UPPER(ShopifyQL.shopifyql_mapped_channel) shopifyql_mapped_channel
            ,UPPER(ShopifyQL.shopifyql_mapped_source) shopifyql_mapped_source
            ,UPPER(ShopifyQL.FIRSTVISIT_UTM_SOURCE) Shopifyql_FIRSTVISIT_UTM_SOURCE
            ,UPPER(ShopifyQL.FirstVisit_UTM_Campaign) Shopifyql_FIRSTVISIT_UTM_CAMPAIGN
            ,upper(ShopifyQL.LastVisit_UTM_Campaign) Shopifyql_LAST_VISIT_UTM_CAMPAIGN
            ,UPPER(ShopifyQL.LAST_MOMENT_UTM_SOURCE) Shopifyql_LAST_MOMENT_UTM_SOURCE
            ,UPPER(ShopifyQL.LastVisit_NON_UTM_Source) Shopifyql_LAST_VISIT_NON_UTM_SOURCE
            ,UPPER(ShopifyQL.LAST_MOMENT_UTM_MEDIUM) Shopifyql_LAST_MOMENT_UTM_MEDIUM
            ,UPPER(ShopifyQL.FIRSTVISIT_UTM_MEDIUM) Shopifyql_FIRSTVISIT_UTM_MEDIUM
            ,safe_divide(ShopifyQL.MOMENTS_COUNT,count(1) over (partition by AO.name order by 1)) MOMENTS_COUNT
            ,safe_divide(ShopifyQL.DAYSTOCONVERT,count(1) over (partition by AO.name order by 1)) DAYSTOCONVERT
            ,UPPER(CHECKOUT.CHECKOUT_UTM_SOURCE) CHECKOUT_UTM_SOURCE
            ,UPPER(CHECKOUT.CHECKOUT_UTM_MEDIUM) CHECKOUT_UTM_MEDIUM
            ,UPPER(CHECKOUT.CHECKOUT_UTM_CONTENT) CHECKOUT_UTM_CONTENT
            ,UPPER(CHECKOUT.CHECKOUT_MAPPED_CHANNEL) CHECKOUT_MAPPED_CHANNEL
            ,UPPER(CHECKOUT.CHECKOUT_MAPPED_SOURCE) CHECKOUT_MAPPED_SOURCE
            ,UPPER(Referrer_Name) Referrer_Name
            ,UPPER(CHECKOUT.CHECKOUT_UTM_CAMPAIGN) CHECKOUT_UTM_CAMPAIGN
            ,UPPER(coalesce(LastVisit_UTM_Campaign,CHECKOUT_UTM_CAMPAIGN)) FINAL_UTM_CAMPAIGN
            ,Upper(coalesce(shopifyql_mapped_source,CHECKOUT_MAPPED_SOURCE,ShopifyQL.ShopifyQL_Unmapped_Last_Source,'Direct')) FINAL_UTM_SOURCE
            ,Upper(coalesce(shopifyql_mapped_channel,CHECKOUT_MAPPED_CHANNEL,ShopifyQL.ShopifyQL_Unmapped_Last_Source,'Direct')) FINAL_UTM_CHANNEL
            ,coalesce(JSON_EXTRACT_SCALAR(AO.SHIPPING_ADDRESS,'$.zip'),JSON_EXTRACT_SCALAR(AO.billing_address,'$.zip')) as pincode
            from (select *,'Shopify_zoukbags' AS Shop_Name 
                from zouk-wh.maplemonk.Shopify_zoukbags_ORDERS) AO

        left join zouk-wh.maplemonk.zouk_Shopify_UTM_Parameters ShopifyQL
        on AO.name = ShopifyQL.name

        left join zouk-wh.maplemonk.zouk_CHECKOUT_SOURCE CHECKOUT
        on AO.ID = CHECKOUT.ID

 ; 


ALTER TABLE zouk-wh.maplemonk.Shopify_All_orders 
RENAME COLUMN _AIRBYTE_Shopify_zoukbags_ORDERS_HASHID to _AIRBYTE_ORDERS_HASHID;  



CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_products AS  

    
     select *,'Shopify_zoukbags' AS Shop_Name from zouk-wh.maplemonk.Shopify_zoukbags_PRODUCTS
     ; 
   



ALTER TABLE zouk-wh.maplemonk.Shopify_All_products 
RENAME COLUMN _AIRBYTE_Shopify_zoukbags_PRODUCTS_HASHID to _AIRBYTE_PRODUCTS_HASHID;  


CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_products_variants AS  

     select *,'Shopify_zoukbags' AS Shop_Name from zouk-wh.maplemonk.Shopify_zoukbags_PRODUCTS_VARIANTS
     ; 

   


ALTER TABLE zouk-wh.maplemonk.SHOPIFY_ALL_PRODUCTS_VARIANTS 
RENAME COLUMN _AIRBYTE_Shopify_zoukbags_PRODUCTS_HASHID to _AIRBYTE_PRODUCTS_HASHID;  



CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_customers_addresses AS  
    
     select *,'Shopify_zoukbags' AS Shop_Name from zouk-wh.maplemonk.Shopify_zoukbags_CUSTOMERS_ADDRESSES
     ; 
  

CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_orders_items_discount AS

select dis_amount.order_id,
       LINE_ITEM_ID,
       DISCOUNT,
       discount_codes
       from 
       (
        SELECT order_id,
               LINE_ITEM_ID,
               SUM(cast(JSON_EXTRACT_SCALAR(c,'$.amount')as FLOAT64)) AS DISCOUNT
        from (
                SELECT A.id AS order_id,
                       JSON_EXTRACT_SCALAR(B,'$.id') AS LINE_ITEM_ID,
                      JSON_EXTRACT_ARRAY(B,'$.discount_allocations') AS discount_allocations     
                FROM zouk-wh.maplemonk.Shopify_All_orders A
                left join unnest(A.LINE_ITEMS)B)
                left join unnest(discount_allocations) C
                GROUP BY ORDER_ID,LINE_ITEM_ID
       )dis_amount

       LEFT JOIN (
          select * from (
            SELECT A.id AS order_id,
                  JSON_EXTRACT_SCALAR(B, "$.code") AS discount_codes    
            FROM 
                MAPLEMONK.Shopify_All_orders AS A
            left join UNNEST(A.discount_codes) AS B
          )
          qualify row_number() over(partition by order_id order by 1) = 1
        ) AS dis_codes
ON dis_amount.order_id = dis_codes.order_id;



CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_orders_items_tax AS
SELECT order_id,
      LINE_ITEM_ID,
      SUM(cast(JSON_EXTRACT_SCALAR(c,'$.price')as FLOAT64)) AS tax,
      AVG(cast(JSON_EXTRACT_SCALAR(c,'$.rate')as FLOAT64)) AS Tax_Rate     
    FROM(
    SELECT A.id AS order_id,
            JSON_EXTRACT_SCALAR(B,'$.id') AS LINE_ITEM_ID,
            JSON_EXTRACT_ARRAY(B,'$.tax_lines') AS tax_lines   
    FROM zouk-wh.maplemonk.Shopify_All_orders A
    left join unnest(A.LINE_ITEMS)B )x
    left join unnest(x.tax_lines) C
  group by order_id,LINE_ITEM_ID;



CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_Refunds AS  

    WITH 
        refund_line_items AS (
            SELECT 
                JSON_EXTRACT_SCALAR(refunds,'$.order_id') as order_id,
                JSON_EXTRACT_SCALAR(line_items,'$.line_item_id') as LINE_ITEM_ID,
                JSON_EXTRACT_SCALAR(refunds,'$.created_at') as refund_date,
                sum(cast(JSON_EXTRACT_SCALAR(line_items,'$.quantity') as float64)) as refund_quantity,
                sum(cast(JSON_EXTRACT_SCALAR(line_items,'$.subtotal') as float64 )) as refund_subtotal,
  
            FROM 
                zouk-wh.maplemonk.Shopify_All_orders A
                left join unnest(A.refunds) refunds
                left join unnest(JSON_EXTRACT_ARRAY(JSON_EXTRACT(refunds, '$.refund_line_items'))) line_items
                where JSON_EXTRACT_SCALAR(refunds,'$.order_id') is not null  
                group by 1,2,3
        ),
        
        order_adjustments AS (
            SELECT 
                JSON_EXTRACT_SCALAR(order_adj,'$.order_id') AS order_id,
                JSON_EXTRACT_SCALAR(refunds, '$.created_at') AS adjustment_date,
                sum(cast(JSON_EXTRACT_SCALAR(order_adj,'$.amount') as float64 )) adjustment
                
            FROM 
                zouk-wh.maplemonk.Shopify_All_orders A
                left join unnest(A.refunds) refunds
                left join unnest(JSON_EXTRACT_ARRAY(JSON_EXTRACT(refunds, '$.order_adjustments'))) order_adj  
            group by 1,2
        ),

        adj_refund as (
            Select distinct order_id, line_item_id, date 
                from 
                (
                select 
                    coalesce(rl.order_id,oa.order_id) order_id,
                    rl.line_item_id,
                    case 
                        when rl.refund_date = oa.adjustment_date then rl.refund_date
                        else coalesce(oa.adjustment_date, rl.refund_date)
                    end as date
                from 
                    refund_line_items rl
                    full outer join 
                    order_adjustments oa on rl.order_id = oa.order_id and rl.refund_date = oa.adjustment_date
                )
                
        ),

            refund_summary as (

            select ar.order_id,
                    ar.line_item_id,
                    ar.date,
                    ifnull(rl.refund_quantity,0) refund_quantity,
                    ifnull(rl.refund_subtotal,0) refund_subtotal,
                    ifnull(safe_divide(oa.adjustment,count(1) over (partition by ar.order_id, ar.date)),0) as Adjustment_amount,
                    (ifnull(rl.refund_subtotal,0) - 
                            ifnull(ifnull(safe_divide(oa.adjustment,count(1) over (partition by ar.order_id, ar.date)),0),0)) Total_Refund
                from adj_refund ar

                left join refund_line_items rl
                on ar.order_id = rl.order_id and ar.date = rl.refund_date  and ar.line_item_id = rl.line_item_id

                left join order_adjustments oa
                on ar.order_id = oa.order_id and ar.date = oa.adjustment_date


            ),

        aggregate_summary AS (
            SELECT
                order_id,
                line_item_id,
                date,
                sum(refund_quantity) AS Refund_Quantity,
                sum(Total_Refund) AS Refund_Amount,
                sum(Adjustment_amount) AS Adjustment_Amount,
                sum(refund_subtotal) AS Refund_Before_Adjustment
            FROM
                refund_summary
            GROUP BY
                order_id,
                line_item_id,
                date
        )

     SELECT
        asum.order_id,
        max(asum.date) as date,
        asum.line_item_id,
        SUM(asum.Refund_Quantity) AS Quantity,
        SUM(asum.Refund_Amount) AS Amount,
        SUM(asum.Adjustment_Amount) AS Adjustment_Amount,
        SUM(asum.Refund_Before_Adjustment) AS Refund_Before_Adjustment,
        ARRAY_AGG(
          STRUCT(
            date AS Refund_Date,
            CAST(asum.Refund_Quantity AS FLOAT64) AS Refund_Quantity,  
            CAST(asum.Adjustment_Amount AS FLOAT64) AS Adjustment_Amount,  
            CAST(asum.Refund_Amount AS FLOAT64) AS Refund_Amount 
          )
        ) AS Refund_Details
      FROM aggregate_summary asum
      GROUP BY asum.order_id, asum.line_item_id;


CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_orders_fulfillment AS

WITH UnnestedOrders AS (
  SELECT 
    JSON_EXTRACT_SCALAR(fulfillment, '$.order_id') AS order_id,
    JSON_EXTRACT_ARRAY(fulfillment, '$.line_items') AS line_item,
    JSON_EXTRACT_SCALAR(fulfillment, '$.tracking_number') AS AWB,
    JSON_EXTRACT_SCALAR(fulfillment, '$.tracking_company') AS Courier,
    JSON_EXTRACT_SCALAR(fulfillment, '$.shipment_status') AS SHIPPING_STATUS, 
    JSON_EXTRACT_SCALAR(fulfillment, '$.updated_at') AS shipping_status_update_date, 
    JSON_EXTRACT_SCALAR(fulfillment, '$.tracking_url') AS tracking_url,   
    DATE( cast(JSON_EXTRACT_SCALAR(fulfillment, '$.created_at') as timestamp))  AS Shipping_created_at

  FROM 
    zouk-wh.maplemonk.Shopify_All_orders,
    UNNEST(fulfillments) AS fulfillment
    where lower(JSON_EXTRACT_SCALAR(fulfillment, '$.status')) not like '%cancel%'
 )
 select * from (
  select us.*,JSON_EXTRACT_SCALAR(li, '$.id') AS Line_Item_ID 
        ,row_number() over(partition by order_id ,JSON_EXTRACT_SCALAR(li, '$.id')  order by cast(shipping_status_update_date as timestamp) desc )rw
  from UnnestedOrders us 
  left join unnest(line_item) li
 )
  where rw = 1;

   
create or replace table  zouk-wh.maplemonk.Shopify_All_orders_shipping_lines_discount as

    SELECT
        id as Order_ID,
        sum(cast(JSON_EXTRACT_SCALAR(da,'$.amount') as float64)) AS total_shipping_discount,  
    FROM
     zouk-wh.maplemonk.Shopify_All_orders
      left join unnest(shipping_lines)sl
      left join unnest(JSON_EXTRACT_ARRAY(JSON_EXTRACT(sl, '$.discount_allocations'))) da
      group by 1
       ;




CREATE OR REPLACE TABLE zouk-wh.maplemonk.Shopify_All_orders_items AS

WITH 
  CTE AS (
    SELECT 
       UPPER(coalesce(case when lower(tags) like '%mobile_app_android%' then 'Shopify Android APP' when lower(tags) like '%mobile_app_ios%' then 'Shopify IOS APP' end, LI.MARKETPLACE,AM.MARKETPLACE)) SHOP_NAME,
      CAST(ID AS STRING) AS ORDER_ID,
      NAME AS ORDER_NAME,
      CUSTOMER,
      JSON_EXTRACT_SCALAR(CUSTOMER, '$.default_address.name') AS NAME,
      PHONE,
      EMAIL,
      TAGS,
      JSON_EXTRACT_SCALAR(A, '$.id') AS LINE_ITEM_ID,
      JSON_EXTRACT_SCALAR(A, '$.sku') AS SKU,
      JSON_EXTRACT_SCALAR(A, '$.product_id') AS PRODUCT_ID,
      JSON_EXTRACT_SCALAR(A, '$.title') AS PRODUCT_NAME,
      CURRENCY,
      CASE
        WHEN CANCELLED_AT IS NOT NULL and lower(ifnull(fulfillment_status,'')) != 'fulfilled' THEN 'CANCELLED'
        ELSE 'SHOPIFY_PROCESSED'
      END AS ORDER_STATUS,
      DATETIME(FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', created_at, 'Asia/Kolkata')) AS ORDER_TIMESTAMP,
      CAST(JSON_EXTRACT_SCALAR(A, '$.price') AS FLOAT64) * CAST(JSON_EXTRACT_SCALAR(A, '$.quantity') AS FLOAT64) AS LINE_ITEM_SALES,
      (CAST(JSON_EXTRACT_SCALAR(TOTAL_SHIPPING_PRICE_SET, '$.presentment_money.amount') AS FLOAT64) /
      COUNT(ID) OVER(PARTITION BY ID ORDER BY ID)) AS SHIPPING_PRICE,
      CAST(JSON_EXTRACT_SCALAR(A, '$.price') AS FLOAT64) / (1 + CAST(JSON_EXTRACT_SCALAR(A, '$.tax_lines.rate') AS FLOAT64)) AS PRICE_BEFORE_TAX,
      CAST(JSON_EXTRACT_SCALAR(A, '$.quantity') AS INT64) AS QUANTITY,
      UPPER(coalesce(LN.CHANNEL,LI.channel,AM.Channel)) AS SOURCE,
      MOMENTS_COUNT,
      DAYSTOCONVERT,
      Shopifyql_LAST_VISIT_UTM_CAMPAIGN,
      Shopifyql_FIRSTVISIT_UTM_CAMPAIGN,
      SHOPIFYQL_FIRSTVISIT_UTM_SOURCE,
      SHOPIFYQL_MAPPED_SOURCE,
      SHOPIFYQL_MAPPED_CHANNEL,
      SHOPIFYQL_LAST_MOMENT_UTM_SOURCE,
      Shopifyql_LAST_VISIT_NON_UTM_SOURCE,
      Shopifyql_LAST_MOMENT_UTM_MEDIUM,
      Shopifyql_FIRSTVISIT_UTM_MEDIUM,
      CHECKOUT_UTM_SOURCE,
      CHECKOUT_UTM_MEDIUM,
      CHECKOUT_UTM_CAMPAIGN,
      CHECKOUT_UTM_CONTENT,
      FINAL_UTM_CAMPAIGN,
      FINAL_UTM_CHANNEL,
      FINAL_UTM_SOURCE,
      REFERRER_NAME,
      CHECKOUT_MAPPED_SOURCE,
      CHECKOUT_MAPPED_CHANNEL,
      PAYMENT_GATEWAY_NAMES AS GATEWAY,
      SHIPPING_ADDRESS,
      PINCODE,
      SO.app_id,
      SO.location_id,
      case when LOWER(ARRAY_TO_STRING(PAYMENT_GATEWAY_NAMES,',')) like any ('%cod%','%cash%') then 'COD' else 'PREPAID' end payment_mode
    FROM 
      zouk-wh.maplemonk.Shopify_All_orders SO
    LEFT JOIN 
      UNNEST(LINE_ITEMS) AS A

      LEFT JOIN (select * 
                  from (select *
                                ,row_number() over (partition by app_id order by 1) rw
                              from MAPLEMONK.APP_ID_MAPPING
                        ) where rw=1
                  ) AM

      ON cast(SO.APP_ID as string) = cast(AM.APP_ID as string)

      LEFT JOIN (select * 
                  from (select *
                                ,row_number() over (partition by LOCATION_ID order by 1) rw
                              from MAPLEMONK.APP_ID_MAPPING
                        ) where rw=1 and location_id is not null
                  ) LI

      ON cast(SO.location_id as string) = cast(LI.LOCATION_ID as string)

      LEFT JOIN (select * 
                  from (select *
                                ,row_number() over (partition by LOCATION_ID order by 1) rw
                              from MAPLEMONK.APP_ID_MAPPING
                        ) where rw=1 and location_id is not null
                  ) LN

      ON cast(SO.location_id as string) = '19196811' 
     AND TRIM(LOWER(REPLACE(IFNULL(tags, ''), ' ', ''))) LIKE CONCAT('%', LOWER(TRIM(REPLACE(LN.Channel, ' ', ''))), '%')

      
  )

SELECT 
  CTE.*,
  IFNULL(T.TAX_RATE, 0) AS TAX_RATE,
  IFNULL(D.DISCOUNT, 0) AS DISCOUNT,
  D.discount_codes,
  CTE.LINE_ITEM_SALES AS GROSS_SALES_AFTER_TAX,
  CTE.LINE_ITEM_SALES / (1 + IFNULL(T.TAX_RATE, 0)) AS GROSS_SALES_BEFORE_TAX,
  CASE 
    WHEN IFNULL(T.TAX, 0) = 0 THEN IFNULL(D.DISCOUNT, 0) 
    ELSE IFNULL(D.DISCOUNT, 0) / (1 + IFNULL(T.TAX_RATE, 0)) 
  END AS DISCOUNT_BEFORE_TAX,
  CASE 
    WHEN IFNULL(T.TAX, 0) = 0 THEN CTE.LINE_ITEM_SALES - IFNULL(D.DISCOUNT, 0) 
    ELSE CTE.LINE_ITEM_SALES / (1 + IFNULL(T.TAX_RATE, 0)) - IFNULL(D.DISCOUNT, 0) / (1 + IFNULL(T.TAX_RATE, 0)) 
  END AS NET_SALES_BEFORE_TAX,
  IFNULL(T.TAX, 0) AS TAX,
  CASE 
    WHEN IFNULL(T.TAX, 0) = 0 THEN CTE.LINE_ITEM_SALES - IFNULL(D.DISCOUNT, 0) - safe_divide(IFNULL(SD.TOTAL_SHIPPING_DISCOUNT, 0), COUNT(1) OVER (PARTITION BY CTE.ORDER_ID)) + IFNULL(T.TAX, 0) + CTE.SHIPPING_PRICE 
    ELSE CTE.LINE_ITEM_SALES / (1 + IFNULL(T.TAX_RATE, 0)) - IFNULL(D.DISCOUNT, 0) / (1 + IFNULL(T.TAX_RATE, 0)) - safe_divide(IFNULL(SD.TOTAL_SHIPPING_DISCOUNT, 0), COUNT(1) OVER (PARTITION BY CTE.ORDER_ID)) + IFNULL(T.TAX, 0) + CTE.SHIPPING_PRICE 
  END AS TOTAL_SALES_previous,

  (ifnull(cte.LINE_ITEM_SALES,0)) -  (ifnull(d.discount,0)) + (ifnull(cte.shipping_price,0)) as TOTAL_SALES,
  CASE 
    WHEN coalesce(R.AMOUNT,RO.AMOUNT) IS NOT NULL THEN 1
    ELSE 0 
  END AS IS_REFUND,
  coalesce(R.REFUND_DETAILS,RO.REFUND_DETAILS) REFUND_DETAILS,
  coalesce(R.QUANTITY,case when ro.order_id is not null then CTE.QUANTITY end)AS REFUND_QUANTITY,
  coalesce(R.AMOUNT,safe_divide(IFNULL(RO.AMOUNT, 0), COUNT(1) OVER (PARTITION BY CTE.ORDER_ID)))  AS REFUND_VALUE,
  coalesce(R.DATE,RO.DATE) as REFUND_DATE,
  F.AWB,
  F.COURIER,
  F.SHIPPING_STATUS,
  F.SHIPPING_STATUS_UPDATE_DATE,
  F.TRACKING_URL,
  F.SHIPPING_CREATED_AT,
  safe_divide(IFNULL(SD.TOTAL_SHIPPING_DISCOUNT, 0), COUNT(1) OVER (PARTITION BY CTE.ORDER_ID)) AS TOTAL_SHIPPING_DISCOUNT
FROM 
  CTE
LEFT JOIN 
  zouk-wh.maplemonk.Shopify_All_orders_items_tax T
ON 
  CTE.ORDER_ID = CAST(T.ORDER_ID AS STRING) AND CTE.LINE_ITEM_ID = CAST(T.LINE_ITEM_ID AS STRING)
LEFT JOIN 
  zouk-wh.maplemonk.Shopify_All_orders_items_discount D
ON 
  CTE.ORDER_ID = CAST(D.ORDER_ID AS STRING) AND CTE.LINE_ITEM_ID = CAST(D.LINE_ITEM_ID AS STRING)
LEFT JOIN 
 (select * from zouk-wh.maplemonk.Shopify_All_Refunds where LINE_ITEM_ID is not null) R
ON 
  CTE.ORDER_ID = CAST(R.ORDER_ID AS STRING) AND CTE.LINE_ITEM_ID = CAST(R.LINE_ITEM_ID AS STRING)
LEFT JOIN 
  zouk-wh.maplemonk.Shopify_All_orders_fulfillment F
ON 
  CTE.ORDER_ID = CAST(F.ORDER_ID AS STRING) AND CTE.LINE_ITEM_ID = CAST(F.LINE_ITEM_ID AS STRING)
LEFT JOIN 
  zouk-wh.maplemonk.Shopify_All_orders_shipping_lines_discount SD
ON 
  CTE.ORDER_ID = CAST(SD.ORDER_ID AS STRING)
  
LEFT JOIN 
(select * from zouk-wh.maplemonk.Shopify_All_Refunds where LINE_ITEM_ID is null) RO
ON 
    CTE.ORDER_ID = CAST(RO.ORDER_ID AS STRING) AND R.ORDER_ID IS NULL;




CREATE OR REPLACE TABLE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE AS

SELECT 
  O.SHOP_NAME,
  COALESCE(O.SHOP_NAME,'SHOPIFY') AS marketplace,
  O.ORDER_ID,
  O.ORDER_NAME,
  JSON_EXTRACT_SCALAR(O.CUSTOMER, '$.id') AS customer_id,
  O.Name,
  O.EMAIL,
  O.PHONE,
  O.Tags,
  O.LINE_ITEM_ID,
  O.SKU,
  O.PRODUCT_ID,
  O.CURRENCY,
  O.IS_REFUND,
  UPPER(JSON_EXTRACT_SCALAR(O.shipping_address, '$.city')) AS shipping_city,
  UPPER(JSON_EXTRACT_SCALAR(O.shipping_address, '$.province')) AS shipping_State,
  CASE
    WHEN CD.city IS NULL OR CD.city = '' THEN 'NA'
    ELSE UPPER(CD.city)
  END AS city,
  CASE
    WHEN CD.province IS NULL OR CD.province = '' THEN 'NA'
    ELSE UPPER(CD.province)
  END AS state,
  CASE
    WHEN P.title = '' THEN 'NA'
    ELSE UPPER(P.title)
  END AS product_name,
  CASE
    WHEN P.product_type = '' THEN 'NA'
    ELSE UPPER(P.product_type)
  END AS category,
  O.order_status Pre_Order_Status,
  case when Upper(O.shop_name) like '%SHOPIFY POS%' then coalesce(O.order_timestamp,O.Shipping_created_at) else O.order_timestamp end as order_timestamp,
  O.LINE_ITEM_SALES,
  O.QUANTITY,
  O.Refund_Quantity,
  O.Refund_Value,
  O.TAX,
  O.TAX_RATE,
  O.DISCOUNT,
  O.discount_codes,
  O.DISCOUNT_BEFORE_TAX,
  O.GROSS_SALES_AFTER_TAX,
  O.GROSS_SALES_BEFORE_TAX,
  O.NET_SALES_BEFORE_TAX,
  (IFNULL(O.SHIPPING_PRICE, 0) - IFNULL(O.TOTAL_SHIPPING_DISCOUNT, 0)) AS SHIPPING_PRICE,
  IFNULL(O.TOTAL_SALES, 0) -  ifnull(safe_divide(ifnull(RF_Refund_Value,0),count(*) over(partition by ORDER_ID , 
                                                              DATE(cast(O.Shipping_created_at as timestamp)),
                                                              case when IFNULL(O.TOTAL_SALES, 0) > 0 then 1 else 0 end )),0)  AS TOTAL_SALES,
  CASE WHEN (O.Source = 'EBO ONLINE FULFILLMENT ORDERS' OR REGEXP_CONTAINS(IFNULL(O.Tags,''), r'(^|,\s*)K6(,|$)')) AND EM.Store IS NOT NULL THEN UPPER(TRIM(EM.Store)) ELSE O.Source END AS Source,
  O.MOMENTS_COUNT,
  O.DAYSTOCONVERT,
  O.SHOPIFYQL_FIRSTVISIT_UTM_SOURCE,
  O.SHOPIFYQL_MAPPED_SOURCE,
  O.SHOPIFYQL_MAPPED_CHANNEL,
  O.SHOPIFYQL_LAST_MOMENT_UTM_SOURCE,
  O.Shopifyql_LAST_VISIT_NON_UTM_SOURCE,
  O.Shopifyql_FIRSTVISIT_UTM_MEDIUM,
  O.Shopifyql_LAST_MOMENT_UTM_MEDIUM,
  case when O.SHOP_NAME like '%POS%' then (CASE WHEN (O.Source = 'EBO ONLINE FULFILLMENT ORDERS' OR REGEXP_CONTAINS(IFNULL(O.Tags,''), r'(^|,\s*)K6(,|$)')) AND EM.Store IS NOT NULL THEN UPPER(TRIM(EM.Store)) ELSE O.SOURCE END) ELSE O.FINAL_UTM_CHANNEL end FINAL_UTM_CHANNEL,
  O.FINAL_UTM_CAMPAIGN,
  O.FINAL_UTM_SOURCE,
  O.Referrer_Name,
  O.CHECKOUT_MAPPED_SOURCE,
  O.CHECKOUT_MAPPED_CHANNEL,
  O.REFUND_DETAILS,
  O.AWB,
  UPPER(O.Courier) AS Courier,
  UPPER(O.Shipping_status) AS SHIPPING_STATUS,
  O.shipping_status_update_date,
  O.tracking_url,
  O.Shipping_created_at,
  O.GATEWAY,
  O.payment_mode,
  O.location_id,
  O.pincode
FROM 
  zouk-wh.maplemonk.Shopify_All_orders_items O
LEFT JOIN 
  zouk-wh.maplemonk.Shopify_All_products P ON cast(O.PRODUCT_ID as string) = cast(P.id as string)
LEFT JOIN 
  (SELECT 
     customer_id, 
     city, 
     province,  
     ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY id DESC) AS rowid
   FROM 
     zouk-wh.maplemonk.Shopify_All_customers_addresses) AS CD
  ON JSON_EXTRACT_SCALAR(O.CUSTOMER, '$.id') = CAST(CD.customer_id AS STRING)
  AND cast(CD.rowid as int) = 1


LEFT JOIN (
  SELECT UPPER(TRIM(Staff_Name)) AS staff_key, ANY_VALUE(Store) AS Store
  FROM zouk-wh.MapleMonk.Zouk_EBO_Employee_Mapping
  WHERE Staff_Name IS NOT NULL
  GROUP BY 1
) EM
  ON EM.staff_key = UPPER(TRIM(REGEXP_EXTRACT(O.Tags, r'staff:([^,]+)')))


LEFT JOIN (
      
      select ORDER_ID refund_Order_ID 
            ,DATE(cast(REFUND_DATE as timestamp)) as REFUND_DATE
            ,sum(ifnull(TOTAL_SALES,0)) RF_Refund_Value  

      from zouk-wh.maplemonk.Shopify_All_orders_items 
      where Upper(shop_name) like '%SHOPIFY POS%' and IS_REFUND = 1 
      group by 1,2
   )RF
   on rf.refund_Order_ID = O.ORDER_ID and RF.REFUND_DATE = DATE(cast(O.Shipping_created_at as timestamp)) and IFNULL(O.TOTAL_SALES, 0) > 0




;



            
CREATE OR REPLACE TABLE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_TEMP_Category as

select fi.*
  ,coalesce(p.commonsku,p1.commonsku, fi.SKU) AS SKU_CODE
  ,Upper(coalesce(p.name,p1.name,fi.product_name)) as PRODUCT_NAME_Final
  ,coalesce(Upper(p.CATEGORY),p1.CATEGORY,upper(fi.category)) AS Product_Category
  ,Upper(coalesce(p.sub_category,p1.sub_category)) as Product_Sub_Category
  ,Upper(coalesce(p.collection,p1.collection)) Collection
  ,upper(coalesce(p.print,p1.print)) PRINT
  ,coalesce(p.category_code,p1.category_code) category_code
  ,upper(coalesce(p.PRODUCT_TYPE,p1.PRODUCT_TYPE)) PRODUCT_TYPE
  ,coalesce(p.BAU_OFFLINE,p1.BAU_OFFLINE) BAU_OFFLINE
  ,coalesce(p.BAU_ONLINE,p1.BAU_ONLINE) BAU_ONLINE
  ,coalesce(p.TAX_RATE,p1.TAX_RATE) FINAL_TAX_RATE
  ,upper(coalesce(p.Brand,p1.Brand,'ZOUK')) AS Brand
  ,mm.FINAL_MARKETPLACE
  ,mm.Marketplace_Segments
  ,mm.TYPE_OF_SALE
  ,mm.Channel
  ,mm.Grouped_Channel
  ,CASE 
    WHEN LOWER(payment_mode) = 'cod' THEN 
        CASE 
            WHEN LOWER(tags) LIKE '%cod - good to dispatch%' OR LOWER(pre_order_status) LIKE '%cancel%' 
                THEN 'Order Verified'
            ELSE 'Order Verification Pending'
        END
    ELSE NULL
END AS cod_verification_status
  ,case when upper(SHOP_NAME) ='SHOPIFY POS' and IS_REFUND = 1 and orders = 1 then 'Cancelled'
        when lower(tags) like 'return' then 'Return'
        when lower(tags) like 'exchange' then 'Exchange' 
    else pre_order_status end  AS order_status 
  ,coalesce(p.Product_Bucket,p1.Product_Bucket) as Product_Bucket   

from zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE fi
left join (select * 
                        from (select marketplace_sku skucode, name,brand, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE,
                                   Product_Bucket,   
                                   row_number() over (partition by lower(replace(marketplace_sku,' ','')) order by length(ifnull(Category_Code,'')) desc ) rw 
                                   from zouk-wh.maplemonk.final_sku_master)
                        where rw = 1
                )    p 
  on lower(replace(fi.sku,' ','')) = lower(replace(p.skucode,' ',''))

left join (select * 
                        from (select Channel_Product_Id skucode, name,brand, category, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE,
                                   Product_Bucket,   
                                   row_number() over (partition by lower(replace(Channel_Product_Id,' ','')) order by length(ifnull(Category_Code,'')) desc) rw 
                                   from zouk-wh.maplemonk.final_sku_master)
                        where rw = 1
                )p1 
  on lower(replace(fi.sku,' ','')) = lower(replace(p1.skucode,' ',''))


LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from maplemonk.zouk_db_new_marketplace_mapping
                        ) 
                where rw =1
            ) mm
    ON lower(fi.marketplace) = lower(mm.marketplace)

LEFT JOIN ( 
      select ORDER_ID refund_Order_ID 
            ,count(distinct order_timestamp) as orders
           
      from zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE 
      where Upper(shop_name) like '%SHOPIFY POS%'
      group by 1
   )RF
   on rf.refund_Order_ID = fi.ORDER_ID

;

CREATE OR REPLACE TABLE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE AS 
SELECT * FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_TEMP_Category;


CREATE OR REPLACE TABLE zouk-wh.maplemonk.zouk_Shopify_Final_customerID AS
    
WITH new_phone_numbers AS (
    SELECT phone, contact_num, 19700000000 + ROW_NUMBER() OVER (ORDER BY contact_num ASC) AS maple_monk_id
    FROM (
        SELECT DISTINCT RIGHT(REGEXP_REPLACE(REPLACE(phone, ' ', ''), r'[^a-zA-Z0-9]+', ''), 10) AS contact_num, phone
        FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE
    ) a
),
int AS (
    SELECT contact_num, email, COALESCE(maple_monk_id, id2) AS maple_monk_id
    FROM (
        SELECT contact_num, email, maple_monk_id, 19800000000 + ROW_NUMBER() OVER (PARTITION BY maple_monk_id IS NULL ORDER BY email ASC) AS id2
        FROM (
            SELECT DISTINCT COALESCE(p.contact_num, RIGHT(REGEXP_REPLACE(e.contact_num, r'[^a-zA-Z0-9]+', ''), 10)) AS contact_num, e.email, maple_monk_id
            FROM (
                SELECT REPLACE(phone, ' ', '') AS contact_num, email 
                FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE
            ) e
            LEFT JOIN new_phone_numbers p 
            ON p.contact_num = RIGHT(REGEXP_REPLACE(e.contact_num, r'[^a-zA-Z0-9]+', ''), 10)
        ) a
    ) b        
) 
SELECT contact_num, email, maple_monk_id
FROM int
WHERE COALESCE(contact_num, email) IS NOT NULL;

CREATE OR REPLACE TABLE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS AS

SELECT 
  COALESCE(m.maple_monk_id_phone, d.maple_monk_id) AS Shopify_customer_id_final,
  MIN(CAST(ORDER_TIMESTAMP AS DATE)) OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) AS shopify_acquisition_date,
  MIN(CASE 
         WHEN LOWER(order_status) NOT IN ('cancelled') 
         THEN CAST(ORDER_TIMESTAMP AS DATE) 
      END) 
      OVER (PARTITION BY COALESCE(m.maple_monk_id_phone, d.maple_monk_id)) 
      AS shopify_first_complete_order_date,
  m.*,  
  CASE 
    WHEN LOWER(order_status) NOT LIKE '%cancel%' 
         AND cod_verification_status = 'Order Verified' 
         AND UPPER(tags) LIKE '%BITESPEED-COD-CONFIRM%' OR UPPER(tags) LIKE '%COD-CONFIRMED-BITESPEED%' OR UPPER(tags) LIKE '%COD-BITESPEED-CONFIRMED%'
         THEN 'WhatsApp'  
    WHEN LOWER(order_status) LIKE '%cancel%' 
         AND cod_verification_status = 'Order Verified' 
         AND UPPER(tags) LIKE '%BITESPEED-COD-CANCELLED%' 
         THEN 'WhatsApp'
    WHEN LOWER(order_status) NOT LIKE '%cancel%'
        AND cod_verification_status = 'Order Verified'
        AND UPPER(tags) LIKE '%EXOTEL-COD-CONFIRMED%'
        THEN 'IVR'
    WHEN LOWER(order_status) LIKE '%cancel%'
        AND cod_verification_status = 'Order Verified'
        AND UPPER(tags) LIKE '%EXOTEL-COD-CANCELLED%'
        THEN 'IVR'
    WHEN LOWER(order_status) LIKE '%cancel%' 
         AND cod_verification_status = 'Order Verified' 
         AND LOWER(tags) LIKE '%mahima%' OR LOWER(tags) LIKE '%nahida%' 
         THEN 'PHONE'
    WHEN LOWER(order_status) NOT LIKE '%cancel%' 
         AND cod_verification_status = 'Order Verified' 
         AND LOWER(tags) LIKE '%mahima%' OR LOWER(tags) LIKE '%nahida%' 
         THEN 'PHONE'
    WHEN LOWER(order_status) LIKE '%cancel%' 
         AND cod_verification_status = 'Order Verified' 
         AND LOWER(tags) LIKE '%no response%' 
         THEN 'NO RESPONSE' 
    ELSE NULL
  END AS cod_medium,
  REGEXP_EXTRACT(tags, r'staff:([^,]+)') AS Staff_Name,
  
  CASE 
    WHEN LOWER(tags) LIKE '%nahida%' THEN 'Nahida'
    WHEN LOWER(tags) LIKE '%mahima%' THEN 'Mahima'
    ELSE NULL
  END AS CX_Team_Member,

  CASE WHEN LOWER(tags) LIKE '%express shipping%' and LOWER(tags) like '%express above 40%' THEN 'Paid Express'
      WHEN LOWER(tags) LIKE '%express shipping%' and LOWER(tags) like '%express below 40%' THEN 'Free Express'
    ELSE 'Standard'
  END AS Shipping_Type,

  CASE WHEN LOWER(tags) LIKE '%redispatch%' THEN 1 ELSE 0 END AS Redispatch_Flag,

  CASE WHEN IFNULL(m.IS_REFUND,0) = 1 THEN 1 ELSE 0 END AS Refund_Flag,

    cl.Channel AS Review_Channel,
    CAST(cl.Rating AS INT64) As Customer_Rating,
    cl.Review AS Customer_Review,

    gk.UTM_Source,
    gk.UTM_Medium,
    gk.GK_Source,
    gk.Utm_Campaign,
    gk.Campaign,
    gk.Journey_Time,
    gk.Utm_Term,
    gk.Utm_Content,
    gk.Origin_Referrer,
    gk.Landing_Page

FROM (
  SELECT
    c.maple_monk_id AS maple_monk_id_phone,
    o.*
  FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS_INTERMEDIATE o
  LEFT JOIN (
    SELECT contact_num AS phone, maple_monk_id
    FROM (
      SELECT contact_num, maple_monk_id,
        ROW_NUMBER() OVER (PARTITION BY contact_num ORDER BY maple_monk_id ASC) AS magic
      FROM zouk-wh.maplemonk.zouk_Shopify_Final_customerID
    )
    WHERE magic = 1
  ) c
  ON c.phone = RIGHT(REGEXP_REPLACE(o.phone, r'[^a-zA-Z0-9]+', ''), 10)
) m
LEFT JOIN (
  SELECT DISTINCT maple_monk_id, email
  FROM zouk-wh.maplemonk.zouk_Shopify_Final_customerID
  WHERE contact_num IS NULL
) d
ON d.email = m.email

LEFT JOIN (
  SELECT * FROM (
      SELECT
        'CLICKPOST' AS Channel, 
        Email_id AS Email,
        Rating,
        Customer_Comment as Review,
        2 as Priority 
      FROM `MapleMonk.Zouk_clickpost`
      
      UNION ALL

      SELECT
        'NPS' AS Channel,
        Email_Address AS Email,
        How_likely_is_it_that_you_would_recommend_Zouk_to_your_colleague_or_friend_ AS Rating,
        Can_you_please_explain_a_little_on_your_rating_from_previous_question_ AS Review,
        3 as Priority 
      FROM `MapleMonk.Zouk_NPS_Review`

      UNION ALL

      SELECT
        'JudgeMe' AS Channel,
        Reviewer_Email AS Email,
        Rating AS Rating,
        Body AS Review,
        1 as Priority 
      FROM `MapleMonk.Zouk_judgeme`
  )
  QUALIFY ROW_NUMBER() OVER(PARTITION BY lower(Email) ORDER BY Priority ASC, Rating DESC) = 1
) cl
ON lower(m.email) = lower(cl.email)

LEFT JOIN (
    select Shopify_Order_Name,
        UPPER(Utm_Source) AS UTM_Source,
        Upper(Utm_Medium) AS UTM_Medium,
        CASE WHEN LOWER(Utm_Source) like '%bitespeed%' AND LOWER(Utm_Campaign) LIKE ANY ('%broadcast%','bc%') THEN "Bitespeed Broadcast"
            WHEN LOWER(Utm_Source) like '%bitespeed%' AND NOT(LOWER(Utm_Campaign) LIKE ANY ('%broadcast%','bc%')) THEN "Bitespeed Journey"
            WHEN LOWER(Utm_Source) LIKE '%kwik%' THEN "Kwikengage Journey"
            WHEN LOWER(Utm_Source) LIKE '%nector%' THEN "Nector"
            WHEN LOWER(Utm_Source) LIKE '%judgeme%' THEN 'Judgeme'
            WHEN LOWER(Utm_Source) LIKE '%moengage%' THEN 'MoEngage'
            ELSE 'Unowned' END AS GK_Source,
        CASE 
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE '_vc_%' THEN 'Add To Cart - VC'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_premium_ba%' THEN 'Premium PDP Browse'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_slings_bac%' THEN 'Collection view sling'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_backpack_ba%' THEN 'Browse Abandon - Backpack'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_office_ba%' THEN 'Browse Abandon - Office'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_slings_ba%' THEN 'Browse Abandon - Slings'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_office_bac%'  THEN 'Collection view office'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_backpack_bac%' THEN 'Collection view Backpack'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_all_checkout%' THEN 'Checkout Abandoned'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_all_atc%' THEN 'Add To Cart'
          WHEN LOWER(Utm_Source) LIKE '%bitespeed%' AND LOWER(Utm_Campaign) LIKE 'revamped_ai_calling%' THEN 'AI Calling'
          WHEN LOWER(Utm_Source) LIKE '%bitespeed%' AND LOWER(Utm_Campaign) LIKE 'jr_atc_%' THEN 'Add To Cart'
            ELSE Utm_Campaign   
        END AS Utm_Campaign,
        Utm_Campaign AS Campaign,
        REGEXP_EXTRACT(LOWER(Utm_Campaign), r'(d[0-9]+_[0-9]+(?:min|hr))') AS Journey_Time,
        Utm_Term,
        Utm_Content,
        Origin_Referrer,
        Landing_Page
    from `MapleMonk.zouk_db_gokwik_csv_from_mail` 

    UNION ALL

    select Shopify_Order_Name,
        UPPER(Utm_Source) AS UTM_Source,
        Upper(Utm_Medium) AS UTM_Medium,
        CASE WHEN LOWER(Utm_Source) like '%bitespeed%' AND LOWER(Utm_Campaign) LIKE ANY ('%broadcast%','bc%') THEN "Bitespeed Broadcast"
            WHEN LOWER(Utm_Source) like '%bitespeed%' AND NOT(LOWER(Utm_Campaign) LIKE ANY ('%broadcast%','bc%')) THEN "Bitespeed Journey"
            WHEN LOWER(Utm_Source) LIKE '%kwik%' THEN "Kwikengage Journey"
            WHEN LOWER(Utm_Source) LIKE '%nector%' THEN "Nector"
            WHEN LOWER(Utm_Source) LIKE '%judgeme%' THEN 'Judgeme'
            WHEN LOWER(Utm_Source) LIKE '%moengage%' THEN 'MoEngage'
            ELSE 'Unowned' END AS GK_Source,
        CASE 
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE '_vc_%' THEN 'Add To Cart - VC'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_premium_ba%' THEN 'Premium PDP Browse'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_slings_bac%' THEN 'Collection view sling'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_backpack_ba%' THEN 'Browse Abandon - Backpack'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_office_ba%' THEN 'Browse Abandon - Office'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_slings_ba%' THEN 'Browse Abandon - Slings'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_office_bac%'  THEN 'Collection view office'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_backpack_bac%' THEN 'Collection view Backpack'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_all_checkout%' THEN 'Checkout Abandoned'
          WHEN LOWER(Utm_Source) LIKE '%kwik%' AND LOWER(Utm_Campaign) LIKE 'jr_all_atc%' THEN 'Add To Cart'
          WHEN LOWER(Utm_Source) LIKE '%bitespeed%' AND LOWER(Utm_Campaign) LIKE 'revamped_ai_calling%' THEN 'AI Calling'
          WHEN LOWER(Utm_Source) LIKE '%bitespeed%' AND LOWER(Utm_Campaign) LIKE 'jr_atc_%' THEN 'Add To Cart'
            ELSE Utm_Campaign   
        END AS Utm_Campaign,
        Utm_Campaign As Campaign,
        Null as Journey_Time,
        Utm_Term,
        Utm_Content,
        Origin_Referrer,
        Landing_Page
    from `MapleMonk.Zouk_Gokwik_Previous_Data` 

) gk
ON Trim(lower(gk.Shopify_Order_Name)) = Trim(lower(m.Order_Name))

;


ALTER TABLE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
ADD COLUMN shopify_new_customer_flag STRING,
ADD COLUMN shopify_new_customer_flag_month STRING,
ADD COLUMN shopify_acquisition_product STRING,
ADD COLUMN shopify_acquisition_channel STRING,
ADD COLUMN shopify_acquisition_source STRING;


UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS AS A
SET A.shopify_new_customer_flag = B.flag
FROM (
    SELECT DISTINCT order_id,
           Shopify_customer_id_final,
           ORDER_TIMESTAMP,
           CASE
               WHEN DATE(ORDER_TIMESTAMP) = shopify_first_complete_order_date THEN 'New'
               WHEN DATE(ORDER_TIMESTAMP) < shopify_first_complete_order_date OR shopify_first_complete_order_date IS NULL THEN 'Yet to make completed order'
               WHEN DATE(ORDER_TIMESTAMP) > shopify_first_complete_order_date THEN 'Repeat'
           END AS flag
    FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
) AS B
WHERE A.order_id = B.order_id
AND A.Shopify_customer_id_final = B.Shopify_customer_id_final
AND DATE(A.ORDER_TIMESTAMP) = DATE(B.ORDER_TIMESTAMP);

UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
SET shopify_new_customer_flag = CASE
    WHEN shopify_new_customer_flag IS NULL AND (CASE WHEN LOWER(order_status) IS NULL THEN TRUE ELSE LOWER(order_status) NOT IN ('cancelled') END) THEN 'New'
    WHEN shopify_new_customer_flag IS NULL AND (CASE WHEN LOWER(order_status) IS NULL THEN TRUE ELSE LOWER(order_status) IN ('cancelled') END) THEN 'Yet to make completed order'
    ELSE shopify_new_customer_flag
END
where true;


UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS AS A
SET A.shopify_new_customer_flag_month = B.flag
FROM (
    SELECT DISTINCT order_id,
           shopify_customer_id_final,
           DATE(ORDER_TIMESTAMP) AS Order_Date,
           CASE
               WHEN LAST_DAY(DATE(ORDER_TIMESTAMP)) = LAST_DAY(DATE(shopify_first_complete_order_date)) THEN 'New'
               WHEN LAST_DAY(DATE(ORDER_TIMESTAMP)) < LAST_DAY(DATE(shopify_first_complete_order_date)) OR shopify_acquisition_date IS NULL THEN 'Yet to make completed order'
               WHEN LAST_DAY(DATE(ORDER_TIMESTAMP)) > LAST_DAY(DATE(shopify_first_complete_order_date)) THEN 'Repeat'
           END AS Flag
    FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
    qualify row_number() over(partition by order_id,shopify_customer_id_final order by 1) = 1
) AS B
WHERE A.order_id = B.order_id
AND A.shopify_customer_id_final = B.shopify_customer_id_final;


UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
SET shopify_new_customer_flag_month = CASE
    WHEN shopify_new_customer_flag_month IS NULL AND (CASE WHEN LOWER(order_status) IS NULL THEN TRUE ELSE LOWER(order_status) NOT IN ('cancelled') END) THEN 'New'
    ELSE shopify_new_customer_flag_month
END
WHERE true;


CREATE OR REPLACE  TABLE zouk-wh.maplemonk.temp_source_1 AS
SELECT shopify_customer_id_final,
                channel,
                source
FROM (
    SELECT DISTINCT shopify_customer_id_final,
           DATE(order_timestamp) AS order_Date,
           FINAL_UTM_SOURCE AS SOURCE,
           FINAL_UTM_CHANNEL AS CHANNEL,
           MIN(CASE WHEN LOWER(order_status) NOT IN ('cancelled') THEN DATE(order_timestamp) END) OVER (PARTITION BY shopify_customer_id_final) AS firstOrderdate,
           row_number() over(partition by shopify_customer_id_final order by 1 desc) rw
    FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
) res
WHERE order_Date = firstOrderdate and rw = 1;


UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS AS a
SET a.shopify_acquisition_channel = b.channel
FROM zouk-wh.maplemonk.temp_source_1 b
WHERE a.shopify_customer_id_final = b.shopify_customer_id_final;


UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS AS a
SET a.shopify_acquisition_source = b.source
FROM zouk-wh.maplemonk.temp_source_1 b
WHERE a.shopify_customer_id_final = b.shopify_customer_id_final;



CREATE OR REPLACE TABLE zouk-wh.maplemonk.temp_product_1 AS
SELECT DISTINCT shopify_customer_id_final,
                product_name_final,
                ROW_NUMBER() OVER (PARTITION BY shopify_customer_id_final ORDER BY total_sales DESC) AS rowid  
FROM (
    SELECT DISTINCT shopify_customer_id_final,
                    CAST(order_timestamp AS DATE) AS order_date,
                    product_name_final,
                    total_sales,
                    MIN(CASE WHEN LOWER(order_status) NOT IN ('cancelled') THEN CAST(order_timestamp AS DATE) END) 
                        OVER (PARTITION BY shopify_customer_id_final) AS firstOrderdate  
    FROM zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
) res  
WHERE order_date = firstOrderdate;



UPDATE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS AS A  
SET A.shopify_acquisition_product=B.product_name_final  
FROM   (
              SELECT *
              FROM   zouk-wh.maplemonk.temp_product_1 
              WHERE  rowid=1)B  
WHERE  A.shopify_customer_id_final = B.shopify_customer_id_final;



ALTER TABLE zouk-wh.maplemonk.zouk_SHOPIFY_FACT_ITEMS
ADD COLUMN SHIPPING_TAX FLOAT64,

ADD COLUMN SHIP_PROMOTION_DISCOUNT FLOAT64,

ADD COLUMN GIFT_WRAP_PRICE FLOAT64,

ADD COLUMN GIFT_WRAP_TAX FLOAT64;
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
            