{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE `MapleMonk.zouk_pandl_intermediate` AS

WITH daily_store_costs AS (
  SELECT
    date_generated AS cost_date,
    UPPER(store) as Store,
    lower(type) AS cost_type,
    CASE
      WHEN lower(Commission_Type) LIKE '%percent%'
        THEN CAST(REPLACE(REPLACE(Actual_Value, '%', ''),",","") AS FLOAT64) / 100
      ELSE NULL
    END AS commission_percent,
   CASE
  WHEN lower(Commission_Type) NOT LIKE '%percent%'
    THEN CAST(REPLACE(REPLACE(Actual_Value, '%', ''),",","") AS FLOAT64)
         / (DATE_DIFF(
               PARSE_DATE('%d-%b-%y', END_DATE),
               PARSE_DATE('%d-%b-%y', START_DATE),
               DAY
             ) + 1) 
  ELSE NULL
END AS daily_fixed_value
  FROM MapleMonk.zouk_db_OFFLINE_STORE_COSTS,
  UNNEST(GENERATE_DATE_ARRAY(
    PARSE_DATE('%d-%b-%y', START_DATE),
    PARSE_DATE('%d-%b-%y', END_DATE)
  )) AS date_generated
),

ccogs_invoice AS (
  SELECT lower(trim(MARKETPLACE))              AS marketplace,
         PARSE_DATE('%d-%b-%y', START_DATE)    AS start_date,
         PARSE_DATE('%d-%b-%y', END_DATE)      AS end_date,
         SUM(SAFE_CAST(REPLACE(CAST(COMMISSION_VALUE AS STRING), ',', '') AS FLOAT64)) AS invoice_amount
  FROM MapleMonk.C_COGS
  WHERE upper(trim(PANDL_CATEGORY)) = 'C COGS'
    AND lower(trim(Commission_Type)) = 'actual value'
    AND NULLIF(TRIM(CAST(COMMISSION_VALUE AS STRING)), '') IS NOT NULL
  GROUP BY 1, 2, 3
),

  cte as (

  select coalesce(ORDER_DATE,Invoice_Date,marketing_nocategory_date,marketing_date,store_rent.cost_date,store_cam.cost_date
                    ,store_elec.cost_date,store_int.cost_date,store_hvac.cost_date,store_other.cost_date,store_salary.cost_date,store_incentive.cost_date,store_bank.cost_date) as Date_pre
          ,coalesce(sc.MARKETPLACE,case when lower(sc.source) like '%shoppers%' then 'SHOPPERSSTOP'
                                          when lower(sc.source) like '%chennai_silk%' then 'THE_CHENNAI_SILK' end,
          case when lower(coalesce(store_rent.store,store_cam.store,store_elec.store,store_int.store,store_hvac.store,
                                         store_other.store,store_salary.sTORE,store_incentive.store,store_bank.store)) like '%shopper%' then 'SHOPPERSSTOP'
                                         when lower(coalesce(store_rent.store,store_cam.store,store_elec.store,store_int.store,store_hvac.store,
                                         store_other.store,store_salary.sTORE,store_incentive.store,store_bank.store)) like '%chennai_silk%' then 'THE_CHENNAI_SILK' ELSE 'SHOPIFY POS'
  end) as MARKETPLACE_pre
          ,coalesce( FINAL_MARKETPLACE, case when lower(coalesce(msc.marketing_channel,mscc.marketing_nocategory_channel)) like '%amazon%' then 'AMAZON'
                        when lower(coalesce(msc.marketing_channel,mscc.marketing_nocategory_channel)) like any ('%google%','%facebook%') then 'website'
                        else lower(coalesce(msc.marketing_channel,mscc.marketing_nocategory_channel)) end ,
                                         case when coalesce(store_rent.store,store_cam.store,store_elec.store,store_int.store,store_hvac.store,
                                         store_other.store,store_salary.sTORE,store_incentive.store,store_bank.store)  is not null then 'EBO'  end) 
                                         as FINAL_MARKETPLACE_pre
          ,coalesce(CHANNEL,msc.marketing_channel,mscc.marketing_nocategory_channel) channel_pre
          ,upper(coalesce(SOURCE,store_rent.store,store_cam.store,store_elec.store,store_int.store,store_hvac.store,store_other.store
                    ,store_salary.sTORE,store_incentive.store,store_bank.store)) SOURCE
          ,REFERENCE_CODE
          ,sc.Discount_Codes
          ,sc.Coupon_Source 
          ,sc.Source_Type
          ,CASE WHEN coalesce(store_rent.store,store_cam.store,store_elec.store,store_int.store,store_hvac.store,
                                         store_other.store,store_salary.sTORE,store_incentive.store,store_bank.store)  is not null then 'OFFLINE'
                ELSE sc.Marketplace_Segment end as marketplace_segment_pre
          ,Mode_Of_Business1
          ,Mode_Of_Business2 
          ,CASE WHEN coalesce(store_rent.store,store_cam.store,store_elec.store,store_int.store,store_hvac.store,
                                         store_other.store,store_salary.sTORE,store_incentive.store,store_bank.store)  is not null then 'EBO - STORES'
               ELSE Upper(Grouped_Channel) END as Grouped_Channel
          ,new_customer_flag
          ,customer_id_final
          ,Invoice_Code
          ,coalesce(fsm.Brand,ofsm.Brand) AS Brand
          ,SKU
          ,sc.COMMONSKU
          ,sc.Product_Bucket
          ,upper(coalesce(PRODUCT_CATEGORY,msc.category)) as CATEGORY_PRE
          ,PRODUCT_SUB_CATEGORY
          ,sc.PRODUCT_TYPE
          ,upper(coalesce(sc.COLLECTION,msc.collection,mscc.collection)) as collection_pre
          ,sc.PRINT
          ,sc.Shipping_Type
          ,coalesce(sc.child_category_code, sc.category_code)category_code
          ,sc.UTM_Source
          ,sc.UTM_Campaign
          ,sc.Campaign
          ,sc.UTM_Medium
          ,sc.Journey_Time
          ,SALEORDERITEMCODE
          ,ifnull((sc.BAU_MRP_ONLINE),0) BAU_MRP_SALES
          ,(ifnull(SELLING_PRICE,0)) SALES
          
      ,ifnull(case when tm.marketplace is not null then 
          (
         (case when ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0)  >=  (ifnull(SELLING_PRICE,0)) then ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0) - (ifnull(SELLING_PRICE,0)) else 0 end))
            else 0 end,0) as bau_discount1

      ,ifnull((ifnull(mc.commission_value,0) * ifnull(selling_price,0)),0) as muntr_sor

          ,ifnull(case when tm.marketplace is not null then 
          (
         (case when ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0)  >=  (ifnull(SELLING_PRICE,0)) then ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0) - (ifnull(SELLING_PRICE,0)) else 0 end))
            else 0 end,0)
            
            + (
                  (ifnull((ifnull(ccogs.commission_value,0) * ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0)),0))
         + ifnull((safe_divide(ifnull(ccogs.actual_value,0), count(*) over(partition by ccogs.start_date,ccogs.end_date,lower(ccogs.MARKETPLACE)))),0) 
            ) as TRADE_MARGIN

         
         ,(ifnull((ifnull(ccogs.commission_value,0) * ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0)),0))
         + ifnull((safe_divide(ifnull(ccogs.actual_value,0), count(*) over(partition by ccogs.start_date,ccogs.end_date,lower(ccogs.MARKETPLACE)))),0) as CCOGS

         ,case when tm.marketplace is null then 
          (
         (case when ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0)  >=  (ifnull(SELLING_PRICE,0)) then ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0) - (ifnull(SELLING_PRICE,0)) else 0 end))
            else 0 end BAU_DISCOUNT
           
          ,(coalesce(ofsm.tax_rate,fsm.tax_rate,case when order_date < '2025-09-22' then 0.12 else 0.05 end) * (ifnull(SELLING_PRICE,0) - ifnull((RS.commission_value * ifnull(selling_price,0)),0)))
                                                                   
            /(1+coalesce(ofsm.tax_rate,fsm.tax_rate,case when order_date < '2025-09-22' then 0.12 else 0.05 end)) as GST

          ,(cm.commission_value * ifnull(selling_price,0))  CHANNEL_MARGIN

          ,case when  (ifnull(RS.commission_value,0) * ifnull(selling_price,0)) = 0 then 
            safe_divide(RS.Actual_value,count(*)over(partition by last_day(coalesce(order_date,rs.start_date)),lower(coalesce(sc.marketplace,rs.marketplace)))) 
          else (RS.commission_value * ifnull(selling_price,0)) end as RETURNS  

            

          ,case when (ifnull(lc.commission_value,0) * 
                        (case when tm.marketplace is not null then ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0) else ifnull(selling_price,0) end)) = 0 
               then safe_divide(lc.Actual_value,count(*)over(partition by last_day(coalesce(order_date,lc.start_date)),lower(coalesce(sc.marketplace,lc.marketplace)))) 
          else (lc.commission_value *
                  (case when tm.marketplace is not null then ifnull(coalesce(sc.BAU_MRP_ONLINE,SELLING_PRICE),0) else ifnull(selling_price,0) end) ) end as LOGISTICS_COST  

          ,ifnull(SC.quantity,0) Quantity

          ,(ifnull(resolved_cogs.resolved_cogs, 0) * ifnull(quantity,0))  - ifnull(
                        case when cm.MARKETPLACE is not null then rs.commission_value *  (ifnull(resolved_cogs.resolved_cogs, 0) * ifnull(quantity,0)) end,0) as cogs

          ,(ifnull(resolved_cogs.resolved_cogs, 0) * ifnull(quantity,0)) as initial_cogs

,IFNULL(
  store_rent.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store))
      )
    ),
  store_rent.daily_fixed_value   
) + IFNULL(store_rent.commission_percent * IFNULL(selling_price, 0), 0) AS store_rent,

IFNULL(
  store_cam.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE,store_rent.store, store_cam.store))
      )
    ),
  store_cam.daily_fixed_value   
) + IFNULL(store_cam.commission_percent * IFNULL(selling_price, 0), 0) AS store_cam,

IFNULL(
  store_elec.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store))
      )
    ),
  store_elec.daily_fixed_value  
) + IFNULL(store_elec.commission_percent * IFNULL(selling_price, 0), 0) AS store_elec,

IFNULL(
  store_int.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store))
      )
    ),
  store_int.daily_fixed_value  
) + IFNULL(store_int.commission_percent * IFNULL(selling_price, 0), 0) AS store_int,

IFNULL(
  store_hvac.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store))
      )
    ),
  store_hvac.daily_fixed_value  
) + IFNULL(store_hvac.commission_percent * IFNULL(selling_price, 0), 0) AS store_hvac,

IFNULL(
  store_other.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store,store_other.store))
      )
    ),
  store_other.daily_fixed_value   
) + IFNULL(store_other.commission_percent * IFNULL(selling_price, 0), 0) AS store_other,

IFNULL(
  store_salary.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store,store_other.store, store_salary.store))
      )
    ),
  store_salary.daily_fixed_value   
) + IFNULL(store_salary.commission_percent * IFNULL(selling_price, 0), 0) AS store_salary,

IFNULL(
  store_incentive.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store,
                                    store_int.store, store_hvac.store, store_other.store,
                                    store_salary.store, store_incentive.store))
      )
    ),
  0  
) + IFNULL(store_incentive.commission_percent * IFNULL(selling_price, 0), 0) AS store_incentive,


IFNULL(
  store_bank.daily_fixed_value *
    SAFE_DIVIDE(
      IFNULL(selling_price, 0),
      SUM(IFNULL(selling_price, 0)) OVER (
        PARTITION BY CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE),
                     LOWER(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store,
                                    store_int.store, store_hvac.store, store_other.store,
                                    store_salary.store, store_bank.store))
      )
    ),
  0  
) + IFNULL(store_bank.commission_percent * IFNULL(selling_price, 0), 0) AS store_bank,


 store_revenue.commission_percent as store_revenue_Share


   from (
          select sc.*
               ,coalesce((ifnull(SELLING_PRICE,0)) / (1-tm.commission_value) ,GREATEST(ifnull(BAU_ONLINE,0),ifnull(SELLING_PRICE,0))) as BAU_MRP_ONLINE ,
               CASE 
            WHEN lower(sc.data_source) like '%unicommerce%' 
                THEN UPPER(TRIM(sc.sku))        
            ELSE 
                UPPER(TRIM(sc.commonsku))      
         END AS cogs_join_key

        ,CASE 
            WHEN lower(sc.data_source) like '%unicommerce%' THEN 'child'
            ELSE 'parent'
         END AS cogs_path 
            from maplemonk.zouk_sales_consolidated sc

            left join (  select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,cast(replace(ifnull(commission_value,'0'),'%','') as float64)/100 as commission_value
                    ,cast(Actual_Value as float64) as  Actual_Value
              from MapleMonk.zouk_db_Marketplace_Commissions
              where upper(PANDL_CATEGORY) = 'TRADE MARGIN'
              qualify row_number() over(partition by START_DATE,END_DATE,lower(marketplace) order by 1) = 1
             
            ) tm
                  on cast(ORDER_DATE as date) >= cast(tm.START_DATE as date) and cast(ORDER_DATE as date) <= cast(tm.END_DATE as date) 
                  and lower(sc.marketplace) = lower(tm.MARKETPLACE)

          where not(lower(ifnull(ORDER_STATUS,'')) like '%cancel%' or lower(ifnull(FINAL_SHIPPING_STATUS,'')) like '%cancel%')
        ) SC
        
   left join ( select distinct 
                   upper(MARKETPLACE)  MARKETPLACE 
              from MapleMonk.zouk_db_Marketplace_Commissions
              where upper(PANDL_CATEGORY) = 'TRADE MARGIN' 
             ) tm
   on lower(sc.marketplace) = lower(tm.MARKETPLACE)


   left join (
              select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,cast(replace(ifnull(commission_value,'0'),'%','') as float64)/100 as commission_value
                    ,cast(Actual_Value as float64) as  Actual_Value
                    from(select *,row_number() over(partition by START_DATE,END_DATE,lower(MARKETPLACE) order by 1)rw 
             from MapleMonk.zouk_db_Marketplace_Commissions)
              where upper(PANDL_CATEGORY) = 'TRADE MARGIN' and lower(marketplace) like '%myntra_sor%' and rw=1
             )mc
   on cast(ORDER_DATE as date) >= cast(mc.START_DATE as date) and cast(ORDER_DATE as date) <= cast(mc.END_DATE as date) 
   and lower(sc.marketplace) = lower(mc.MARKETPLACE)


    left join (
              select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,case when lower(Commission_Type) like '%percent%' then cast(replace(commission_value,'%','') as float64)/100 end as commission_value
                    ,case when lower(Commission_Type) not like '%percent%' and current_date() > PARSE_DATE('%d-%b-%y',END_DATE)  then cast(replace(commission_value,',','') as float64)
                  else (cast(replace(commission_Value,'%','') as float64)/cast(EXTRACT(DAY FROM PARSE_DATE('%d-%b-%y',END_DATE)) as int64))* cast(EXTRACT 
                  (DAY FROM current_date()) as int64) end as actual_value

              from MapleMonk.C_COGS p
              where upper(PANDL_CATEGORY) = 'C COGS'
                and lower(trim(ifnull(p.Commission_Type, ''))) <> 'actual value'
                and not exists (
                      select 1 from ccogs_invoice i
                      where i.marketplace = lower(trim(p.MARKETPLACE))
                        and i.start_date <= PARSE_DATE('%d-%b-%y', p.END_DATE)
                        and i.end_date   >= PARSE_DATE('%d-%b-%y', p.START_DATE)
                    )

              union all

              select start_date, end_date, marketplace
                    ,cast(null as float64) as commission_value
                    ,invoice_amount        as actual_value
              from ccogs_invoice
             )ccogs
      on cast(ORDER_DATE as date) >= cast(ccogs.START_DATE as date) and cast(ORDER_DATE as date) <= cast(ccogs.END_DATE as date) 
      and lower(sc.marketplace) = lower(ccogs.MARKETPLACE)
      and not (
       (lower(sc.marketplace) in ('myntra_sor') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
       or (lower(sc.marketplace) in ('flipkart_sor_or_') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
       or (lower(sc.marketplace) in ('instamart_manual_2') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
       or (lower(sc.marketplace) in ('ajio_or') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
       or (lower(sc.marketplace) in ('amazon_retail_ez_') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
       or (lower(sc.marketplace) in ('blinkit_manual') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
       or (lower(sc.marketplace) in ('cocoblu_or') and cast(ORDER_DATE as date) >= DATE '2026-08-01')
   )

   left join (Select * from
                (
                select *,row_number() over(partition by lower(ifnull(commonsku,'')) order by 1)rw
                    from maplemonk.final_sku_master
                )where rw = 1
              ) fsm
   on lower(fsm.commonsku) = lower(ifnull(sc.commonsku,'')) and order_date >= '2025-09-22'

   left join (Select * from
                (
                select *,row_number() over(partition by lower(ifnull(commonsku,'')) order by 1)rw
                    from `MapleMonk.FINAL_SKU_MASTER_TEMP`
                )where rw = 1
              ) ofsm
   on lower(ofsm.commonsku) = lower(ifnull(sc.commonsku,'')) and order_date < '2025-09-22'
   
   left join (
              select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,PANDL_CATEGORY
                    ,cast(replace(commission_value,'%','') as float64)/100 as commission_value
                    ,cast(Actual_Value as float64) as  Actual_Value
             from(select *,row_number() over(partition by START_DATE,END_DATE,lower(MARKETPLACE) order by 1)rw 
             from MapleMonk.zouk_db_Marketplace_Commissions)
              where upper(PANDL_CATEGORY) = 'CHANNEL MARGIN' and rw =1
             )cm
   on cast(ORDER_DATE as date) >= cast(cm.START_DATE as date) and cast(ORDER_DATE as date) <= cast(cm.END_DATE as date) 
   and lower(sc.marketplace) = lower(cm.MARKETPLACE)


  left join (
              select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,cast(replace(Estimated_Return_Share,'%','') as float64)/100 as commission_value
                    ,cast(Actual_Return_Value as float64) as  Actual_Value
              from MapleMonk.zouk_db_returns_share
             )rs
   on cast(ORDER_DATE as date) >= cast(rs.START_DATE as date) and cast(ORDER_DATE as date) <= cast(rs.END_DATE as date) 
   and lower(sc.marketplace) = lower(rs.MARKETPLACE)


left join (
    SELECT
        join_sku,
        START_DATE,
        END_DATE,
        path,
        resolved_cogs,
        ROW_NUMBER() OVER (
            PARTITION BY join_sku, START_DATE, END_DATE
            ORDER BY CASE WHEN path = 'child' THEN 1 ELSE 2 END
        ) AS path_priority
    FROM (
        SELECT
            child_sku        AS join_sku,
            START_DATE,
            END_DATE,
            'child'          AS path,
            child_cogs       AS resolved_cogs,
            ROW_NUMBER() OVER (
                PARTITION BY child_sku, START_DATE, END_DATE
                ORDER BY parent_sku
            ) AS rn
        FROM `MapleMonk.Zouk_sku_Level_cogs`
        WHERE is_bundle = true

        UNION ALL

        SELECT
            parent_sku       AS join_sku,
            START_DATE,
            END_DATE,
            'parent'         AS path,
            cogs             AS resolved_cogs,
            1                AS rn
        FROM `MapleMonk.Zouk_sku_Level_cogs_parent`
    )
    WHERE rn = 1
    QUALIFY path_priority = 1  
) resolved_cogs
    ON  cast(sc.ORDER_DATE as date) >= resolved_cogs.START_DATE
    AND cast(sc.ORDER_DATE as date) <= resolved_cogs.END_DATE
    AND UPPER(TRIM(sc.cogs_join_key)) = resolved_cogs.join_sku
    
    Full Outer join (
       
        select cast(null as date) as  marketing_date
              ,cast(null as string) as marketing_channel
              ,cast(null as string) category 
              ,cast(null as string) collection
              ,0 as spend 
              ,0 as Brand_Spend
              ,0 as Meta_1D_Conversions
              ,0 as Meta_1D_Conversions_Value
            from   maplemonk.zouk_MARKETING_CONSOLIDATED limit 0 
  )msc
  on cast(msc.marketing_date as date) = cast(sc.order_Date as date) and lower(msc.marketing_channel) = lower(sc.channel) 
  and lower(sc.PRODUCT_CATEGORY) = lower(msc.category)

  Full Outer join (
       
        select cast(null as date) as  marketing_nocategory_date
              ,cast(null as string) as marketing_nocategory_channel
              ,cast(null as string) collection 
              ,0 as spend 
              ,0 as Brand_Spend
              ,0 as Meta_1D_Conversions
              ,0 as Meta_1D_Conversions_Value
            from   maplemonk.zouk_MARKETING_CONSOLIDATED limit 0 
  )mscc
      on cast(mscc.marketing_nocategory_date as date) = coalesce(cast(sc.order_Date as date),cast(msc.marketing_date as date)) 
      and lower(mscc.marketing_nocategory_channel) = coalesce(lower(sc.channel),lower(msc.marketing_channel)) 
      and lower(sc.collection) = lower(mscc.collection)

 FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type = 'rent'
) store_rent
  ON CAST(COALESCE(ORDER_DATE, marketing_nocategory_date, marketing_date) AS DATE) = store_rent.cost_date
  AND lower(sc.source) = lower(store_rent.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE '%cam charges%'
) store_cam
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date) AS DATE) = store_cam.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store)) = lower(store_cam.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE '%electricity exp%'
) store_elec
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date) AS DATE) = store_elec.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store)) = lower(store_elec.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE '%internet exp%'
) store_int
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date, store_elec.cost_date) AS DATE) = store_int.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store)) = lower(store_int.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE 'hvac%'
) store_hvac
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date, store_elec.cost_date, store_int.cost_date) AS DATE) = store_hvac.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store)) = lower(store_hvac.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE 'other store expenses%'
) store_other
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date, store_elec.cost_date, store_int.cost_date, store_hvac.cost_date) AS DATE) = store_other.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store)) = lower(store_other.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE 'staff salary%'
) store_salary
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date, store_elec.cost_date, store_int.cost_date, store_hvac.cost_date, store_other.cost_date) AS DATE) = store_salary.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store, store_other.store)) = lower(store_salary.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE 'staff incentive%'
) store_incentive
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date, store_elec.cost_date, store_int.cost_date, store_hvac.cost_date, store_other.cost_date, store_salary.cost_date) AS DATE) = store_incentive.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store, store_other.store, store_salary.store)) = lower(store_incentive.store)

FULL OUTER JOIN (
  SELECT cost_date, store, commission_percent, daily_fixed_value
  FROM daily_store_costs WHERE cost_type LIKE 'bank comm%'
) store_bank
  ON CAST(COALESCE(ORDER_DATE, marketing_date, marketing_nocategory_date, store_rent.cost_date, store_cam.cost_date, store_elec.cost_date, store_int.cost_date, store_hvac.cost_date, store_other.cost_date, store_salary.cost_date, store_incentive.cost_date) AS DATE) = store_bank.cost_date
  AND lower(COALESCE(SOURCE, store_rent.store, store_cam.store, store_elec.store, store_int.store, store_hvac.store, store_other.store, store_salary.store, store_incentive.store)) = lower(store_bank.store)
  
  full outer join  (
      select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
            ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
            ,store
             ,cast(replace(Actual_Value,'%','') as float64)/100  as commission_percent
                                   
          from MapleMonk.zouk_db_OFFLINE_STORE_COSTS
          where lower(type) like 'revenue share%'
      )store_revenue
       on cast(ORDER_DATE as date) >= cast(store_revenue.START_DATE as date) 
      and cast(ORDER_DATE as date) <= cast(store_revenue.END_DATE as date) 
      and lower(SOURCE) = lower(store_revenue.store)


     left join (
              select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,cast(replace(Estimated_Logistics_Cost,'%','') as float64)/100 as commission_value
                    ,cast(Actual_Value as float64) as  Actual_Value
              from MapleMonk.zouk_db_LOGISTICS_COSTS
              qualify row_number() over(partition by START_DATE,END_DATE,lower(MARKETPLACE) order by 1) = 1
             )lc
   on cast(ORDER_DATE as date) >= cast(lc.START_DATE as date) and cast(ORDER_DATE as date) <= cast(lc.END_DATE as date) 
   and lower(sc.marketplace) = lower(lc.MARKETPLACE)


 )

select coalesce(sc.date_pre,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date) Date,
        upper(coalesce(sc.Marketplace_pre,msc.Marketplace,mscc.Marketplace,msccc.Marketplace,oc.Marketplace)) MARKETPLACE,
        upper(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel)) Channel,
        upper(coalesce(msc.collection,sc.collection_pre,mscc.collection)) as COLLECTION,
        upper(coalesce(sc.marketplace_segment_pre,msc.marketplace_segment,mscc.marketplace_segment,msccc.marketplace_segment,oc.Marketplace_segment)) as marketplace_segment,
        upper(coalesce(sc.category_pre,msc.category))  as PRODUCT_CATEGORY,
        upper(case when lower(coalesce(sc.FINAL_MARKETPLACE_PRE,msc.Marketplace,mscc.Marketplace,msccc.Marketplace)) like '%shopify%' then 'WEBSITE'
                   else (coalesce(ebo.FInal_Marketplace,sc.FINAL_MARKETPLACE_PRE,msc.Marketplace,mscc.Marketplace,msccc.Marketplace,oc.Marketplace)) end) FINAL_MARKETPLACE,

        sc.* 
        
        , ifnull(store_rent,0) + ifnull(store_cam,0) + ifnull(store_elec,0) + ifnull(store_int,0)+ ifnull(store_hvac,0) + ifnull(store_other,0)
 +  ifnull(store_salary,0) + ifnull(store_incentive,0) + ifnull(store_bank,0) as offline_store_cost 

 ,ifnull(mscc.spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(mscc.collection,sc.collection_pre)) 
                                                 )),0) 
+
 ifnull(msc.spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(msc.category,sc.category_pre)),lower(coalesce(msc.collection,sc.collection_pre)) 
                                                 )),0)
+
 ifnull(msccc.spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.Start_Date)
                                                 ,lower(coalesce(sc.channel_pre,msc.channel,mscc.channel,msccc.channel,oc.channel))
                                                 
                                                 )),0)

 + 
 ifnull(ebo.spend * safe_divide(ifnull(sales,0),sum(ifnull(sales,0)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.source,ebo.source)))),0)


as Spend

 ,ifnull(mscc.Meta_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(mscc.collection,sc.collection_pre)) 
                                                 )),0) 
+
 ifnull(msc.Meta_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(msc.category,sc.category_pre)),lower(coalesce(msc.collection,sc.collection_pre)) 
                                                 )),0)
+
 ifnull(msccc.Meta_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.Start_Date)
                                                 ,lower(coalesce(sc.channel_pre,msc.channel,mscc.channel,msccc.channel,oc.channel))
                                                 
                                                 )),0) 
as Meta_Spend,

 ifnull(mscc.Google_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(mscc.collection,sc.collection_pre)) 
                                                 )),0) 
+
 ifnull(msc.Google_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(msc.category,sc.category_pre)),lower(coalesce(msc.collection,sc.collection_pre)) 
                                                 )),0)
+
 ifnull(msccc.Google_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.Start_Date)
                                                 ,lower(coalesce(sc.channel_pre,msc.channel,mscc.channel,msccc.channel,oc.channel))
                                                 
                                                 )),0) 
as Google_Spend

 ,ifnull(mscc.Brand_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(mscc.collection,sc.collection_pre)) 
                                                 )),0) 
+
 ifnull(msc.Brand_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(msc.category,sc.category_pre)),lower(coalesce(msc.collection,sc.collection_pre))  
                                                 )),0)
+
 ifnull(msccc.Brand_Spend * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                           
                                                 )),0)
as Brand_Spend,


 ifnull(mscc.Meta_1D_Conversions * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(mscc.collection,sc.collection_pre)) 
                                                 )),0) 
+
 ifnull(msc.Meta_1D_Conversions * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(msc.category,sc.category_pre)),lower(coalesce(msc.collection,sc.collection_pre)) 
                                                 )),0)
+
 ifnull(msccc.Meta_1D_Conversions * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.Start_Date)
                                                 ,lower(coalesce(sc.channel_pre,msc.channel,mscc.channel,msccc.channel,oc.channel))
                                                 
                                                 )),0) 
as Meta_1D_Conversions,

 ifnull(mscc.Meta_1D_Conversions_Value * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(mscc.collection,sc.collection_pre)) 
                                                 )),0) 
+
 ifnull(msc.Meta_1D_Conversions_Value * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.start_date)
                                                 ,lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel,oc.Channel))
                                                 ,lower(coalesce(msc.category,sc.category_pre)),lower(coalesce(msc.collection,sc.collection_pre)) 
                                                 )),0)
+
 ifnull(msccc.Meta_1D_Conversions_Value * safe_divide(greatest(ifnull(sales,0),1),sum(greatest(ifnull(sales,0),1)) over(partition by coalesce(sc.date_pre,ebo.marketing_date,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,oc.Start_Date)
                                                 ,lower(coalesce(sc.channel_pre,msc.channel,mscc.channel,msccc.channel,oc.channel))
                                                 
                                                 )),0) 
as Meta_1D_Conversions_Value,



 ifnull(oc.Actual_Value * safe_divide(
    greatest(ifnull(sales,0), case when oc.Actual_Value > 0 then 1 else 0 end),
    sum(greatest(ifnull(sales,0), case when oc.Actual_Value > 0 then 1 else 0 end)) over(
        partition by coalesce(sc.date_pre, ebo.marketing_date, msc.marketing_date, 
                              mscc.marketing_date, msccc.marketing_date, oc.start_date)
        ,lower(coalesce(sc.Channel_pre, msc.Channel, mscc.Channel, 
                        msccc.Channel, oc.Channel, ebo.Channel))
    )),0) as Other_Performance_Spend


 from cte sc

Full Outer join (
       
        select date as marketing_date
              ,max(case when lower(channel) like any ('%facebook%', '%google%') then 'SHOPIFY'
              when lower(channel) like any ('%amazon%') then 'AMAZON'
              when lower(channel) like '%flipkart%' then 'FLIPKART'
              when lower(channel) like '%myntra%' then 'MYNTRA'
              else upper(channel) end) as Marketplace
              ,case when lower(channel) like any ('%facebook%','%google%') then 'D2C'
                  else upper(channel) end as Channel
              ,max(case when lower(channel) like any ('%facebook%', '%google%') then 'D2C'
              when lower(channel) like any ('%amazon%','%flipkart%','%myntra%','%nykaa%') then 'E-COMMERCE'
              else 'E-COMMERCE' end) as Marketplace_segment
              ,upper(category) category
              ,max(collection) collection
              ,sum(ifnull(spend,0)) spend 
              ,sum(case when lower(replace(ifnull(campaign_name,''),'_','$')) like any('%$top$%','%insta%','%madison$zouk%','%social$yt%')
                            OR lower(campaign_name) like 'demand gen- myntra' then ifnull(spend,0) else 0 end) as Brand_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(spend,0) ELSE 0 END) AS Meta_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%google%' THEN IFNULL(spend,0) ELSE 0 END) AS Google_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(Meta_1D_Conversions,0) ELSE 0 END) AS Meta_1D_Conversions
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(Meta_1D_Conversions_Value,0) ELSE 0 END) AS Meta_1D_Conversions_Value
              from   maplemonk.zouk_MARKETING_CONSOLIDATED 
            where category is not null and  not(lower(ifnull(campaign_name,'')) like '%offline%')
              group by 1,3,5
  )msc
  on cast(msc.marketing_date as date) = cast(sc.date_pre as date) and lower(msc.Channel) = lower(sc.Channel_pre) 
     and lower(msc.category) = lower(sc.category_pre)

  Full Outer join (
       
        select date as marketing_date
              ,max(case when lower(channel) like any ('%facebook%', '%google%') then 'SHOPIFY'
              when lower(channel) like any ('%amazon%') then 'AMAZON'
              when lower(channel) like '%flipkart%' then 'FLIPKART'
              when lower(channel) like '%myntra%' then 'MYNTRA'
              else upper(channel) end )as Marketplace
              ,case when lower(channel) like any ('%facebook%','%google%') then 'D2C'
               else upper(channel) end as Channel
               ,max(case when lower(channel) like any ('%facebook%', '%google%') then 'D2C'
               when lower(channel) like ('%amazon%') then 'E-COMMERCE'
              else 'QUICK-COMMERCE' end) as Marketplace_segment
              ,upper(collection) collection
              ,sum(ifnull(spend,0)) spend 
              ,sum(case when lower(replace(ifnull(campaign_name,''),'_','$')) like any('%$top$%','%insta%','%madison$zouk%','%social$yt%')
                            OR lower(campaign_name) like 'demand gen- myntra' then ifnull(spend,0) else 0 end) as Brand_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(spend,0) ELSE 0 END) AS Meta_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%google%' THEN IFNULL(spend,0) ELSE 0 END) AS Google_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(Meta_1D_Conversions,0) ELSE 0 END) AS Meta_1D_Conversions
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(Meta_1D_Conversions_Value,0) ELSE 0 END) AS Meta_1D_Conversions_Value
            from  maplemonk.zouk_MARKETING_CONSOLIDATED 
            where category is null and collection is not null and not(lower(ifnull(campaign_name,'')) like '%offline%')
              group by 1,3,5
  )mscc
  on cast(mscc.marketing_date as date) = cast(coalesce(sc.date_pre,msc.marketing_date) as date) 
      and lower(mscc.Channel) = lower(coalesce(sc.Channel_pre,msc.Channel)) and lower(mscc.collection) = lower(sc.collection_pre)

     Full Outer join (
       
        select date as marketing_date
              ,max(case when lower(channel) like any ('%facebook%', '%google%') then 'SHOPIFY'
              when lower(channel) like any ('%amazon%') then 'AMAZON'
              when lower(channel) like '%flipkart%' then 'FLIPKART'
              when lower(channel) like '%myntra%' then 'MYNTRA'
              else upper(channel) end) as Marketplace
              ,case when lower(channel) like any ('%facebook%','%google%') then 'D2C'
                  else upper(channel) end as Channel
               ,max(case when lower(channel) like any ('%facebook%', '%google%') then 'D2C'
               when lower(channel) like any ('%flipkart%','%amazon%','%myntra%','%nykaa%') then 'E-COMMERCE'
              else 'QUICK-COMMERCE' end) as Marketplace_segment
              ,sum(ifnull(spend,0)) spend 
              ,sum(case when lower(replace(ifnull(campaign_name,''),'_','$')) like any('%$top$%','%insta%','%madison$zouk%','%social$yt%')
                            OR lower(campaign_name) like 'demand gen- myntra' then ifnull(spend,0) else 0 end) as Brand_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(spend,0) ELSE 0 END) AS Meta_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%google%' THEN IFNULL(spend,0) ELSE 0 END) AS Google_Spend
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(Meta_1D_Conversions,0) ELSE 0 END) AS Meta_1D_Conversions
              ,SUM(CASE WHEN LOWER(channel) LIKE '%facebook%' THEN IFNULL(Meta_1D_Conversions_Value,0) ELSE 0 END) AS Meta_1D_Conversions_Value
            from   maplemonk.zouk_MARKETING_CONSOLIDATED 
            where category is null and collection is null and  not(lower(ifnull(campaign_name,'')) like '%offline%')
              group by 1,3
  )msccc
  on cast(msccc.marketing_date as date) = cast(coalesce(sc.date_pre,msc.marketing_date,mscc.marketing_date) as date) 
      and lower(msccc.Channel) = lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel)) 

full outer join (

      select date as marketing_date,
            coalesce(offline_channel,case when lower(campaign_name) like '%seawoods%' then 'Zouk Nexus Seawoods Mall Store'
                  when lower(campaign_name) like '%koramangala%' then 'Zouk Koramangala Store'
                  end )as source,
            'SHOPIFY POS' as Marketplace,
            'EBO' As Channel,
            'EBO' as FInal_Marketplace,
             'OFFLINE' as Marketplace_segment,
            sum(ifnull(spend,0)) spend 
            from   maplemonk.zouk_MARKETING_CONSOLIDATED mc
            left join (
                  select concat('',LOCATION_ID,'') as LOCATION_ID
                        ,channel as offline_channel
                  from MAPLEMONK.APP_ID_MAPPING
                  qualify row_number() over (partition by LOCATION_ID order by 1) = 1 and LOCATION_ID is not null
            )li
            ON LOWER(mc.CAMPAIGN_NAME) LIKE CONCAT('%', LOWER(li.LOCATION_ID), '%')
            where lower(ifnull(campaign_name,'')) like '%offline%'
            group by 1,2,3,4
)ebo
on lower(sc.SOURCE) = lower(ebo.source) and 
   cast(ebo.marketing_date as date) = cast(coalesce(sc.date_pre,msc.marketing_date,mscc.marketing_date,msccc.marketing_date) as date)

full outer join
    (
      WITH data AS (
      SELECT 
                  PARSE_DATE('%d-%b-%y', start_date) AS Start_Date,
                  PARSE_DATE('%d-%b-%y', end_date) AS End_Date,
                  max(UPPER(TRIM(fi.Marketplace))) AS Marketplace,
                  upper(trim(mm.Channel)) AS Channel,
                  UPPER(TRIM(Marketplace_segments)) AS Marketplace_segment,
                  SUM(IFNULL(SAFE_CAST(REPLACE(Actual_Value, ',', '') AS FLOAT64), 0)) AS Actual_Value
            FROM MapleMonk.CC_Other_Performance_Cost fi
            LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from maplemonk.zouk_db_new_marketplace_mapping
                        ) 
                where rw =1
            ) mm
    ON lower(fi.marketplace) = lower(mm.marketplace)
            GROUP BY 1, 2,4,5
      )
      SELECT 
      d.marketplace,
      d.Channel,
      d.Marketplace_segment,
      date_generated AS Start_Date,
      date_generated AS End_Date,
      d.Actual_Value / (DATE_DIFF(d.end_date, d.start_date, DAY) + 1) AS Actual_Value
      FROM data d,
      UNNEST(GENERATE_DATE_ARRAY(d.start_date, d.end_date)) AS date_generated
      

    )oc
    on cast(coalesce(sc.date_pre,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,ebo.marketing_date ) as date) = cast(oc.Start_Date as date)
    and cast(coalesce(sc.date_pre,msc.marketing_date,mscc.marketing_date,msccc.marketing_date,ebo.marketing_date ) as date) = cast(oc.End_Date as date)
    and lower(oc.Channel) = lower(coalesce(sc.Channel_pre,msc.Channel,mscc.Channel,msccc.Channel))
;



CREATE OR REPLACE TABLE `MapleMonk.zouk_pandl` as

select 
Date,
MARKETPLACE,
COLLECTION,
PRODUCT_CATEGORY,
FINAL_MARKETPLACE,
Date_pre,
MARKETPLACE_pre,
Discount_Codes,
Coupon_Source,
Source_Type,
FINAL_MARKETPLACE_pre,
Mode_Of_Business1,
Mode_Of_Business2,
Grouped_Channel,
Channel,
SOURCE,
Brand,
REFERENCE_CODE,
Invoice_Code,
SKU,
SALEORDERITEMCODE,
COMMONSKU,
Product_Bucket,
CATEGORY_PRE,
PRODUCT_SUB_CATEGORY,
PRODUCT_TYPE,
collection_pre,
PRINT,
category_code,
Shipping_Type,
BAU_MRP_SALES,
SALES,
bau_discount1,
muntr_sor,
TRADE_MARGIN,
CCOGS,
BAU_DISCOUNT,
GST,
CHANNEL_MARGIN,
RETURNS,
LOGISTICS_COST,
cogs,
initial_cogs,
quantity,
store_rent,
store_cam,
store_elec,
store_int,
store_hvac,
store_other,
store_salary,
store_incentive,
store_bank,
offline_store_cost,
Spend,
Brand_Spend,
Other_Performance_Spend,
Meta_Spend,
Google_Spend,
Meta_1D_Conversions,
Meta_1D_Conversions_Value,
null return_quantity,
null return_Cogs,
null return_GST ,
null as return_sales,
null as return_mrp_sales,
null as return_LOGISTICS_COST,
null as return_trade_margin,
Marketplace_Segment,
cast(store_revenue_Share as float64)  store_revenue_Share,
new_customer_flag,
customer_id_final,
UTM_Source,
UTM_Campaign,
Campaign,
UTM_Medium,
Journey_Time,
cast(CCOGS as float64) as CCOGS_PROVISION,
case when ifnull(CCOGS,0) <> 0 then 'PROVISION' end as CCOGS_BASIS


from  `MapleMonk.zouk_pandl_intermediate` p
 
union all

select 

return_date as Date,
MARKETPLACE,
COLLECTION,
PRODUCT_CATEGORY,
FINAL_MARKETPLACE,
cast(null as date) as Date_pre,
cast(null as string) as MARKETPLACE_pre,
cast(null as string) Discount_Codes,
cast(null as string) Coupon_Source,
cast(null as string)  Source_Type,
cast(null as string) as FINAL_MARKETPLACE_pre,
Mode_Of_Business1,
Mode_Of_Business2,
Grouped_Channel,
Channel,
cast(null as string) as SOURCE,
Brand,
cast(null as string) as REFERENCE_CODE,
CAST(null as string) AS Invoice_Code,
SKU,
cast(null as string) as SALEORDERITEMCODE,
sku_code as COMMONSKU,
Product_Bucket,
cast(null as string) as CATEGORY_PRE,
PRODUCT_SUB_CATEGORY,
PRODUCT_TYPE,
cast(null as string) as collection_pre,
PRINT,
category_code,
cast(null as string) as Shipping_Type,
null as BAU_ONLINE,
null as SALES,
null as bau_discount1,
null as muntr_sor,
null as TRADE_MARGIN,
null as CCOGS,
null as BAU_DISCOUNT,
null as GST,
null as CHANNEL_MARGIN,
null as RETURNS,
null as LOGISTICS_COST,
null as cogs,
null as initial_cogs,
null as quantity,
null as store_rent,
null as store_cam,
null as store_elec,
null as store_int,
null as store_hvac,
null as store_other,
null as store_salary,
null as store_incentive,
null as store_bank,
null as offline_store_cost,
null as Spend,
null as Brand_Spend,
null as Other_Performance_Spend,
null as Meta_Spend,
null as Google_Spend,
null as Meta_1D_Conversions,
null as Meta_1D_Conversions_Value,
quantity as return_quantity,
return_Cogs,
return_GST ,
return_sales ,
return_BAU_MRP_ONLINE,

case when (ifnull(logistic_commission_value,0) * 
                        (case when tm_marketplace is not null then ifnull(return_BAU_MRP_ONLINE,0) else ifnull(return_sales,0) end)) = 0 
               then safe_divide(logistic_commission_actual_value,count(*)over(partition by last_day(return_date),lower(marketplace))) 
          else (logistic_commission_value *
                  (case when tm_marketplace is not null then ifnull(return_BAU_MRP_ONLINE,0) else ifnull(return_sales,0) end) ) end as return_LOGISTICS_COST , 



ifnull(case when tm_marketplace is not null then 
          (
         (case when return_BAU_MRP_ONLINE  >=  (ifnull(sales,0)) then return_BAU_MRP_ONLINE - (ifnull(sales,0)) else 0 end))
            else 0 end,0)
            
             AS return_trade_margin,
Marketplace_Segment ,
cast(null as float64) as store_revenue_Share,
cast(null as String) new_customer_flag,
cast(null as string) customer_id_final,
Cast(null as string) UTM_Source,
cast(null as string) UTM_Campaign,
cast(null as string) Campaign,
cast(null as string) UTM_Medium,
cast(null as string) Journey_Time,
cast(null as float64) as CCOGS_PROVISION,
cast(null as string) as CCOGS_BASIS
from
(

With returns as (

select cast(return_complete_date as date) Return_Date,
       ri.marketplace,
       upper(mm.Marketplace_Segments) AS MARKETPLACE_SEGMENT,
       item_sku as sku
       
       ,count(distinct concat(ifnull(ri.order_id,''),ifnull(ri.sale_order_item_code,''))) as quantity 
       ,max(ifnull(fi.SELLING_PRICE,0)) SELLING_PRICE
       ,count(distinct concat(ifnull(ri.order_id,''),ifnull(ri.sale_order_item_code,''))) * max(ifnull(fi.SELLING_PRICE,0))  as sales
       from(
      select * from maplemonk.zouk_UNICOMMERCE_RETURNS_INTERMEDIATE 
        where lower(marketplace) in (
                  select distinct 
                   lower(MARKETPLACE)  MARKETPLACE 
              from MapleMonk.zouk_db_Marketplace_Commissions
              where upper(PANDL_CATEGORY) = 'TRADE MARGIN' 
              ) and  item_sku is not null
       )
        RI
       left join 
       (
            select order_id,MARKETPLACE_SEGMENT,saleOrderItemCode,SELLING_PRICE 
            from  MapleMonk.zouk_UNICOMMERCE_FACT_ITEMS
            qualify row_number() over(partition by order_id,saleOrderItemCode order by 1) = 1 

       )FI
       
       on lower(FI.order_id) = lower(RI.order_id) and lower(FI.saleOrderItemCode) = lower(RI.sale_order_item_code)
   
LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from maplemonk.zouk_db_new_marketplace_mapping
                        ) 
                where rw =1
            ) mm
ON lower(trim(ri.marketplace)) = lower(trim(mm.marketplace))

where return_complete_date is not null and item_sku is not null
group by 1,2,3,4

)

select fi.*
  ,coalesce(p.commonsku,p1.commonsku) AS SKU_CODE
  ,pb.Product_Bucket AS Product_Bucket
  ,Upper(coalesce(p.name,p1.name)) as PRODUCT_NAME_Final
  ,upper(coalesce(p.Brand,p1.Brand)) AS Brand
  ,coalesce(Upper(p.CATEGORY),p1.CATEGORY) AS Product_Category
  ,Upper(coalesce(p.sub_category,p1.sub_category)) as Product_Sub_Category
  ,Upper(coalesce(p.collection,p1.collection)) Collection
  ,upper(coalesce(p.print,p1.print)) PRINT
  ,coalesce(p.category_code,p1.category_code) category_code
  ,upper(coalesce(p.PRODUCT_TYPE,p1.PRODUCT_TYPE)) PRODUCT_TYPE
  ,coalesce(p.BAU_OFFLINE,p1.BAU_OFFLINE) BAU_OFFLINE
  ,coalesce(p.BAU_ONLINE,p1.BAU_ONLINE) BAU_ONLINE
  ,coalesce(p.TAX_RATE,p1.TAX_RATE) FINAL_TAX_RATE
  ,coalesce(p.Type,p1.Type) as Type
  ,mm.FINAL_MARKETPLACE
  ,mm.Marketplace_Segments
  ,mm.TYPE_OF_SALE
  ,Upper(mm.Mode_of_Business_1) AS Mode_Of_Business1
  ,Upper(mm.Mode_Of_Business_2) AS Mode_Of_Business2
  ,Upper(mm.Channel) AS Channel
  ,Upper(mm.Grouped_Channel) AS Grouped_Channel
  ,(ifnull(return_resolved_cogs.resolved_cogs, 0) * ifnull(quantity,0)) as return_Cogs
  
  
  ,COALESCE(ofsm.tax_rate,fsm.tax_rate,case when cast(return_date as date) < '2025-09-22' then 0.12 else 0.05 end) * 
(
    IFNULL(sales, 0) 
) / (1 + COALESCE(ofsm.tax_rate,fsm.tax_rate,case when cast(return_date as date) < '2025-09-22' then 0.12 else 0.05 end)) AS Return_GST


  ,sales as return_sales

  ,coalesce((ifnull(sales,0)) / (1 - tm.commission_value) ,GREATEST(coalesce(p.BAU_ONLINE,p1.BAU_ONLINE),ifnull(sales,0))) as return_BAU_MRP_ONLINE  
 
  ,ifnull(ccogs.commission_value,0) as ccogs
  ,ifnull((safe_divide(ifnull(ccogs.actual_value,0), count(*) over(partition by ccogs.start_date,ccogs.end_date,lower(ccogs.MARKETPLACE)))),0)  as ccogs_Actual_value

  ,lc.commission_value logistic_commission_value
  ,lc.actual_value as logistic_commission_actual_value

  ,tm1.marketplace as tm_marketplace
 
 from returns fi

left join (select * 
                        from (select marketplace_sku skucode, name, category,brand, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE,type, row_number() over (partition by lower(marketplace_sku) order by length(ifnull(Category_Code,'')) desc ) rw 
                                   from zouk-wh.maplemonk.final_sku_master)
                        where rw = 1
                )    p 
  on lower(replace(fi.sku,' ','')) = lower(replace(p.skucode,' ',''))

left join (select * 
                        from (select Channel_Product_Id skucode, name, category,brand, sub_category, category_code, collection, print, PRODUCT_TYPE, commonsku, BAU_OFFLINE, BAU_ONLINE, TAX_RATE,type, row_number() over (partition by lower(Channel_Product_Id) order by length(ifnull(Category_Code,'')) desc) rw 
                                   from zouk-wh.maplemonk.final_sku_master)
                        where rw = 1
                )p1 
  on lower(replace(fi.sku,' ','')) = lower(replace(p1.skucode,' ',''))

left join (
    select lower(commonsku) as commonsku_key, max(Product_Bucket) as Product_Bucket
    from zouk-wh.maplemonk.final_sku_master
    where commonsku is not null and commonsku != ''
    group by 1
) pb
  on lower(coalesce(p.commonsku,p1.commonsku)) = pb.commonsku_key


LEFT JOIN (select * 
                from (Select *
                            , row_number() over (partition by lower(marketplace) order by 1) rw 
                        from maplemonk.zouk_db_new_marketplace_mapping
                        ) 
                where rw =1
            ) mm
ON lower(fi.marketplace) = lower(mm.marketplace)

left join (
    SELECT
        join_sku,
        START_DATE,
        END_DATE,
        path,
        resolved_cogs
    FROM (
        SELECT
            child_sku        AS join_sku,
            START_DATE,
            END_DATE,
            'child'          AS path,
            child_cogs       AS resolved_cogs,
            ROW_NUMBER() OVER (
                PARTITION BY child_sku, START_DATE, END_DATE
                ORDER BY parent_sku
            ) AS rn
        FROM `MapleMonk.Zouk_sku_Level_cogs`
        WHERE is_bundle = true

        UNION ALL

        SELECT
            parent_sku       AS join_sku,
            START_DATE,
            END_DATE,
            'parent'         AS path,
            cogs             AS resolved_cogs,
            1                AS rn
        FROM `MapleMonk.Zouk_sku_Level_cogs_parent`
    )
    WHERE rn = 1
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY join_sku, START_DATE, END_DATE, path
        ORDER BY 1
    ) = 1
) return_resolved_cogs
    ON  cast(return_date as date) >= return_resolved_cogs.START_DATE
    AND cast(return_date as date) <= return_resolved_cogs.END_DATE
    AND UPPER(TRIM(fi.sku)) = return_resolved_cogs.join_sku
    AND return_resolved_cogs.path = CASE
            WHEN lower(coalesce(p.type, p1.type)) = 'bundle' THEN 'child'
            ELSE 'parent'
        END


  left join (Select * from
                (
                select *,row_number() over(partition by commonsku order by 1)rw
                    from maplemonk.final_sku_master
                )where rw = 1
              ) fsm
  on lower(fsm.commonsku) = lower(coalesce(p.commonsku,p1.commonsku) ) and cast(Return_Date as date) >= '2025-09-22'

   left join (Select * from
                (
                select *,row_number() over(partition by commonsku order by 1)rw
                    from `MapleMonk.FINAL_SKU_MASTER_TEMP`
                )where rw = 1
              ) ofsm
   on lower(ofsm.commonsku) = lower(coalesce(p.commonsku,p1.commonsku) ) and cast(Return_Date as date) < '2025-09-22'

left join (  
      select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,cast(replace(ifnull(commission_value,'0'),'%','') as float64)/100 as commission_value
                    ,cast(Actual_Value as float64) as  Actual_Value
              from MapleMonk.zouk_db_Marketplace_Commissions
              where upper(PANDL_CATEGORY) = 'TRADE MARGIN'
             
         ) tm
             on cast(return_date as date) >= cast(tm.START_DATE as date) and cast(return_date as date) <= cast(tm.END_DATE as date) 
             and lower(fi.marketplace) = lower(tm.MARKETPLACE)
      

  left join (
               select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,case when lower(Commission_Type) like '%percent%' then cast(replace(commission_value,'%','') as float64)/100 end as commission_value
                    ,case when lower(Commission_Type) not like '%percent%' then cast(replace(commission_value,',','') as float64) end as actual_value
                    
              from MapleMonk.C_COGS
              where upper(PANDL_CATEGORY) = 'C COGS'
                and lower(trim(ifnull(Commission_Type, ''))) <> 'actual value'

             )ccogs
   on cast(return_date as date) >= cast(ccogs.START_DATE as date) and cast(return_date as date) <= cast(ccogs.END_DATE as date) 
   and lower(fi.marketplace) = lower(ccogs.MARKETPLACE)

  left join (
              select PARSE_DATE('%d-%b-%y',START_DATE) START_DATE
                    ,PARSE_DATE('%d-%b-%y',END_DATE) END_DATE
                    ,MARKETPLACE
                    ,cast(replace(Estimated_Logistics_Cost,'%','') as float64)/100 as commission_value
                    ,cast(Actual_Value as float64) as  Actual_Value
              from MapleMonk.zouk_db_LOGISTICS_COSTS
              qualify row_number() over(partition by START_DATE,END_DATE,lower(MARKETPLACE) order by 1) = 1
             )lc
   on cast(return_date as date) >= cast(lc.START_DATE as date) and cast(return_date as date) <= cast(lc.END_DATE as date) 
   and lower(fi.marketplace) = lower(lc.MARKETPLACE)

     left join ( select distinct 
                   upper(MARKETPLACE)  MARKETPLACE 
              from MapleMonk.zouk_db_Marketplace_Commissions
              where upper(PANDL_CATEGORY) = 'TRADE MARGIN' 
             ) tm1
   on lower(fi.marketplace) = lower(tm1.MARKETPLACE)
)

union all

select
  ccogs_date as Date,
  upper(channel_name) as MARKETPLACE,
  cast(null as string) COLLECTION,
  cast(null as string) PRODUCT_CATEGORY,
  upper(channel_name) as FINAL_MARKETPLACE,
  cast(null as date) Date_pre,
  cast(null as string) MARKETPLACE_pre,
  cast(null as string) Discount_Codes,
  cast(null as string) Coupon_Source,
  cast(null as string) Source_Type,
  cast(null as string) FINAL_MARKETPLACE_pre,
  cast(null as string) Mode_Of_Business1,
  cast(null as string) Mode_Of_Business2,
  cast(null as string) Grouped_Channel,
  upper(channel_name) as Channel,
  cast(null as string) SOURCE,
  cast(null as string) Brand,
  cast(null as string) REFERENCE_CODE,
  cast(null as string) Invoice_Code,
  cast(null as string) SKU,
  cast(null as string) SALEORDERITEMCODE,
  cast(null as string) COMMONSKU,
  cast(null as string) Product_Bucket,
  cast(null as string) CATEGORY_PRE,
  cast(null as string) PRODUCT_SUB_CATEGORY,
  cast(null as string) PRODUCT_TYPE,
  cast(null as string) collection_pre,
  cast(null as string) PRINT,
  cast(null as string) category_code,
  cast(null as string) Shipping_Type,
  cast(null as float64) BAU_MRP_SALES,
  cast(null as float64) SALES,
  cast(null as float64) bau_discount1,
  cast(null as float64) muntr_sor,
  cast(final_ccogs as float64) as TRADE_MARGIN,
  cast(final_ccogs as float64) as CCOGS,
  cast(null as float64) BAU_DISCOUNT,
  cast(null as float64) GST,
  cast(null as float64) CHANNEL_MARGIN,
  cast(null as float64) RETURNS,
  cast(null as float64) LOGISTICS_COST,
  cast(null as float64) cogs,
  cast(null as float64) initial_cogs,
  cast(null as float64) quantity,
  cast(null as float64) store_rent,
  cast(null as float64) store_cam,
  cast(null as float64) store_elec,
  cast(null as float64) store_int,
  cast(null as float64) store_hvac,
  cast(null as float64) store_other,
  cast(null as float64) store_salary,
  cast(null as float64) store_incentive,
  cast(null as float64) store_bank,
  cast(null as float64) offline_store_cost,
  cast(null as float64) Spend,
  cast(null as float64) Brand_Spend,
  cast(null as float64) Other_Performance_Spend,
  cast(null as float64) Meta_Spend,
  cast(null as float64) Google_Spend,
  cast(null as float64) Meta_1D_Conversions,
  cast(null as float64) Meta_1D_Conversions_Value,
  cast(null as float64) return_quantity,
  cast(null as float64) return_Cogs,
  cast(null as float64) return_GST,
  cast(null as float64) return_sales,
  cast(null as float64) return_mrp_sales,
  cast(null as float64) return_LOGISTICS_COST,
  cast(null as float64) return_trade_margin,
  CASE
      WHEN UPPER(channel_name) IN ('INSTAMART', 'INSTAMART_MANUAL_2','BLINKIT_MANUAL')
          THEN 'QUICK-COMMERCE'
      ELSE 'E-COMMERCE'
  END AS Marketplace_Segment,
  cast(null as float64) store_revenue_Share,
  cast(null as string) new_customer_flag,
  cast(null as string) customer_id_final,
  cast(null as string) UTM_Source,
  cast(null as string) UTM_Campaign,
  cast(null as string) Campaign,
  cast(null as string) UTM_Medium,
  cast(null as string) Journey_Time,
  cast(provision_ccogs as float64) as CCOGS_PROVISION,
  ccogs_basis as CCOGS_BASIS
from (

  with ccogs_provision as (
    select upper(trim(channel_name)) as channel_name,
           cast(ccogs_date as date)  as ccogs_date,
           cast(ccogs as float64)    as ccogs
    from (
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_myntra`
      union all
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_flipkart`
      union all
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_instamart`
      union all
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_ajio`
      union all
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_Cocoblu_RZ`
      union all
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_blinkit`
      union all
      select channel_name, ccogs_date, ccogs from `zouk-wh.MapleMonk.finance_ccogs_Cocoblu`
    )
  ),

  ccogs_invoice as (
    select lower(trim(MARKETPLACE))              as marketplace,
           parse_date('%d-%b-%y', START_DATE)    as start_date,
           parse_date('%d-%b-%y', END_DATE)      as end_date,
           sum(safe_cast(replace(cast(COMMISSION_VALUE as string), ',', '') as float64)) as invoice_amount
    from MapleMonk.C_COGS
    where upper(trim(PANDL_CATEGORY)) = 'C COGS'
      and lower(trim(Commission_Type)) = 'actual value'
      and nullif(trim(cast(COMMISSION_VALUE as string)), '') is not null
    group by 1, 2, 3
  ),

  provision_with_invoice as (
    select p.channel_name,
           p.ccogs_date,
           p.ccogs as provision_ccogs,
           i.start_date,
           i.end_date,
           i.invoice_amount
    from ccogs_provision p
    left join ccogs_invoice i
      on lower(p.channel_name) = i.marketplace
     and p.ccogs_date between i.start_date and i.end_date
  ),


  orphan_invoice as (
    select upper(i.marketplace)    as channel_name,
           i.end_date              as ccogs_date,
           cast(null as float64)   as provision_ccogs,
           i.start_date,
           i.end_date,
           i.invoice_amount
    from ccogs_invoice i
    where i.marketplace in (select distinct lower(channel_name) from ccogs_provision)
      and not exists (
            select 1 from ccogs_provision p
            where lower(p.channel_name) = i.marketplace
              and p.ccogs_date between i.start_date and i.end_date
          )
  ),

  joined as (
    select * from provision_with_invoice
    union all
    select * from orphan_invoice
  )

  select
    channel_name,
    ccogs_date,
    provision_ccogs,
    case
      when invoice_amount is null then provision_ccogs
      when ifnull(sum(provision_ccogs) over (partition by channel_name, start_date, end_date), 0) <> 0
        then ifnull(provision_ccogs, 0) * invoice_amount
             / sum(provision_ccogs) over (partition by channel_name, start_date, end_date)
      else invoice_amount / count(*) over (partition by channel_name, start_date, end_date)
    end as final_ccogs,
    case when invoice_amount is null then 'PROVISION' else 'INVOICE' end as ccogs_basis
  from joined
);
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
            