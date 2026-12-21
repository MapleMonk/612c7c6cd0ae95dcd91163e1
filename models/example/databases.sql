{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE `maplemonk.prolicious_gokwik_abandoned_carts_fact_items_intermediate` AS

WITH combined_carts AS (
  SELECT
    CAST(ID AS STRING) AS id,
    SAFE.PARSE_DATETIME('%d/%m/%Y %I:%M %p', TRIM(Created_At)) AS parsed_created_at,
    SAFE.PARSE_DATETIME('%d/%m/%Y %I:%M %p', TRIM(Updated_At)) AS parsed_updated_at,
    SAFE_CAST(EMAIL_DATE AS TIMESTAMP) AS email_ts,
    NULLIF(TRIM(Customer_Name), '') AS customer_name,
    CAST(Phone_Number AS STRING) AS phone_number,
    NULLIF(TRIM(Email_ID), '') AS email_id,
    SAFE_CAST(Amount AS FLOAT64) AS cart_amount,
    COALESCE(SAFE_CAST(Discount_Total AS FLOAT64), 0.0) AS cart_discount,
    NULLIF(TRIM(Drop_Stage), '') AS cart_abandonment_stage,
    NULLIF(TRIM(Utm_Source), '') AS source,
    NULLIF(TRIM(Utm_Campaign), '') AS utm_campaign,
    NULLIF(TRIM(Utm_Medium), '') AS utm_medium,
    COALESCE(
      NULLIF(TRIM(Discount_Code), ''),
      NULLIF(TRIM(Automatic_Discount_Code), ''),
      NULLIF(TRIM(Exit_Discount_Code), '')
    ) AS dsicount_code,
    SAFE_CAST(MRP_Total AS FLOAT64) AS cart_mrp_value,
    Line_items AS raw_line_items,
    _airbyte_emitted_at AS sync_ts
  FROM `maplemonk.abandoned_carts_report_csv_from_mail`
  WHERE ID IS NOT NULL

  UNION ALL

  SELECT
    CAST(id AS STRING) AS id,
    CASE
      WHEN EXTRACT(YEAR FROM `Created At` AT TIME ZONE 'UTC') < 100 THEN
        DATETIME(
          SAFE.DATE(
            2000 + EXTRACT(DAY FROM `Created At` AT TIME ZONE 'UTC'),
            EXTRACT(MONTH FROM `Created At` AT TIME ZONE 'UTC'),
            EXTRACT(YEAR FROM `Created At` AT TIME ZONE 'UTC')
          ),
          TIME(`Created At`, 'UTC')
        )
      ELSE DATETIME(`Created At`, 'UTC')
    END AS parsed_created_at,
    CASE
      WHEN EXTRACT(YEAR FROM `Updated At` AT TIME ZONE 'UTC') < 100 THEN
        DATETIME(
          SAFE.DATE(
            2000 + EXTRACT(DAY FROM `Updated At` AT TIME ZONE 'UTC'),
            EXTRACT(MONTH FROM `Updated At` AT TIME ZONE 'UTC'),
            EXTRACT(YEAR FROM `Updated At` AT TIME ZONE 'UTC')
          ),
          TIME(`Updated At`, 'UTC')
        )
      ELSE DATETIME(`Updated At`, 'UTC')
    END AS parsed_updated_at,
    CAST(NULL AS TIMESTAMP) AS email_ts,
    NULLIF(TRIM(`Customer Name`), '') AS customer_name,
    CAST(`Phone Number` AS STRING) AS phone_number,
    NULLIF(TRIM(`Email ID`), '') AS email_id,
    SAFE_CAST(Amount AS FLOAT64) AS cart_amount,
    COALESCE(SAFE_CAST(`Discount Total` AS FLOAT64), 0.0) AS cart_discount,
    NULLIF(TRIM(`Drop Stage`), '') AS cart_abandonment_stage,
    NULLIF(TRIM(`Utm Source`), '') AS source,
    NULLIF(TRIM(`Utm Campaign`), '') AS utm_campaign,
    NULLIF(TRIM(`Utm Medium`), '') AS utm_medium,
    COALESCE(
      NULLIF(TRIM(`Discount Code`), ''),
      NULLIF(TRIM(`Automatic Discount Code`), ''),
      NULLIF(TRIM(`Exit Discount Code`), '')
    ) AS dsicount_code,
    SAFE_CAST(`MRP Total` AS FLOAT64) AS cart_mrp_value,
    `Line items` AS raw_line_items,
    CAST(NULL AS TIMESTAMP) AS sync_ts
  FROM `maplemonk.gokwik_abandoned_cart_historical_data`
  WHERE id IS NOT NULL
),

deduplicated_carts AS (
  SELECT *
  FROM combined_carts
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id
    ORDER BY
      parsed_updated_at DESC NULLS LAST,
      sync_ts DESC NULLS LAST
  ) = 1
)

SELECT
  id,
  COALESCE(DATE(parsed_created_at), DATE(email_ts)) AS cart_date,
  customer_name,
  phone_number,
  email_id,
  cart_amount,
  cart_discount,
  cart_abandonment_stage,
  source,
  utm_campaign,
  utm_medium,
  dsicount_code,
  cart_mrp_value,
  REGEXP_REPLACE(
    REPLACE(LTRIM(TRIM(raw_line_items), '#'), '&amp;', '&'),
    r'(\*[0-9]+(?:\.[0-9]+)?)#',
    r'\1 | '
  ) AS line_items
FROM deduplicated_carts
;

create or replace table maplemonk.prolicious_gokwik_abandoned_carts_fact_items as
with split_products as (
  select
    id as cart_id,
    cart_date,
    customer_name,
    phone_number,
    email_id,
    cart_amount as cart_value,
    cart_discount,
    cart_abandonment_stage,
    source,
    utm_campaign,
    utm_medium,
    dsicount_code,
    cart_mrp_value,
    regexp_replace(line_items, r'\*[0-9]+(?:\.[0-9]+)?(?: \| |$)', '|||') as cleaned_line 
  from maplemonk.prolicious_gokwik_abandoned_carts_fact_items_intermediate
  where line_items is not null
),

extracted_products as (
  select
    cart_id,
    cart_date,
    customer_name,
    phone_number,
    email_id,
    cart_value,
    cart_discount,
    cart_abandonment_stage,
    source,
    utm_campaign,
    utm_medium,
    dsicount_code,
    cart_mrp_value,
    if(regexp_contains(trim(item), r'^#[^(]+\((.+)\)$'),
       regexp_extract(trim(item), r'^#[^(]+\((.+)\)$'),
       trim(item)) as product
  from split_products,
       unnest(split(cleaned_line, '|||')) as item
  where trim(item) != ''
),

distinct_cart_products as (
  select distinct 
    cart_id, 
    cart_date,
    customer_name,
    phone_number,
    email_id,
    cart_value,
    cart_discount,
    cart_abandonment_stage,
    source,
    utm_campaign,
    utm_medium,
    dsicount_code,
    cart_mrp_value,
    product
  from extracted_products
)

select
  cart_id,
  cart_date,
  customer_name,
  phone_number,
  email_id,
  cart_value,
  cart_discount,
  cart_abandonment_stage,
  source,
  utm_campaign,
  utm_medium,
  dsicount_code,
  cart_mrp_value,
  array_to_string(array_agg(product order by product), ' + ') as product_combination,
  count(product) as products_in_combo
from distinct_cart_products
group by 1,2,3,4,5,6,7,8,9,10,11,12,13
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
            