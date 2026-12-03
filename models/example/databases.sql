{{ config(
            materialized='table',
                post_hook={
                    "sql": "create or replace table rubysorganics_db.maplemonk.rubys_organics_sku_master as with amazon_skus as ( select * from ( select upper(trim(sku)) as asin, upper(trim(\"SKU Code\")) as sku_code, upper(trim(name)) as product_name, row_number() over (partition by upper(trim(sku)) order by 1 desc) as rw from rubysorganics_db.maplemonk.gs_amazon ) where rw = 1 ), myntra_skus as ( select * from ( select upper(trim(\"Style ID\")) as myntra_style_id, upper(trim(\"SKU Code\")) as sku_code, upper(trim(name)) as product_name, row_number() over (partition by upper(trim(\"Style ID\")) order by 1 desc) as rw from rubysorganics_db.maplemonk.gs_myntra ) where rw = 1 ), nykaa_skus as ( select * from ( select upper(trim(SKU)) as nykaa_sku, upper(trim(\"SKU Code\")) as sku_code, upper(trim(name)) as product_name, row_number() over (partition by upper(trim(SKU)) order by 1 desc) as rw from rubysorganics_db.maplemonk.gs_nykaa ) where rw = 1 ), marketplace_skus as ( select \'AMAZON\' as marketplace,* EXCLUDE (rw) from amazon_skus union all select \'MYNTRA\' as marketplace,* EXCLUDE (rw) from myntra_skus union all select \'NYKAA\' as marketplace,* EXCLUDE (rw) from nykaa_skus ), sku_attributes as ( select upper(trim(\"Product Name\")) as main_product_name, upper(trim(\"CATEGORIES\")) as product_category, upper(trim(\"HSN Code\")) as hsn_code, upper(trim(\"Ean Code\")) as ean_code, cast(trim(replace(mrp,\',\',\'\')) as float) as mrp from RUBYSORGANICS_DB.MAPLEMONK.GS_ALL_SKU qualify row_number() over (partition by upper(trim(\"Product Name\")) order by 1 desc)=1 ), mrp_cogs as ( select * from RUBYSORGANICS_DB.MAPLEMONK.GS_MRP_COGS_SHEET1 qualify row_number() over (partition by upper(trim(\"Product Title\")) order by 1 desc) = 1 ) select coalesce(s.main_product_name,m.product_name,upper(trim(mc.\"Product Title\"))) as product_name, s.product_category, s.hsn_code, s.ean_code, coalesce(cast(replace(mc.mrp,\',\',\'\') as float),s.mrp) as mrp, cast(replace(mc.\"COGS FINAL JUHEE\",\',\',\'\') as float) as cogs, m.asin as product_id, m.marketplace from marketplace_skus m full outer join sku_attributes s on m.product_name = s.main_product_name full outer join mrp_cogs mc on upper(trim(mc.\"Product Title\")) = coalesce(m.product_name,s.main_product_name) ;",
                    "transaction": true
                }
            ) }}
            with sample_data as (

                select * from RUBYSORGANICS_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            