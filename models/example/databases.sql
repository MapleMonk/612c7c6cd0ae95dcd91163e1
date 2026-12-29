{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE snitch_db.maplemonk.meta_mapping_cogs_sku_vv2 AS
WITH
stg_raw AS (
    SELECT sku_group::STRING AS sg_raw, 1::NUMBER AS prio, l_1_category::STRING AS l1_raw, category::STRING AS cat_raw, fit::STRING AS fit_raw,
           collar::STRING AS collar_raw, print_design::STRING AS print_raw, material::STRING AS material_raw, cogs::STRING AS cogs_raw,
           color::STRING AS color_raw, 5::NUMBER AS cprio, NULL::STRING AS wash_expl, NULL::STRING AS wash_txt
    FROM snitch_db.maplemonk.snitch_pts_bharat
    UNION ALL SELECT sku_group, 2, l_1_category, category, fit, collar, print_design, material, cogs, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_manish
    UNION ALL SELECT sku_group, 3, l_1_category, category, fit, collar, print_design, material, cogs, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_khushal
    UNION ALL SELECT REPLACE(sku_group, 'FK-', ''), 4, l_1_category, category, fit, collar, print_design, material, cogs, parent_color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_seemi
    UNION ALL SELECT fabric_code, 5, l_1_category, category, fit, collar, print_design_, material, cogs, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_conv__fabric
    UNION ALL SELECT fabric_code, 6, 'plus', category, fit, collar, print_design_, material, price, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_plus_size_fabric_placed
    UNION ALL SELECT COALESCE(NULLIF(TRIM(sku_group), ''), fabric_code), 7, l_1_category, category, fit, collar, print_design, material, cogs, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_anoop
    UNION ALL SELECT COALESCE(NULLIF(TRIM(sku), ''), fabric_code), 8, l_1_category, category, NULL, NULL, print_design_, composition, cogs, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_ss_27__buying
    UNION ALL SELECT COALESCE(NULLIF(TRIM(sku), ''), fabric_code), 9, l_1_category, category, NULL, NULL, print_design_, composition, cogs, color, 5, NULL, NULL
    FROM snitch_db.maplemonk.snitch_pts_online_exclusive
    UNION ALL SELECT sku_group, 10, style, category, fit, collar_new, print_design_mapped, material_new, NULL, color, 1, NULL, NULL
    FROM snitch_db.maplemonk.metafields_data
    UNION ALL SELECT sku, 11, NULL, category, fit, collar, pattern, composition, NULL, COALESCE(NULLIF(TRIM(final_color), ''), color), 2, NULL, finishtype
    FROM snitch_db.maplemonk.logic_final_item_master
    UNION ALL SELECT sku_group, 12, l1_category, catgeory, fit, collar_new, print_design_mapped, material_new, NULL, color, 8, NULL, NULL
    FROM snitch_db.maplemonk.production_pipeline_logs
    UNION ALL SELECT addl_item_code, 13, NULL, category, fit, collar, pattern, "COMPOSITION/FABRIC_CONTENT", NULL,
           COALESCE(NULLIF(TRIM(color_name), ''), color), 6, NULL, NULL
    FROM snitch_db.maplemonk.temp_item_master
    UNION ALL SELECT sku_group, 14, l1_category, category, fit, collar, print_design, material, NULL, color, 9, NULL, NULL
    FROM snitch_db.maplemonk.d2p_tool_transformed_dates
    UNION ALL SELECT sku_group, 16, 'long_tail', category, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
    FROM snitch_db.maplemonk.long_tail_product_tracking_long_tail_data
    UNION ALL SELECT sku_group, 31, NULL, NULL, product_name, product_name, product_name, product_name, NULL, NULL, NULL, NULL, CONCAT_WS(' ', product_name, title, product_tags)
    FROM snitch_db.maplemonk.metafields_data
    UNION ALL SELECT sku, 32, NULL, NULL, CONCAT_WS(' ', itemname, description), CONCAT_WS(' ', itemname, description),
           CONCAT_WS(' ', itemname, description), CONCAT_WS(' ', itemname, description), NULL, NULL, NULL, NULL, itemname
    FROM snitch_db.maplemonk.logic_final_item_master
    UNION ALL SELECT addl_item_code, 33, NULL, NULL, CONCAT_WS(' ', product_name, "DESCRTIPTION_OF_THE_GARMENT"), CONCAT_WS(' ', product_name, "DESCRTIPTION_OF_THE_GARMENT"),
           CONCAT_WS(' ', product_name, "DESCRTIPTION_OF_THE_GARMENT"), CONCAT_WS(' ', product_name, "DESCRTIPTION_OF_THE_GARMENT"), NULL, NULL, NULL, NULL, product_name
    FROM snitch_db.maplemonk.temp_item_master
    UNION ALL SELECT sku_group, 35, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           REGEXP_SUBSTR(' ' || LOWER(REGEXP_REPLACE(CONCAT_WS(' ', product_name, title, product_tags), '[^A-Za-z0-9]+', ' ')) || ' ', '(^| )(off white|charcoal grey|dark grey|light grey|dark blue|light blue|ice blue|sky blue|navy blue|navy|black|white|blue|grey|gray|brown|olive|green|beige|khaki|cream|maroon|red|yellow|orange|pink|purple|tan|indigo|burgundy|teal|mustard|rust|coffee|lavender|peach|mint|lilac|sand|stone|charcoal)( |$)', 1, 1, 'i', 2), 10, NULL, NULL
    FROM snitch_db.maplemonk.metafields_data
    UNION ALL SELECT v.value:sku::STRING, 36, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           REGEXP_SUBSTR(' ' || LOWER(REGEXP_REPLACE(CONCAT_WS(' ', p.title, p.description), '[^A-Za-z0-9]+', ' ')) || ' ', '(^| )(off white|charcoal grey|dark grey|light grey|dark blue|light blue|ice blue|sky blue|navy blue|navy|black|white|blue|grey|gray|brown|olive|green|beige|khaki|cream|maroon|red|yellow|orange|pink|purple|tan|indigo|burgundy|teal|mustard|rust|coffee|lavender|peach|mint|lilac|sand|stone|charcoal)( |$)', 1, 1, 'i', 2), 11, NULL, NULL
    FROM snitch_db.maplemonk.new_meafields_product_products_graph_ql p,
         LATERAL FLATTEN(INPUT => p.variants) v
    WHERE v.value:sku IS NOT NULL
    UNION ALL SELECT v.value:sku::STRING, 34, NULL, NULL, NULL, NULL, NULL, NULL, NULL, o.value:values[0]::STRING, 4, NULL, CONCAT_WS(' ', p.title, p.description, p.tags::STRING)
    FROM snitch_db.maplemonk.new_meafields_product_products_graph_ql p,
         LATERAL FLATTEN(INPUT => p.variants) v,
         LATERAL FLATTEN(INPUT => p.options) o
    WHERE v.value:sku IS NOT NULL AND LOWER(o.value:name::STRING) IN ('color', 'colour')
    UNION ALL SELECT sku, 90, NULL, NULL, NULL, NULL, NULL, NULL, NULL, uc_color, 7, NULL, NULL
    FROM snitch_db.maplemonk.uc_final_item_master
    UNION ALL SELECT sku_group, 91, NULL, NULL, NULL, NULL, NULL, NULL, po_cp::STRING, NULL, NULL, NULL, NULL
    FROM snitch_db.maplemonk.logic_purchase_order
    WHERE NULLIF(TRIM(sku_group), '') IS NOT NULL AND TRY_TO_NUMBER(REPLACE(po_cp::STRING, ',', '')) > 0
    QUALIFY ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY order_date DESC) = 1
),
keyed AS (
    SELECT r.*, UPPER(REPLACE(TRIM(SPLIT_PART(sg_raw, '/', 1)), ' ', '')) AS c1
    FROM stg_raw r
    WHERE sg_raw IS NOT NULL
),
keyed2 AS (
    SELECT k.*,
           CASE WHEN LEFT(c1, 2) = 'R4' THEN '4' || SUBSTR(c1, 3) WHEN c1 LIKE 'PP-%' THEN SUBSTR(c1, 4) ELSE c1 END AS c0,
           LOWER(l1_raw) AS l1w, LOWER(cat_raw) AS catw, LOWER(fit_raw) AS fw, LOWER(collar_raw) AS cw,
           LOWER(print_raw) AS pw, LOWER(material_raw) AS mw, LOWER(color_raw) AS colw,
           LOWER(wash_expl) AS wxw,
           ' ' || REGEXP_REPLACE(LOWER(COALESCE(wash_txt, '')), '[^a-z0-9]+', ' ') || ' ' AS wt,
           ' ' || REGEXP_REPLACE(LOWER(COALESCE(color_raw, '')), '[^a-z0-9]+', ' ') || ' ' AS ct
    FROM keyed k
),
stg_n AS (
    SELECT DISTINCT
        RTRIM(COALESCE(
            CASE
                WHEN REGEXP_LIKE(c0, '^PP[0-9]+-.+')  THEN REGEXP_SUBSTR(c0, '^PP[0-9]+-([^-]+-[^-]+)', 1, 1, 'e', 1)
                WHEN REGEXP_LIKE(c0, '^(MP|4C|FK)-.*') THEN SPLIT_PART(c0, '-', 1) || '-' || SPLIT_PART(c0, '-', 2) || '-' || SPLIT_PART(c0, '-', 3)
                ELSE SPLIT_PART(c0, '-', 1) || '-' || SPLIT_PART(c0, '-', 2)
            END, c0), '-') AS sku_group,
        prio, cprio,
        CASE WHEN l1w LIKE '%plus%' THEN 'plus'
             WHEN l1w LIKE '%lux%' THEN 'luxe'
             WHEN l1w LIKE '%long%tail%' THEN 'long_tail'
             WHEN l1w LIKE '%snitch%' THEN 'snitch' END AS l1_n,
        CASE WHEN catw IN ('', 'n/a', 'na', 'none', 'null', '-', 'other', 'others', '(nil)', 'nil', 'default') OR catw LIKE '%garment%' THEN NULL
             ELSE TRIM(catw) END AS cat_n,
        CASE WHEN prio < 20 OR fw LIKE '%fit%' OR fw LIKE ANY ('%baggy%', '%bootcut%', '%boot cut%', '%flare%', '%carrot%', '%balloon%', '%skinny%', '%bell bottom%', '%bellbottom%', '%wide leg%') THEN
            CASE
                WHEN fw LIKE '%cust%' AND fw LIKE '%slim%' THEN 'Custom Slim Fit'
                WHEN fw LIKE '%cust%' AND fw LIKE '%straight%' THEN 'Custom Straight Fit'
                WHEN fw LIKE '%cust%' AND fw LIKE '%regu%' THEN 'Custom Regular Fit'
                WHEN fw LIKE '%cust%' AND fw LIKE '%relax%' THEN 'Custom Relaxed Fit'
                WHEN fw LIKE '%cust%' THEN 'Custom Fit'
                WHEN fw LIKE '%crop%' AND fw LIKE '%box%' THEN 'Cropped Box Fit'
                WHEN fw LIKE '%crop%' AND fw LIKE '%overs%' THEN 'Cropped Oversized Fit'
                WHEN fw LIKE '%crop%' AND fw LIKE '%regu%' THEN 'Cropped Regular Fit'
                WHEN fw LIKE '%super%' AND fw LIKE '%baggy%' THEN 'Super Baggy Fit'
                WHEN fw LIKE '%straight%' AND fw LIKE '%loose%' THEN 'Straight Loose Fit'
                WHEN fw LIKE '%kurta%' THEN 'Regular Kurta Fit'
                WHEN fw LIKE '%overshirt%' THEN 'Overshirt Fit'
                WHEN fw LIKE '%wide%' AND fw LIKE '%leg%' THEN 'Wide Leg'
                WHEN fw LIKE '%wide%' THEN 'Wide Fit'
                WHEN fw LIKE '%bell%' THEN 'Bellbottom Fit'
                WHEN fw LIKE '%barrel%' THEN 'Barrel Fit'
                WHEN fw LIKE '%slouch%' THEN 'Slouchy Fit'
                WHEN fw LIKE '%balloon%' THEN 'Balloon Fit'
                WHEN fw LIKE '%boot%' THEN 'Bootcut'
                WHEN fw LIKE '%flar%' THEN 'Flared Fit'
                WHEN fw LIKE '%taper%' THEN 'Tapered Fit'
                WHEN fw LIKE '%comfort%' THEN 'Comfort Fit'
                WHEN fw LIKE '%carrot%' THEN 'Carrot Fit'
                WHEN fw LIKE '%skinny%' THEN 'Skinny Fit'
                WHEN fw LIKE '%baggy%' THEN 'Baggy Fit'
                WHEN fw LIKE '%loose%' THEN 'Loose Fit'
                WHEN fw LIKE '%relax%' THEN 'Relaxed Fit'
                WHEN fw LIKE '%slim%' THEN 'Slim Fit'
                WHEN fw LIKE '%box%' THEN 'Box Fit'
                WHEN fw LIKE '%overs%' THEN 'Oversized Fit'
                WHEN fw LIKE '%straight%' THEN 'Straight Fit'
                WHEN fw LIKE '%regu%' THEN 'Regular Fit'
            END
        END AS fit_n,
        CASE
            WHEN cw LIKE '%turtle%' THEN 'Turtle Neck'
            WHEN cw LIKE '%baseball%' THEN 'Baseball'
            WHEN cw LIKE '%button%' THEN 'Button Down'
            WHEN cw LIKE '%polo%' THEN 'Polo'
            WHEN cw LIKE '%round%' OR cw LIKE '%crew%' THEN 'Round'
            WHEN prio < 20 AND cw LIKE '%shawl%' THEN 'Shawl'
            WHEN prio < 20 AND cw LIKE '%classic%' THEN 'Classic'
            WHEN prio < 20 AND cw LIKE '%spread%' THEN 'Spread'
            WHEN cw LIKE '%mandarin%' THEN 'Mandarin'
            WHEN prio < 20 AND cw LIKE '%high%neck%' THEN 'High Neck'
            WHEN prio < 20 AND cw LIKE '%hood%' THEN 'Hooded'
            WHEN cw LIKE '%cuban%' THEN 'Cuban'
            WHEN prio < 20 AND NULLIF(TRIM(cw), '') IS NOT NULL AND TRIM(cw) NOT IN ('n/a', 'na', 'none', 'null', '-', '0') THEN 'Others'
        END AS collar_n,
        CASE
            WHEN pw LIKE '%technical%' THEN 'technical'
            WHEN pw LIKE '%embroid%' OR pw LIKE '%embriodered%' THEN 'embroidered'
            WHEN pw LIKE '%embellish%' THEN 'embellished'
            WHEN pw LIKE ANY ('%print%', '%animal%', '%floral%', '%geometric%', '%graphic%', '%polka%', '%tie%', '%dye%') THEN 'printed'
            WHEN pw LIKE ANY ('%self design%', '%textured%', '%jacquard%', '%knit%') THEN 'self design & textured'
            WHEN pw LIKE '%strip%' THEN 'stripes'
            WHEN pw LIKE '%check%' THEN 'checks'
            WHEN pw LIKE ANY ('%solid%', '%plain%', '%dobby%', '%dolly%') THEN 'solid'
            WHEN prio < 20 AND pw LIKE '%others%' THEN 'printed'
        END AS print_n,
        CASE
            WHEN mw LIKE '%linen%' THEN 'Linen'
            WHEN mw LIKE '%stainless%' THEN 'Stainless Steel'
            WHEN mw LIKE ANY ('%cotton%', '%coton%', '%ctn%', '%oxfo%', '%dobby%', '%filafel%', '%corduroy%', '%denim%') THEN 'Cotton'
            WHEN mw LIKE '%terry%' THEN 'Terry'
            WHEN mw LIKE '%modal%' THEN 'Modal'
            WHEN mw LIKE '%tencil%' THEN 'Tencil'
            WHEN mw LIKE ANY ('%tencel%', '%tensel%', '%lyocell%') THEN 'Tencel'
            WHEN mw LIKE ANY ('%rayon%', '%viscose%') THEN 'Rayon'
            WHEN mw LIKE '%nylon%' THEN 'Nylon'
            WHEN mw LIKE ANY ('%polyester%', '%poyester%', '%poly%', '%lycra%', '%synthetic%', '%popcorn%') THEN 'Polyester'
            WHEN prio < 20 AND mw LIKE ANY ('%double%', '%melange%') THEN 'Cotton'
            WHEN prio < 20 AND NULLIF(TRIM(mw), '') IS NOT NULL AND TRIM(mw) NOT IN ('n/a', 'na', 'none', 'null', '-', '0') THEN 'Others'
        END AS material_n,
        CASE WHEN NULLIF(TRIM(colw), '') IS NULL OR TRIM(colw) IN ('n/a', 'na', 'none', 'null', '-', '0') OR REGEXP_LIKE(TRIM(colw), '^[0-9]+$') THEN NULL ELSE TRIM(colw) END AS color_n,
        CASE WHEN wt LIKE '% ice %' OR wt LIKE '% light %' THEN 'light'
             WHEN wt LIKE '% dark %' THEN 'dark'
             WHEN wt LIKE '% mid %' OR wt LIKE '% medium %' THEN 'mid'
             WHEN wt LIKE '% black %' THEN 'black'
             WHEN wt LIKE '% grey %' OR wt LIKE '% gray %' THEN 'grey'
             WHEN ct LIKE '% ice %' OR ct LIKE '% light %' THEN 'light'
             WHEN ct LIKE '% dark %' THEN 'dark'
             WHEN ct LIKE '% vintage %' THEN 'vintage' END AS wash_shade,
        CASE WHEN wt LIKE '% acid %' THEN 'acid wash'
             WHEN wt LIKE ANY ('% distressed %', '% distress %', '% ripped %', '% rip %', '% torn %') THEN 'distressed'
             WHEN wt LIKE '% ombre %' THEN 'ombre'
             WHEN wt LIKE ANY ('% raw %', '% rinse %', '% rinsed %', '% unwashed %') THEN 'raw'
             WHEN wt LIKE ANY ('% washed %', '% wash %') THEN 'washed' END AS wash_treat,
        NULLIF(TRY_TO_NUMBER(REPLACE(TRIM(cogs_raw), ',', '')), 0) AS cogs_n
    FROM keyed2
),
picked AS (
    SELECT
        sku_group,
        GET(ARRAY_AGG(l1_n)       WITHIN GROUP (ORDER BY prio),  0)::STRING AS l1_src,
        GET(ARRAY_AGG(cat_n)      WITHIN GROUP (ORDER BY prio),  0)::STRING AS cat_src,
        GET(ARRAY_AGG(fit_n)      WITHIN GROUP (ORDER BY prio),  0)::STRING AS fit_src,
        GET(ARRAY_AGG(collar_n)   WITHIN GROUP (ORDER BY prio),  0)::STRING AS collar_src,
        GET(ARRAY_AGG(print_n)    WITHIN GROUP (ORDER BY prio),  0)::STRING AS print_src,
        GET(ARRAY_AGG(material_n) WITHIN GROUP (ORDER BY prio),  0)::STRING AS material_src,
        GET(ARRAY_AGG(color_n)    WITHIN GROUP (ORDER BY cprio), 0)::STRING AS color_src,
        GET(ARRAY_AGG(wash_shade) WITHIN GROUP (ORDER BY prio),  0)::STRING AS wash_shade_src,
        GET(ARRAY_AGG(wash_treat) WITHIN GROUP (ORDER BY prio),  0)::STRING AS wash_treat_src,
        GET(ARRAY_AGG(cogs_n) WITHIN GROUP (ORDER BY prio), 0)::NUMBER(18,2) AS cogs_src
    FROM stg_n
    WHERE sku_group <> '' AND REGEXP_LIKE(sku_group, '.*[0-9].*')
      AND NOT REGEXP_LIKE(sku_group, '^((MP|FK|4C)-)?4MVK.*')
      AND NOT REGEXP_LIKE(sku_group, '^(TEST|DUMMYSKU|SNITCHTEST|EANTEST|PPBINS).*')
      AND NOT REGEXP_LIKE(sku_group, '^[0-9]{8,}$')
      AND NOT REGEXP_LIKE(sku_group, '^[0-9.]+E[+][0-9]+$')
    GROUP BY sku_group
),
s1 AS (
    SELECT p.*, LOWER(sku_group) AS k, REGEXP_REPLACE(LOWER(sku_group), '^(mp|fk|4c)-', '') AS kb
    FROM picked p
),
s2 AS (
    SELECT s1.*,
        CASE
            WHEN kb LIKE ANY ('4mbg%', 'r4mbg%') THEN 'plus'
            WHEN kb LIKE ANY ('4ml%', '4mtl%') THEN 'luxe'
            WHEN kb LIKE ANY ('sh%', 'sn%', '4mbl%', '4mht%', '4mcp%', '4mbd%', '4msf%') THEN 'long_tail'
            WHEN REGEXP_LIKE(kb, '^4l(rn|pl|tr|ch|je|jk|sw|hd|os|sh|sfs|bl|ca|cd|jo).*') THEN 'luxe'
            WHEN REGEXP_LIKE(kb, '^4b(rn|pl|tr|ch|je|jk|sw|hd|os|sh|sfs|bl|ca|cd|jo).*') THEN 'plus'
            ELSE 'snitch'
        END AS pref_l1,
        CASE
            WHEN k LIKE 'mp-ss%' THEN 'shirts'
            WHEN k LIKE 'mp-sd%' THEN 'jeans'
            WHEN k LIKE 'mp-st%' THEN 'tshirts'
            WHEN k LIKE ANY ('mp-os%', 'mp-cs%', 'mp-qs%') THEN 'shirts'
            WHEN k LIKE 'mp-so%' THEN 'cargo pants'
            WHEN k LIKE ANY ('mp-sr%', 'mp-sc%') THEN 'trousers'
            WHEN k LIKE 'mp-sj%' THEN 'joggers & trackpants'
            WHEN kb LIKE ANY ('4msn%', '4mcr1004%') THEN 'shirts'
            WHEN kb LIKE '4mcsr%' THEN 'trousers'
            WHEN kb LIKE '4mtr0123%' THEN 'cargo pants'
            WHEN kb LIKE ANY ('4mht%', '4mcp%', '4mbd%') THEN 'caps'
            WHEN kb LIKE '4mbgss%' THEN 'shirts'
            WHEN kb LIKE '4mbgsr%' THEN 'trousers'
            WHEN kb LIKE '4mbgsd%' THEN 'jeans'
            WHEN kb LIKE '4mbgst%' THEN 'tshirts'
            WHEN kb LIKE ANY ('4mswhc%', '4mswh%') THEN 'hoodies'
            WHEN kb LIKE '4mswc%' THEN 'sweaters'
            WHEN kb LIKE '4msws%' THEN 'sweatshirts'
            WHEN kb LIKE '4msw%' THEN 'sweaters'
            WHEN kb LIKE ANY ('4mskc%', '4msk%') THEN 'jackets'
            WHEN kb LIKE '4mcrd%' THEN 'jeans'
            WHEN kb LIKE '4mcrt%' THEN 'tshirts'
            WHEN kb LIKE '4mtlx%' THEN 'trousers'
            WHEN kb LIKE '4mlrt%' THEN 'shirts'
            WHEN kb LIKE '4mlxt%' THEN 'tshirts'
            WHEN kb LIKE '4mlxd%' THEN 'jeans'
            WHEN kb LIKE '4mlx%' THEN 'shirts'
            WHEN kb LIKE '4mss%' THEN 'shirts'
            WHEN kb LIKE '4msr%' THEN 'trousers'
            WHEN kb LIKE '4mso%' THEN 'cargo pants'
            WHEN kb LIKE '4msc%' THEN 'trousers'
            WHEN kb LIKE '4msd%' THEN 'jeans'
            WHEN kb LIKE '4msh%' THEN 'shorts'
            WHEN kb LIKE '4msp%' THEN 'pyjamas'
            WHEN kb LIKE ANY ('4msj%', '4mtp%') THEN 'joggers & trackpants'
            WHEN kb LIKE '4mbz%' THEN 'blazers'
            WHEN kb LIKE '4mst%' THEN 'tshirts'
            WHEN kb LIKE '4mos%' THEN 'overshirt'
            WHEN kb LIKE '4mkp%' THEN 'trousers'
            WHEN kb LIKE '4mbl%' THEN 'belts'
            WHEN kb LIKE '4mpl%' THEN 'tshirts'
            WHEN kb LIKE 'sn%' THEN 'sunglasses'
            WHEN kb LIKE 'sh%' THEN 'shoes'
            WHEN kb LIKE '4msfc%' THEN 'accessories'
            WHEN kb LIKE '4msf%' THEN 'perfumes'
            WHEN kb LIKE '4tru%' THEN 'innerwear'
            WHEN kb LIKE '4sho%' THEN 'shoes'
            WHEN REGEXP_LIKE(kb, '^4[lb]?(rn|pl).*') THEN 'tshirts'
            WHEN REGEXP_LIKE(kb, '^4[lb]?(tr|ch).*') THEN 'trousers'
            WHEN REGEXP_LIKE(kb, '^4[lb]?je.*') THEN 'jeans'
            WHEN REGEXP_LIKE(kb, '^4[lb]?jk.*') THEN 'jackets'
            WHEN REGEXP_LIKE(kb, '^4[lb]?swt.*') THEN 'sweatshirts'
            WHEN REGEXP_LIKE(kb, '^4[lb]?sw.*') THEN 'sweaters'
            WHEN REGEXP_LIKE(kb, '^4[lb]?hd.*') THEN 'hoodies'
            WHEN REGEXP_LIKE(kb, '^4[lb]?os.*') THEN 'overshirt'
            WHEN REGEXP_LIKE(kb, '^4[lb]?(shs|sfs).*') THEN 'shirts'
            WHEN REGEXP_LIKE(kb, '^4[lb]?sh.*') THEN 'shorts'
            WHEN REGEXP_LIKE(kb, '^4[lb]?bl.*') THEN 'blazers'
            WHEN REGEXP_LIKE(kb, '^4[lb]?ca.*') THEN 'cargo pants'
            WHEN REGEXP_LIKE(kb, '^4[lb]?cd.*') THEN 'coords'
            WHEN REGEXP_LIKE(kb, '^4[lb]?jo.*') THEN 'joggers & trackpants'
            WHEN kb LIKE '4bx%' THEN 'boxers'
            WHEN kb LIKE '4bg%' THEN 'bags'
            WHEN kb LIKE '4br%' THEN 'innerwear'
            WHEN kb LIKE '4ac%' THEN 'accessories'
            WHEN kb LIKE '4su%' THEN 'sunglasses'
            WHEN kb LIKE '4bt%' THEN 'belts'
            WHEN kb LIKE '4pr%' THEN 'perfumes'
            WHEN kb LIKE '4py%' THEN 'pyjamas'
        END AS pref_cat
    FROM s1
),
s3 AS (
    SELECT s2.*,
        CASE
            WHEN cp IN ('dress', 'dresses') THEN 'dresses'
            WHEN cp LIKE 'jumpsuit%' THEN 'jumpsuits'
            WHEN cp IN ('bag', 'bags', 'carry bag', 'luggage', 'trolley') THEN 'bags'
            WHEN cp IN ('inner wear', 'innerwear') THEN 'innerwear'
            WHEN cp LIKE 'night suit%' THEN 'pyjamas'
            WHEN cp = 'skits' THEN 'skirts'
            WHEN cp = 'coord set' THEN 'coords'
            WHEN cp LIKE 'cargo%' THEN 'cargo pants'
            WHEN cp LIKE 'denim%' OR cp LIKE '%jean%' THEN 'jeans'
            WHEN cp LIKE 'jogger%' OR cp LIKE '%track%' THEN 'joggers & trackpants'
            WHEN cp LIKE 'sweater%' THEN 'sweaters'
            WHEN cp LIKE '%sweat%shirt%' OR cp LIKE 'sweat%' THEN 'sweatshirts'
            WHEN cp LIKE '%over%shirt%' THEN 'overshirt'
            WHEN cp LIKE 'tshirt%' OR cp LIKE '%t%shirt%' THEN 'tshirts'
            WHEN cp LIKE '%shirt%' THEN 'shirts'
            WHEN cp LIKE 'trouser%' OR cp LIKE 'chino%' THEN 'trousers'
            WHEN cp LIKE 'foot%' OR cp LIKE 'sandal%' THEN 'shoes'
            WHEN cp LIKE 'cap%' OR cp LIKE 'hat%' THEN 'caps'
            WHEN cp LIKE 'jacket%' OR cp LIKE 'var%' THEN 'jackets'
            WHEN cp LIKE 'hoodie%' THEN 'hoodies'
            WHEN cp LIKE 'blazer%' THEN 'blazers'
            WHEN cp LIKE 'short%' THEN 'shorts'
            ELSE REPLACE(cp, '-', '')
        END AS cat
    FROM (SELECT s2.*, COALESCE(CASE WHEN REGEXP_LIKE(kb, '^4sh[0-9].*') THEN 'shoes' WHEN kb LIKE '4msnj%' THEN 'jeans' END, cat_src, pref_cat) AS cp FROM s2) s2
),
s4 AS (
    SELECT s3.*,
        CASE WHEN pref_l1 <> 'snitch' THEN pref_l1
             WHEN l1_src IN ('plus', 'luxe', 'long_tail') THEN l1_src
             ELSE 'snitch' END AS l1_pre
    FROM s3
),
s5 AS (
    SELECT
        sku_group,
        CASE WHEN l1_pre = 'plus' THEN 'plus'
             WHEN cat IN ('accessories', 'bags', 'perfumes', 'sunglasses', 'shoes') THEN 'long_tail'
             WHEN cat IN ('jackets', 'blazers', 'shorts', 'sweaters') AND l1_pre = 'luxe' THEN 'snitch'
             ELSE l1_pre END AS l1_category,
        cat AS category,
        fit_src AS fit,
        COALESCE(collar_src,
                 CASE WHEN cat = 'tshirts' THEN CASE WHEN kb LIKE '%rn%' THEN 'Round' WHEN kb LIKE '%pl%' THEN 'Polo' END END) AS collar,
        print_src AS print_design,
        material_src AS material,
        color_src AS color,
        CASE WHEN cat = 'jeans' THEN NULLIF(CONCAT_WS(' - ', wash_shade_src, wash_treat_src), '') END AS wash,
        cogs_src
    FROM s4
),
s6 AS (
    SELECT s5.*,
        AVG(cogs_src) OVER (PARTITION BY l1_category, category) AS avg_cogs_l1_cat,
        AVG(cogs_src) OVER (PARTITION BY l1_category)           AS avg_cogs_l1
    FROM s5
)
SELECT
    UPPER(sku_group)                         AS sku_group,
    l1_category,
    category,
    fit,
    collar,
    print_design,
    material,
    color,
    wash,
    CASE WHEN category = 'shirts' THEN material
         WHEN category = 'tshirts' THEN collar
         WHEN category IN ('jeans', 'trousers') THEN fit END AS meta1,
    CASE WHEN category = 'tshirts' THEN
              CASE WHEN print_design IN ('printed', 'embellished', 'embroidered', 'stripes', 'self design & textured', 'checks') THEN 'fashion'
                   WHEN print_design = 'solid' THEN 'core'
                   ELSE print_design END
         WHEN category = 'shirts' THEN print_design END AS meta2,
    CASE WHEN category IN ('tshirts', 'shirts') THEN fit END AS meta3,
    COALESCE(cogs_src, avg_cogs_l1_cat, avg_cogs_l1) AS cogs
FROM s6
WHERE COALESCE(category, '') NOT IN ('fixed assets', 'marketing', 'audit item', 'it asset', 'subscription charges', 'gift cards', 'fabric');
{% endraw %}{% endset %}
{{ config(
    materialized='table',
    post_hook={
        "sql": post_hook_sql,
        "transaction": true
    }
) }}
            with sample_data as (

                select * from SNITCH_DB.information_schema.databases
            ),
            
            final as (
                select * from sample_data
            )
            select * from final
            