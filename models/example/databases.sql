{% set post_hook_sql %}{% raw %}
CREATE OR REPLACE TABLE snitch_db.maplemonk.metafields_data_cleaned_v1 AS
WITH
image_map AS (
    SELECT UPPER(TRIM(sku_group_raw)) AS sku_group, image_url
    FROM (
        SELECT
            UPPER(TRIM(CASE
                    WHEN UPPER(TRIM(variant.value:sku::STRING)) LIKE '4MTL00%' THEN TRIM(variant.value:sku::STRING)
                    WHEN UPPER(TRIM(variant.value:sku::STRING)) LIKE '4C-%' OR UPPER(TRIM(variant.value:sku::STRING)) LIKE 'MP-%' OR UPPER(TRIM(variant.value:sku::STRING)) LIKE 'FK-%'
                        THEN SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 3)
                    WHEN UPPER(TRIM(variant.value:sku::STRING)) LIKE 'SH%'
                        THEN LEFT(TRIM(variant.value:sku::STRING), LENGTH(TRIM(variant.value:sku::STRING)) - POSITION('-' IN REVERSE(TRIM(variant.value:sku::STRING))))
                    WHEN POSITION('-' IN TRIM(variant.value:sku::STRING)) > 0
                        THEN SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 2)
                    ELSE TRIM(variant.value:sku::STRING)
                END)) AS sku_group_raw,
            image.value:"preview":"image":"url"::STRING AS image_url,
            image.index AS idx
        FROM snitch_db.maplemonk.new_meafields_product_products_graph_ql t,
             LATERAL FLATTEN(input => PARSE_JSON(t.media))    AS image,
             LATERAL FLATTEN(input => PARSE_JSON(t.variants)) AS variant
        WHERE image.value:"mediaContentType"::STRING = 'IMAGE'
    )
    QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(sku_group_raw)) ORDER BY idx) = 1
),

product_metafields AS (
    SELECT
        UPPER(TRIM(CASE
                WHEN UPPER(TRIM(variant.value:sku::STRING)) LIKE '4MTL00%' THEN TRIM(variant.value:sku::STRING)
                WHEN UPPER(TRIM(variant.value:sku::STRING)) LIKE '4C-%' OR UPPER(TRIM(variant.value:sku::STRING)) LIKE 'MP-%' OR UPPER(TRIM(variant.value:sku::STRING)) LIKE 'FK-%'
                    THEN SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 3)
                WHEN UPPER(TRIM(variant.value:sku::STRING)) LIKE 'SH%'
                    THEN LEFT(TRIM(variant.value:sku::STRING), LENGTH(TRIM(variant.value:sku::STRING)) - POSITION('-' IN REVERSE(TRIM(variant.value:sku::STRING))))
                WHEN POSITION('-' IN TRIM(variant.value:sku::STRING)) > 0
                    THEN SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(variant.value:sku::STRING), '-', 2)
                ELSE TRIM(variant.value:sku::STRING)
            END)) AS sku_group,
        MAX(t.producttype) AS category,
        MAX(t.title)       AS title,
        MAX(IFF(REPLACE(m.value:key,'"','') = 'print_design', REPLACE(m.value:value,'"',''), NULL)) AS print_design,
        MAX(IFF(REPLACE(m.value:key,'"','') = 'collar',       REPLACE(m.value:value,'"',''), NULL)) AS collar,
        MAX(IFF(REPLACE(m.value:key,'"','') = 'material',     REPLACE(m.value:value,'"',''), NULL)) AS material,
        MAX(IFF(REPLACE(m.value:key,'"','') = 'sleeves_type', REPLACE(m.value:value,'"',''), NULL)) AS sleeves_type,
        MAX(IFF(REPLACE(m.value:key,'"','') = 'fit',          REPLACE(m.value:value,'"',''), NULL)) AS fit,
        MAX(IFF(REPLACE(m.value:key,'"','') = 'style',        REPLACE(m.value:value,'"',''), NULL)) AS style,
        COALESCE(
            MAX(IFF(UPPER(TRIM(o.value:name::STRING)) IN ('COLOR','COLOUR'),
                    REPLACE(REPLACE(REPLACE(o.value:values,'[',''),']',''),'"',''), NULL)),
            MAX(IFF(TRY_TO_NUMBER(REPLACE(o.value:position,'"','')) = 1
                    AND UPPER(TRIM(o.value:name::STRING)) NOT IN ('SIZE','TITLE','DENOMINATIONS','MATERIAL','0'),
                    REPLACE(REPLACE(REPLACE(o.value:values,'[',''),']',''),'"',''), NULL))
        ) AS color
    FROM snitch_db.maplemonk.new_meafields_product_products_graph_ql AS t,
         LATERAL FLATTEN(input => PARSE_JSON(t.variants))        AS variant,
         LATERAL FLATTEN(input => t.metafields, OUTER => TRUE)   AS m,
         LATERAL FLATTEN(input => t.options,    OUTER => TRUE)   AS o
    GROUP BY 1
),

normalized AS (
    SELECT
        pm.*,
        UPPER(TRIM(REPLACE(REPLACE(SPLIT_PART(pm.print_design, ',', 1), '  ', ' '), '  ', ' '))) AS pd_n,
        UPPER(TRIM(REPLACE(REPLACE(pm.collar,       '  ', ' '), '  ', ' '))) AS collar_n,
        UPPER(TRIM(REPLACE(REPLACE(pm.fit,          '  ', ' '), '  ', ' '))) AS fit_n,
        UPPER(TRIM(REPLACE(REPLACE(pm.material,     '  ', ' '), '  ', ' '))) AS material_n,
        UPPER(TRIM(REPLACE(REPLACE(pm.sleeves_type, '  ', ' '), '  ', ' '))) AS sleeve_n,
        UPPER(TRIM(REPLACE(REPLACE(pm.color,        '  ', ' '), '  ', ' '))) AS color_n
    FROM product_metafields pm
),

enriched AS (
    SELECT
        n.*,
        CASE
            WHEN n.pd_n IN ('CHECKS','CHECKED','GINGHAM','PLAID')                              THEN 'Checks'
            WHEN n.pd_n IN ('COLOURBLOCKED','COLORBLOCKED')                                    THEN 'Colourblocked'
            WHEN n.pd_n IN ('EMBROIDERED','EMBELLISHED','EMBROIDERY','SELF-EMBROIDERED')       THEN 'Embroidered'
            WHEN n.pd_n IN ('GRAPHIC PRINT','GRAPHIC PRINTED')
                THEN IFF(UPPER(TRIM(n.category)) = 'T-SHIRTS', 'Graphic Print', 'Printed')
            WHEN n.pd_n IN ('JACQUARD')                                                        THEN 'Jacquard'
            WHEN n.pd_n IN ('OMBRE')                                                           THEN 'Ombre'
            WHEN n.pd_n IN ('POLKA DOT','POLKA DOTS')                                          THEN 'Polka Dots'
            WHEN n.pd_n IN ('POPLIN')                                                          THEN 'Poplin'
            WHEN n.pd_n IN ('STRIPES','STRIPE')                                                THEN 'Stripes'
            WHEN n.pd_n IN ('TEXTURED','SELF-DESIGN','SELF DESIGN','SEFL-DESIGN','SELF-DEIGN','KNITTED') THEN 'Textured'
            WHEN n.pd_n IN ('TIE & DYE','TYE & DYE')                                           THEN 'Tie & Dye'
            WHEN n.pd_n IN ('PLAIN','SOLID')                                                   THEN 'Solid'
            WHEN n.pd_n IN ('DISTRESSED','COLLEGE WEAR','CASUAL WEAR')                         THEN 'Others'
            WHEN n.pd_n IN ('PRINTED','ABSTRACT','FLORAL','GEOMETRIC','ANIMAL PRINT','CAMOUFLAGE',
                            'APPLIQUE','ACID WASHED','MARBLE')                                 THEN 'Printed'
            ELSE 'Others'
        END AS design_first_bucket
    FROM normalized n
),

master_metafields AS (
    SELECT
        UPPER(TRIM(e.sku_group))  AS sku_group,
        UPPER(TRIM(e.title))      AS product_name,
        UPPER(TRIM(e.category))   AS category,
        CASE
            WHEN UPPER(e.style) LIKE '%BISMIL%'     THEN 'Bismil'
            WHEN UPPER(e.style) LIKE '%CATCH%'      THEN 'Catch Me If You Can'
            WHEN UPPER(e.style) LIKE '%CORE%'       THEN 'Core Lab'
            WHEN UPPER(e.style) LIKE '%GRIND%'      THEN 'Grind'
            WHEN UPPER(e.style) LIKE '%HEARTS%'     THEN 'King of Hearts'
            WHEN UPPER(e.style) LIKE '%CHECKOUT%'   THEN 'Late Checkout'
            WHEN UPPER(e.style) LIKE '%LEGACY%'     THEN 'Legacy'
            WHEN UPPER(e.style) LIKE '%YACHT%'      THEN 'Yacht Club'
            WHEN UPPER(e.style) LIKE '%MEDITER%'    THEN 'Mediterranean Mosaic'
            WHEN UPPER(e.style) LIKE '%STREET%'     THEN 'Street FC'
            WHEN UPPER(e.style) LIKE '%RECEIPTS%'   THEN 'Receipts'
            WHEN UPPER(e.style) LIKE '%REVOLUTION%' THEN 'Revolution'
            WHEN UPPER(e.style) LIKE '%ROOTED%'     THEN 'Rooted In Nature'
            WHEN UPPER(e.style) LIKE '%SIRAJ%'      THEN 'Siraj'
            WHEN UPPER(e.style) LIKE '%TECHNICAL%'  THEN 'Technical'
            WHEN UPPER(e.style) LIKE '%STITCHLESS%' THEN 'Stitchless'
            WHEN UPPER(e.style) LIKE '%STARS%'      THEN 'Stars Within'
            WHEN UPPER(e.style) LIKE '%GRASS%'      THEN 'Touch Grass Club'
            WHEN UPPER(e.style) LIKE '%UTOPIA%'     THEN 'Utopia'
            WHEN UPPER(e.style) LIKE '%VELVET%'     THEN 'Velvet'
            ELSE gc.collection
        END AS collection,

        CASE
            WHEN UPPER(TRIM(e.category)) NOT IN ('CO-ORDS','HOODIES','INNER WEAR','JACKETS','OVERSHIRT','PYJAMAS','SHIRTS','SWEATERS','SWEATSHIRTS','T-SHIRTS') THEN 'No_Design'
            WHEN e.print_design IS NULL OR TRIM(e.print_design) = '' THEN 'No_Design'
            WHEN e.design_first_bucket = 'Printed' AND UPPER(e.print_design) LIKE '%POLKA DOT%' THEN 'Polka Dots'
            WHEN e.design_first_bucket = 'Printed' AND UPPER(TRIM(e.category)) = 'T-SHIRTS' AND UPPER(e.print_design) LIKE '%GRAPHIC PRINT%' THEN 'Graphic Print'
            ELSE e.design_first_bucket
        END AS designs,

        CASE
            WHEN UPPER(TRIM(e.category)) = 'BLAZERS' THEN 'Blazers'
            WHEN e.collar_n = 'CREW'  AND UPPER(TRIM(e.category)) IN ('JOGGERS & TRACKPANTS','SHORTS') THEN 'No_Collar'
            WHEN e.collar_n = 'NOTCH' AND UPPER(TRIM(e.category)) = 'JACKETS' THEN 'Others'
            WHEN e.collar IS NULL OR TRIM(e.collar) = '' THEN 'No_Collar'
            WHEN e.collar_n IN ('BUTTON DOWN','BUTTON-DOWN','CLASSIC','CUTAWAY','NOTCH','SPREAD') THEN 'Classic'
            WHEN e.collar_n IN ('CHINESE','MANDARIN')                        THEN 'Mandarin'
            WHEN e.collar_n IN ('CREW','ROUND')                              THEN 'Round'
            WHEN e.collar_n IN ('CUBAN')                                     THEN 'Cuban'
            WHEN e.collar_n IN ('HALF ZIP','ZIP')                            THEN 'Zip'
            WHEN e.collar_n IN ('HIGH NECK','MOCK','MOCK NECK','TURTLENECK') THEN 'High Neck'
            WHEN e.collar_n IN ('HOODED')                                    THEN 'Hooded'
            WHEN e.collar_n IN ('LAPEL')                                     THEN 'Blazers'
            WHEN e.collar_n IN ('POLO')                                      THEN 'Polo'
            WHEN e.collar_n IN ('V NECK','V-NECK')                           THEN 'V_Neck'
            WHEN e.collar_n IN ('BASEBALL','CUT AND SEW','SHAWL')            THEN 'Others'
            ELSE e.collar
        END AS collar_new,

        CASE
            WHEN UPPER(TRIM(e.category)) = 'CARGO PANTS' AND e.fit_n IN ('COMFORT FIT','LOOSE FIT') THEN 'Relaxed Fit'
            WHEN UPPER(TRIM(e.category)) = 'JACKETS'     AND e.fit_n = 'LOOSE FIT'                  THEN 'Oversized Fit'
            WHEN UPPER(TRIM(e.category)) IN ('CO-ORDS','T-SHIRTS') AND e.fit_n = 'RELAXED FIT'      THEN 'Oversized Fit'
            WHEN e.fit IS NULL OR TRIM(e.fit) = '' THEN 'No Fit'
            WHEN e.fit_n IN ('BOX FIT','CROPPED OVERSIZED FIT','OVERSHIRT FIT','OVERSIZED FIT') THEN 'Oversized Fit'
            WHEN e.fit_n IN ('CUSTOM REGULAR FIT','REGULAR FIT','REGULAR KURTA FIT')            THEN 'Regular Fit'
            WHEN e.fit_n IN ('CUSTOM RELAXED FIT','RELAXED FIT')                                THEN 'Relaxed Fit'
            WHEN e.fit_n IN ('CUSTOM SLIM FIT','SLIM FIT')                                      THEN 'Slim Fit'
            WHEN e.fit_n IN ('CUSTOM STRAIGHT FIT','STRAIGHT FIT')                              THEN 'Straight Fit'
            WHEN e.fit_n IN ('WIDE FIT','WIDE LEG')                                             THEN 'Wide Fit'
            ELSE e.fit_n
        END AS fit,

        CASE
            WHEN UPPER(TRIM(e.category)) NOT IN ('BLAZERS','BOXERS','CARGO PANTS','CHINOS','HOODIES','JACKETS','JEANS','JOGGERS & TRACKPANTS','OVERSHIRT','PYJAMAS','SHIRTS','SHORTS','SWEATERS','SWEATSHIRTS','T-SHIRTS','TROUSERS') THEN 'No_Material'
            WHEN UPPER(e.title) LIKE '%LINEN%' THEN 'Linen'
            WHEN e.material IS NULL OR TRIM(e.material) = '' THEN 'No_Material'
            WHEN e.material_n IN ('ACRYLIC','ACRYLIC BLEND')                                        THEN 'Acrylic'
            WHEN e.material_n IN ('COTTON','COTTON BELND','COTTON BLEND','MELANGE','SUPIMA COTTON') THEN 'Cotton'
            WHEN e.material_n IN ('COTTON POLY BLEND','POLY BLEND','POLYESTER','POLYESTER BLEND')   THEN 'Polyester'
            WHEN e.material_n IN ('LINEN','LINEN BLEND')                                            THEN 'Linen'
            WHEN e.material_n IN ('LYOCELL','LYOCELL BLEND')                                        THEN 'Lyocell'
            WHEN e.material_n IN ('MARINO BLEND')                                                   THEN 'Marino'
            WHEN e.material_n IN ('MODAL')                                                          THEN 'Modal'
            WHEN e.material_n IN ('NYLON','NYLON BLEND')                                            THEN 'Nylon'
            WHEN e.material_n IN ('RAYON','RAYON BLEND')                                            THEN 'Rayon'
            WHEN e.material_n IN ('SATIN','SATIN BLEND')                                            THEN 'Satin'
            WHEN e.material_n IN ('TENCEL','TENCEL BLEND','TENCIL')                                 THEN 'Tencel'
            WHEN e.material_n IN ('TERRY','TERRY BLEND')                                            THEN 'Terry'
            WHEN e.material_n IN ('VISCOSE','VISCOSE BLEND')                                        THEN 'Viscose'
            ELSE e.material
        END AS material,

        CASE
            WHEN e.sleeves_type IS NULL OR TRIM(e.sleeves_type) = '' THEN 'No_Sleeve'
            WHEN e.sleeve_n IN ('ELBOW SLEEVE','HALF SLEEVE')          THEN 'Half Sleeve'
            WHEN e.sleeve_n IN ('FULL SLEEVE','THREE-QUARTER SLEEVES') THEN 'Full Sleeve'
            WHEN e.sleeve_n IN ('SLEEVELESS')                          THEN 'Sleeveless'
            ELSE e.sleeves_type
        END AS sleeve_length,

        CASE
            WHEN e.color_n IN ('BEIGE','CREAM','CREAM BEIGE','LIGHT BEIGE') THEN 'Beige'
            WHEN e.color_n IN ('BLACK') THEN 'Black'
            WHEN e.color_n IN ('BLUE','BLUE GREY','DARK BLUE','DARK TEAL','INDIGO','LIGHT BLUE','NAVY','NAVY BLUE','SKY BLUE','TEAL','TEAL BLUE','TURQUOISE') THEN 'Blue'
            WHEN e.color_n IN ('BROWN','DARK BROWN','HAZELNUT','LIGHT BROWN','SAND','STONE','TAN','TAUPE') THEN 'Brown'
            WHEN e.color_n IN ('GOLD') THEN 'Gold'
            WHEN e.color_n IN ('DARK GREEN','GREEN','LIGHT GREEN','LIME GREEN','MINT','MINT GREEN','SAGE','SAGE GREEN') THEN 'Green'
            WHEN e.color_n IN ('ASH GREY','CHARCOAL GREY','DARK GREY','GRAY','GREY','GREYISH BLUE','LIGHT GREY','OLIVE GREY') THEN 'Grey'
            WHEN e.color_n IN ('IVORY') THEN 'Ivory'
            WHEN e.color_n IN ('KHAKI') THEN 'Khaki'
            WHEN e.color_n IN ('LAVENDER','LAVENDER,DEFAULT TITLE','LILAC','MAUV','MAUVE') THEN 'Lavender'
            WHEN e.color_n IN ('BURGUNDY','MAGENTA','MAROON') THEN 'Maroon'
            WHEN e.color_n IN ('MULTI','MULTICOLOR','MULTICOLOUR') THEN 'Multi'
            WHEN e.color_n IN ('OFF WHITE','OFF-WHITE') THEN 'Off-White'
            WHEN e.color_n IN ('OLIVE','OLIVE GREEN') THEN 'Olive'
            WHEN e.color_n IN ('ORANGE','RUST ORANGE') THEN 'Orange'
            WHEN e.color_n IN ('BAKED CLAY','CHARCOAL','STAINLESS STEEL') THEN 'Others'
            WHEN e.color_n IN ('LIGHT PINK','PEACH','PINK') THEN 'Pink'
            WHEN e.color_n IN ('PURPLE','VIOLET','WINE') THEN 'Purple'
            WHEN e.color_n IN ('RED','RED AND BLACK','RUST') THEN 'Red'
            WHEN e.color_n IN ('SILVER') THEN 'Silver'
            WHEN e.color_n IN ('NUDE','WHITE') THEN 'White'
            WHEN e.color_n IN ('MUSTARD','YELLOW') THEN 'Yellow'
            ELSE 'No_Colour'
        END AS colour

    FROM enriched e
    LEFT JOIN snitch_db.maplemonk.offline_git_collection gc
        ON UPPER(TRIM(e.sku_group)) = UPPER(TRIM(gc.sku_group))
    QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(e.sku_group)) ORDER BY gc.collection NULLS LAST) = 1
),

master_sku_mrp AS (
    SELECT
        UPPER(TRIM(CASE
                WHEN UPPER(TRIM(SKU::STRING)) LIKE '4MTL00%' THEN TRIM(SKU::STRING)
                WHEN UPPER(TRIM(SKU::STRING)) LIKE '4C-%' OR UPPER(TRIM(SKU::STRING)) LIKE 'MP-%' OR UPPER(TRIM(SKU::STRING)) LIKE 'FK-%'
                    THEN SPLIT_PART(TRIM(SKU::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(SKU::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(SKU::STRING), '-', 3)
                WHEN UPPER(TRIM(SKU::STRING)) LIKE 'SH%'
                    THEN LEFT(TRIM(SKU::STRING), LENGTH(TRIM(SKU::STRING)) - POSITION('-' IN REVERSE(TRIM(SKU::STRING))))
                WHEN POSITION('-' IN TRIM(SKU::STRING)) > 0
                    THEN SPLIT_PART(TRIM(SKU::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(SKU::STRING), '-', 2)
                ELSE TRIM(SKU::STRING)
            END)) AS sku_group,
        MAX(mrp) AS mrp,
        MAX(COST_PRICE) AS cogs
    FROM snitch_db.maplemonk.UC_FINAL_ITEM_MASTER
    GROUP BY 1
),

master_ageing AS (
    SELECT UPPER(sku_group) AS sku_group, MAX(weighted_ageing_days) AS ageing
    FROM snitch_db.maplemonk.fifo_ageing_v1
    GROUP BY 1
),

live_date_pre AS (
    SELECT
        UPPER(TRIM(CASE
                WHEN UPPER(TRIM(value:sku::STRING)) LIKE '4MTL00%' THEN TRIM(value:sku::STRING)
                WHEN UPPER(TRIM(value:sku::STRING)) LIKE '4C-%' OR UPPER(TRIM(value:sku::STRING)) LIKE 'MP-%' OR UPPER(TRIM(value:sku::STRING)) LIKE 'FK-%'
                    THEN SPLIT_PART(TRIM(value:sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(value:sku::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(value:sku::STRING), '-', 3)
                WHEN UPPER(TRIM(value:sku::STRING)) LIKE 'SH%'
                    THEN LEFT(TRIM(value:sku::STRING), LENGTH(TRIM(value:sku::STRING)) - POSITION('-' IN REVERSE(TRIM(value:sku::STRING))))
                WHEN POSITION('-' IN TRIM(value:sku::STRING)) > 0
                    THEN SPLIT_PART(TRIM(value:sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(value:sku::STRING), '-', 2)
                ELSE TRIM(value:sku::STRING)
            END)) AS sku_group,
        MIN(PUBLISHEDAT::DATE) AS live_date,
        LOWER(status) AS status
    FROM snitch_db.maplemonk.new_meafields_product_products_graph_ql,
         LATERAL FLATTEN(input => PARSE_JSON(variants)) AS value
    GROUP BY 1, 3
),

sku_count AS (
    SELECT sku_group, COUNT(*) AS status_count
    FROM live_date_pre
    GROUP BY 1
),

live_date_main AS (
    SELECT
        UPPER(TRIM(a.sku_group)) AS sku_group,
        a.status,
        a.live_date,
        ROW_NUMBER() OVER (PARTITION BY a.sku_group ORDER BY a.live_date DESC) AS rn,
        b.status_count
    FROM live_date_pre a
    LEFT JOIN sku_count b ON a.sku_group = b.sku_group
),

final_live_date_pre AS (
    SELECT sku_group, status, live_date AS final_live_date
    FROM live_date_main
    WHERE (status_count > 1 AND rn = 2) OR (status_count = 1 AND rn = 1)
),

first_sales AS (
    SELECT
        UPPER(TRIM(CASE
                WHEN UPPER(TRIM(sku::STRING)) LIKE '4MTL00%' THEN TRIM(sku::STRING)
                WHEN UPPER(TRIM(sku::STRING)) LIKE '4C-%' OR UPPER(TRIM(sku::STRING)) LIKE 'MP-%' OR UPPER(TRIM(sku::STRING)) LIKE 'FK-%'
                    THEN SPLIT_PART(TRIM(sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 3)
                WHEN UPPER(TRIM(sku::STRING)) LIKE 'SH%'
                    THEN LEFT(TRIM(sku::STRING), LENGTH(TRIM(sku::STRING)) - POSITION('-' IN REVERSE(TRIM(sku::STRING))))
                WHEN POSITION('-' IN TRIM(sku::STRING)) > 0
                    THEN SPLIT_PART(TRIM(sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 2)
                ELSE TRIM(sku::STRING)
            END)) AS sku_group,
        MIN(order_timestamp::DATE) AS first_order_date
    FROM snitch_db.maplemonk.fact_items_snitch
    GROUP BY 1
),

final_live_date AS (
    SELECT
        a.sku_group,
        a.status,
        CASE WHEN b.first_order_date IS NULL THEN a.final_live_date
             WHEN a.final_live_date  IS NULL THEN b.first_order_date
             ELSE LEAST(a.final_live_date, b.first_order_date) END AS final_live_date,
        DATEDIFF(DAY,
            CASE WHEN b.first_order_date IS NULL THEN a.final_live_date
                 WHEN a.final_live_date  IS NULL THEN b.first_order_date
                 ELSE LEAST(a.final_live_date, b.first_order_date) END,
            CURRENT_DATE) AS days_since_live
    FROM final_live_date_pre a
    LEFT JOIN first_sales b ON a.sku_group = b.sku_group
),

discount_sheet AS (
    SELECT
        UPPER(TRIM("SKU Group")) AS sku_group,
        UPPER(TRIM(category))    AS sheet_category
    FROM snitch_db.maplemonk.final_discount_skus_sheet1
    WHERE "SKU Group" IS NOT NULL
      AND category IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY UPPER(TRIM("SKU Group"))
        ORDER BY CASE UPPER(TRIM(category))
                    WHEN 'COLLECTION'  THEN 1
                    WHEN 'ONLINE_NOOS' THEN 2
                    WHEN 'BDAY_SALE'   THEN 3
                    WHEN 'EOSS'        THEN 4
                    ELSE 5
                 END,
                 UPPER(TRIM(category))
    ) = 1
),

sku_static AS (
    SELECT
        u.sku_group,
        m.product_name,
        CASE
            WHEN UPPER(TRIM(u.sku_group)) LIKE '4MSFR%' THEN 'PERFUMES'
            WHEN UPPER(TRIM(u.sku_group)) LIKE 'SN%'    THEN 'SUNGLASSES'
            ELSE m.category
        END AS category,
        m.collection,
        m.designs,
        m.collar_new,
        m.fit, m.material, m.sleeve_length, m.colour,
        CASE
            WHEN UPPER(m.category) IN ('BAGS','BELTS','ACCESSORIES','PERFUMES','SHOES','SUNGLASSES','LUGGAGE') OR UPPER(u.sku_group) LIKE '4MSFR%' OR UPPER(u.sku_group) LIKE 'SN%' OR UPPER(u.sku_group) LIKE 'BP%' OR UPPER(u.sku_group) LIKE 'SH0%' OR UPPER(u.sku_group) LIKE '4MCP%' THEN 'Long_Tail'
            WHEN u.sku_group LIKE '4MLX%' OR u.sku_group LIKE '4LRN%' OR u.sku_group LIKE '4LPL%'
              OR u.sku_group LIKE '4LTR%' OR u.sku_group LIKE '4LCH%' OR u.sku_group LIKE '4LJE%'
              OR u.sku_group LIKE '4LJK%' OR u.sku_group LIKE '4LSW%' OR u.sku_group LIKE '4LHD%'
              OR u.sku_group LIKE '4LOS%' OR u.sku_group LIKE '4LSHS%' OR u.sku_group LIKE '4LSFS%'
              OR u.sku_group LIKE '4LSH%' OR u.sku_group LIKE '4LBL%' OR u.sku_group LIKE '4LCA%'
              OR u.sku_group LIKE '4LSWT%' OR u.sku_group LIKE '4LCD%' OR u.sku_group LIKE '4LJO%'
                THEN 'Luxe'
            WHEN u.sku_group LIKE '4MBG%' OR u.sku_group LIKE '%4BJ002%' OR u.sku_group LIKE '4BRN%'
              OR u.sku_group LIKE '4BPL%' OR u.sku_group LIKE '4BTR%' OR u.sku_group LIKE '4BCH%'
              OR u.sku_group LIKE '4BJE%' OR u.sku_group LIKE '4BJK%' OR u.sku_group LIKE '4BSW%'
              OR u.sku_group LIKE '4BHD%' OR u.sku_group LIKE '4BOS%' OR u.sku_group LIKE '4BSHS%'
              OR u.sku_group LIKE '4BSFS%' OR u.sku_group LIKE '4BSH%' OR u.sku_group LIKE '4BBL%'
              OR u.sku_group LIKE '4BCA%' OR u.sku_group LIKE '4BSWT%' OR u.sku_group LIKE '4BCD%'
              OR u.sku_group LIKE '4BJO%'
                THEN 'Plus'
            WHEN u.sku_group LIKE 'MP%' OR u.sku_group LIKE 'FK%' THEN 'MP'
            ELSE 'Snitch'
        END AS style,
        CASE
            WHEN ds.sheet_category = 'COLLECTION'  THEN 'Collection'
            WHEN ds.sheet_category = 'ONLINE_NOOS' THEN 'Online_NOOS'
            WHEN ds.sheet_category = 'BDAY_SALE'   THEN 'BDay_Sale'
            WHEN ds.sheet_category = 'EOSS'        THEN 'EOSS'
            WHEN ds.sheet_category IS NOT NULL     THEN ds.sheet_category
            ELSE 'Fresh'
        END AS allocation_status,
        CASE WHEN u.sku_group = '4MSNJ0054-01'
             THEN 'https://cdn.shopify.com/s/files/1/0420/7073/7058/products/01_6fce8444-9c53-44c6-b340-fb9abf2e0ccb.jpg?v=1660722754'
             ELSE pi.image_url END AS image_link,
        sm.mrp, sm.cogs,
        ag.ageing AS ageing,
        fld.final_live_date,
        fld.days_since_live
    FROM (
        SELECT DISTINCT
            UPPER(TRIM(CASE
                    WHEN UPPER(TRIM(SKU)) LIKE '4MTL00%' THEN TRIM(SKU)
                    WHEN UPPER(TRIM(SKU)) LIKE '4C-%' OR UPPER(TRIM(SKU)) LIKE 'MP-%' OR UPPER(TRIM(SKU)) LIKE 'FK-%'
                        THEN SPLIT_PART(TRIM(SKU), '-', 1) || '-' || SPLIT_PART(TRIM(SKU), '-', 2) || '-' || SPLIT_PART(TRIM(SKU), '-', 3)
                    WHEN UPPER(TRIM(SKU)) LIKE 'SH%'
                        THEN LEFT(TRIM(SKU), LENGTH(TRIM(SKU)) - POSITION('-' IN REVERSE(TRIM(SKU))))
                    WHEN POSITION('-' IN TRIM(SKU)) > 0
                        THEN SPLIT_PART(TRIM(SKU), '-', 1) || '-' || SPLIT_PART(TRIM(SKU), '-', 2)
                    ELSE TRIM(SKU)
                END)) AS sku_group
        FROM SNITCH_DB.MAPLEMONK.UC_FINAL_ITEM_MASTER
        WHERE SKU IS NOT NULL
    ) u
    LEFT JOIN master_metafields m ON m.sku_group  = u.sku_group
    LEFT JOIN image_map pi        ON pi.sku_group = u.sku_group
    LEFT JOIN master_sku_mrp sm   ON sm.sku_group = u.sku_group
    LEFT JOIN master_ageing ag    ON ag.sku_group = u.sku_group
    LEFT JOIN final_live_date fld ON fld.sku_group = u.sku_group
    LEFT JOIN discount_sheet ds   ON ds.sku_group = u.sku_group
)
SELECT
    UPPER(sku_group)         AS sku_group,
    UPPER(product_name)      AS product_name,
    UPPER(category)          AS category,
    UPPER(collection)        AS collection,
    UPPER(designs)           AS designs,
    UPPER(collar_new)        AS collar_new,
    UPPER(fit)               AS fit,
    UPPER(material)          AS material,
    UPPER(sleeve_length)     AS sleeve_length,
    UPPER(colour)            AS colour,
    UPPER(style)             AS style,
    CASE
        WHEN UPPER(category) IN ('JACKETS','SWEATERS','SWEATSHIRTS','HOODIES') THEN 'WINTERWEAR'
        ELSE UPPER(style)
    END                      AS l1,
    CASE
        WHEN UPPER(style) = 'LONG_TAIL' THEN 'LONG_TAIL'
        WHEN UPPER(category) IN ('SHIRTS','T-SHIRTS','JACKETS','SWEATERS','SWEATSHIRTS','HOODIES','BLAZERS','OVERSHIRT') THEN 'TOPWEAR'
        WHEN UPPER(category) IN ('JEANS','TROUSERS','CHINOS','CARGO PANTS','SHORTS','JOGGERS & TRACKPANTS') THEN 'BOTTOM'
        ELSE 'OTHER'
    END                      AS grp,
    UPPER(allocation_status) AS allocation_status,
    image_link,
    mrp, cogs, ageing,
    final_live_date,
    days_since_live
FROM sku_static
WHERE sku_group NOT LIKE 'DUMMY%'
AND sku_group NOT LIKE 'NT%'
AND sku_group NOT LIKE 'PJ%'
AND sku_group NOT LIKE 'PSTB%'
AND sku_group NOT LIKE '%WBC%'
AND sku_group NOT LIKE 'RM%'
AND sku_group NOT LIKE 'TEST%'
AND sku_group NOT LIKE '%UNIFORM%'
AND sku_group NOT LIKE '8%'
AND sku_group NOT LIKE 'INK%'
AND sku_group NOT LIKE 'KIT%'
AND sku_group NOT LIKE 'MXP%'
AND sku_group NOT LIKE 'MPB%'
AND sku_group NOT LIKE 'N0%'
AND sku_group NOT LIKE 'CB%'
AND sku_group NOT LIKE 'CARGO%'
AND sku_group NOT LIKE 'CHINOS%'
AND sku_group NOT LIKE 'DENIM%'
AND sku_group NOT LIKE 'GIFT%'
AND sku_group NOT LIKE 'GV%'
AND sku_group NOT LIKE '%INK%'
AND sku_group NOT LIKE '%HANGERS%'
AND sku_group NOT LIKE '%STICKER%'
AND sku_group NOT LIKE '%BOXERS%'
AND sku_group NOT LIKE '%XYZ%'
QUALIFY ROW_NUMBER() OVER (PARTITION BY sku_group ORDER BY final_live_date) = 1;

CREATE OR REPLACE TABLE snitch_db.maplemonk.t_q1_pivot AS
WITH
wh_raw AS (
    SELECT
        CASE WHEN facility = 'SAPL-NORTH-TAURU' THEN 'North' ELSE 'South' END AS region,
        UPPER(TRIM("Item SkuCode"))            AS sku,
        SUM(COALESCE(inventory, 0))            AS inventory,
        SUM(COALESCE("Bad Inventory", 0))        AS bad,
        SUM(COALESCE("Inventory Blocked", 0))    AS blocked,
        SUM(COALESCE("Putaway Pending", 0))      AS putaway,
        SUM(COALESCE("Putback Pending", 0))      AS putback,
        SUM(COALESCE("Inventory Not Synced", 0)) AS not_synced,
        SUM(COALESCE("Not Found", 0))            AS not_found
    FROM snitch_db.maplemonk.unicommerce_live_inventory
    WHERE facility IN ('SAPL-NORTH-TAURU', 'SAPL-WH1', 'SAPL-WH2', 'SAPL_EMIZA')
      AND NOT (UPPER(TRIM("Item SkuCode")) LIKE 'NT%' OR UPPER(TRIM("Item SkuCode")) LIKE 'CB%' OR UPPER(TRIM("Item SkuCode")) LIKE 'NSB%'
              OR UPPER(TRIM("Item SkuCode")) LIKE '%HANGER%'
              OR REGEXP_LIKE(UPPER(TRIM("Item SkuCode")), '^(N|PJ)[0-9]+$')
              OR REGEXP_LIKE(UPPER(TRIM("Item SkuCode")), '^[0-9.E+]+$'))
    GROUP BY 1, 2
),
wh_sku AS (
    SELECT
        region,
        UPPER(TRIM(CASE
            WHEN UPPER(TRIM(sku)) LIKE '4MTL00%' THEN TRIM(sku)
            WHEN UPPER(TRIM(sku)) LIKE '4C-%' OR UPPER(TRIM(sku)) LIKE 'MP-%' OR UPPER(TRIM(sku)) LIKE 'FK-%'
                THEN SPLIT_PART(TRIM(sku), '-', 1) || '-' || SPLIT_PART(TRIM(sku), '-', 2) || '-' || SPLIT_PART(TRIM(sku), '-', 3)
            WHEN UPPER(TRIM(sku)) LIKE 'SH%'
                THEN LEFT(TRIM(sku), LENGTH(TRIM(sku)) - POSITION('-' IN REVERSE(TRIM(sku))))
            WHEN POSITION('-' IN TRIM(sku)) > 0
                THEN SPLIT_PART(TRIM(sku), '-', 1) || '-' || SPLIT_PART(TRIM(sku), '-', 2)
            ELSE TRIM(sku)
        END)) AS sku_group,
        UPPER(TRIM(SPLIT_PART(sku, '-', -1)))  AS size,
        SUM(inventory)                         AS inventory,
        SUM(bad + blocked + putaway + putback + not_synced + not_found) AS unsellable
    FROM wh_raw
    WHERE sku NOT LIKE 'PP%'
    GROUP BY 1, 2, 3
),
wh_sellable AS (
    SELECT region, sku_group, size,
           CASE
               WHEN size IN ('XS') OR (sku_group NOT LIKE 'SH%' AND size IN ('28')) OR (sku_group LIKE 'SH%' AND size IN ('40')) THEN 'XS'
               WHEN size IN ('S') OR (sku_group NOT LIKE 'SH%' AND size IN ('30')) OR (sku_group LIKE 'SH%' AND size IN ('41')) THEN 'S'
               WHEN size IN ('M') OR (sku_group NOT LIKE 'SH%' AND size IN ('32')) OR (sku_group LIKE 'SH%' AND size IN ('42')) THEN 'M'
               WHEN size IN ('L') OR (sku_group NOT LIKE 'SH%' AND size IN ('34')) OR (sku_group LIKE 'SH%' AND size IN ('43')) THEN 'L'
               WHEN size IN ('XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('36')) OR (sku_group LIKE 'SH%' AND size IN ('44')) THEN 'XL'
               WHEN (sku_group NOT LIKE 'SH%' AND size IN ('XXL', '2XL', '38')) OR (sku_group LIKE 'SH%' AND size IN ('45')) THEN 'XXL'
               WHEN size IN ('3XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('40')) OR (sku_group LIKE 'SH%' AND size IN ('46')) THEN '3XL'
               WHEN size IN ('4XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('42')) OR (sku_group LIKE 'SH%' AND size IN ('47')) THEN '4XL'
               WHEN size IN ('5XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('44')) OR (sku_group LIKE 'SH%' AND size IN ('48')) THEN '5XL'
               WHEN size IN ('6XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('46')) THEN '6XL'
               WHEN size IN ('7XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('48')) THEN '7XL'
               WHEN size IN ('8XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('50')) THEN '8XL'
           END AS slot,
           GREATEST(inventory, 0) AS units,
           unsellable
    FROM wh_sku
    WHERE sku_group NOT IN ('TEST_SNITCH', 'GIFT')
),
wh_zone AS (
    SELECT
        region,
        sku_group,
        SUM(units) AS wh_inventory,
        SUM(IFF(slot = 'XS', units, 0)) AS wh_xs,
        SUM(IFF(slot = 'S', units, 0)) AS wh_s,
        SUM(IFF(slot = 'M', units, 0)) AS wh_m,
        SUM(IFF(slot = 'L', units, 0)) AS wh_l,
        SUM(IFF(slot = 'XL', units, 0)) AS wh_xl,
        SUM(IFF(slot = 'XXL', units, 0)) AS wh_xxl,
        SUM(IFF(slot = '3XL', units, 0)) AS wh_3xl,
        SUM(IFF(slot = '4XL', units, 0)) AS wh_4xl,
        SUM(IFF(slot = '5XL', units, 0)) AS wh_5xl,
        SUM(IFF(slot = '6XL', units, 0)) AS wh_6xl,
        SUM(IFF(slot = '7XL', units, 0)) AS wh_7xl,
        SUM(IFF(slot = '8XL', units, 0)) AS wh_8xl
    FROM wh_sellable
    GROUP BY 1, 2
),
wh_unsell AS (
    SELECT
        sku_group,
        SUM(unsellable) AS unsell_total,
        SUM(IFF(slot = 'XS', unsellable, 0)) AS un_xs,
        SUM(IFF(slot = 'S', unsellable, 0)) AS un_s,
        SUM(IFF(slot = 'M', unsellable, 0)) AS un_m,
        SUM(IFF(slot = 'L', unsellable, 0)) AS un_l,
        SUM(IFF(slot = 'XL', unsellable, 0)) AS un_xl,
        SUM(IFF(slot = 'XXL', unsellable, 0)) AS un_xxl,
        SUM(IFF(slot = '3XL', unsellable, 0)) AS un_3xl,
        SUM(IFF(slot = '4XL', unsellable, 0)) AS un_4xl,
        SUM(IFF(slot = '5XL', unsellable, 0)) AS un_5xl,
        SUM(IFF(slot = '6XL', unsellable, 0)) AS un_6xl,
        SUM(IFF(slot = '7XL', unsellable, 0)) AS un_7xl,
        SUM(IFF(slot = '8XL', unsellable, 0)) AS un_8xl
    FROM wh_sellable
    GROUP BY 1
),
offline_zone AS (
    SELECT
        s.zone                                                 AS region,
        UPPER(o.sku_group)                                     AS sku_group,
        SUM(o.inventory + o.jit_qty)                           AS offline_inventory,
        COUNT(DISTINCT CASE WHEN (o.inventory + o.jit_qty) > 0 THEN o.branch_code END) AS store_count,
        COUNT(DISTINCT o.branch_code)                          AS historical_store_count,
        SUM(o.xs_units  + o.jit_xs_units)                      AS offline_xs,
        SUM(o.s_units   + o.jit_s_units)                       AS offline_s,
        SUM(o.m_units   + o.jit_m_units)                       AS offline_m,
        SUM(o.l_units   + o.jit_l_units)                       AS offline_l,
        SUM(o.xl_units  + o.jit_xl_units)                      AS offline_xl,
        SUM(o.xxl_units + o.jit_2xl_units)                     AS offline_xxl,
        SUM(o.xl3_units + o.jit_3xl_units)                     AS offline_3xl,
        SUM(o.xl4_units + o.jit_4xl_units)                     AS offline_4xl,
        SUM(o.xl5_units + o.jit_5xl_units)                     AS offline_5xl,
        SUM(o.xl6_units + o.jit_6xl_units)                     AS offline_6xl
    FROM snitch_db.maplemonk.offline_master o
    JOIN (
        SELECT DISTINCT branch_code, zone
        FROM snitch_db.maplemonk.store_category_delta
    ) s ON o.branch_code = s.branch_code
    WHERE s.zone IN ('North', 'South')
    GROUP BY 1, 2
),
pp_ratio AS (
    SELECT * FROM VALUES
        ('TOP', 16, 'XS', 1), ('TOP', 16, 'S', 3), ('TOP', 16, 'M', 4), ('TOP', 16, 'L', 4), ('TOP', 16, 'XL', 3), ('TOP', 16, 'XXL', 1),
        ('TOP', 12, 'XS', 1), ('TOP', 12, 'S', 2), ('TOP', 12, 'M', 3), ('TOP', 12, 'L', 3), ('TOP', 12, 'XL', 2), ('TOP', 12, 'XXL', 1),
        ('TOP', 11, 'XS', 1), ('TOP', 11, 'S', 2), ('TOP', 11, 'M', 3), ('TOP', 11, 'L', 3), ('TOP', 11, 'XL', 2),
        ('TOP', 6,  'S', 1),  ('TOP', 6,  'M', 2), ('TOP', 6,  'L', 2), ('TOP', 6,  'XL', 1),
        ('TOP', 4,  '3XL', 1), ('TOP', 4, '4XL', 1), ('TOP', 4, '5XL', 1), ('TOP', 4, '6XL', 1),
        ('BOTTOM', 16, '28', 1), ('BOTTOM', 16, '30', 3), ('BOTTOM', 16, '32', 4), ('BOTTOM', 16, '34', 4), ('BOTTOM', 16, '36', 3), ('BOTTOM', 16, '38', 1),
        ('BOTTOM', 12, '28', 1), ('BOTTOM', 12, '30', 2), ('BOTTOM', 12, '32', 3), ('BOTTOM', 12, '34', 3), ('BOTTOM', 12, '36', 2), ('BOTTOM', 12, '38', 1),
        ('BOTTOM', 11, '28', 1), ('BOTTOM', 11, '30', 2), ('BOTTOM', 11, '32', 3), ('BOTTOM', 11, '34', 3), ('BOTTOM', 11, '36', 2),
        ('BOTTOM', 6,  '30', 1), ('BOTTOM', 6,  '32', 2), ('BOTTOM', 6,  '34', 2), ('BOTTOM', 6,  '36', 1),
        ('BOTTOM', 4,  '40', 1), ('BOTTOM', 4,  '42', 1), ('BOTTOM', 4,  '44', 1), ('BOTTOM', 4,  '46', 1)
    AS t(garment_type, depth, size, units_per_pack)
),
wh_pp AS (
    SELECT UPPER(SPLIT_PART(sku, '-', 2) || '-' || SPLIT_PART(sku, '-', 3))            AS sku_group,
           TRY_TO_NUMBER(REGEXP_SUBSTR(sku, '^PP(\\d+)-', 1, 1, 'e', 1))               AS depth,
           SUM(inventory)                                                              AS packs
    FROM wh_raw
    WHERE sku LIKE 'PP%'
      AND TRY_TO_NUMBER(REGEXP_SUBSTR(sku, '^PP(\\d+)-', 1, 1, 'e', 1)) IS NOT NULL
      AND inventory > 0
    GROUP BY 1, 2
),
wh_pp_sized AS (
    SELECT p.sku_group,
           CASE
               WHEN r.size IN ('XS') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('28')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('40')) THEN 'XS'
               WHEN r.size IN ('S') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('30')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('41')) THEN 'S'
               WHEN r.size IN ('M') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('32')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('42')) THEN 'M'
               WHEN r.size IN ('L') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('34')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('43')) THEN 'L'
               WHEN r.size IN ('XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('36')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('44')) THEN 'XL'
               WHEN (p.sku_group NOT LIKE 'SH%' AND r.size IN ('XXL', '2XL', '38')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('45')) THEN 'XXL'
               WHEN r.size IN ('3XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('40')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('46')) THEN '3XL'
               WHEN r.size IN ('4XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('42')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('47')) THEN '4XL'
               WHEN r.size IN ('5XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('44')) OR (p.sku_group LIKE 'SH%' AND r.size IN ('48')) THEN '5XL'
               WHEN r.size IN ('6XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('46')) THEN '6XL'
               WHEN r.size IN ('7XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('48')) THEN '7XL'
               WHEN r.size IN ('8XL') OR (p.sku_group NOT LIKE 'SH%' AND r.size IN ('50')) THEN '8XL'
           END AS slot,
           p.packs * r.units_per_pack AS units
    FROM wh_pp p
    LEFT JOIN (
        SELECT UPPER(TRIM(sku_group)) AS sku_group, UPPER(TRIM(category)) AS category
        FROM snitch_db.maplemonk.metafields_data_cleaned_v1
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(TRIM(sku_group)) ORDER BY category) = 1
    ) c ON c.sku_group = p.sku_group
    JOIN pp_ratio r
      ON r.depth = p.depth
     AND r.garment_type = CASE
            WHEN c.category IN ('BELTS','BOXERS','CARGO PANTS','CHINOS','JEANS',
                                'JOGGERS & TRACKPANTS','SHORTS','TROUSERS') THEN 'BOTTOM'
            ELSE 'TOP' END
),
wh_prepack AS (
    SELECT t.sku_group,
           t.prepack_packs,
           t.prepack_units,
           COALESCE(z.pp_xs, 0) AS pp_xs, COALESCE(z.pp_s, 0) AS pp_s, COALESCE(z.pp_m, 0) AS pp_m, COALESCE(z.pp_l, 0) AS pp_l, COALESCE(z.pp_xl, 0) AS pp_xl, COALESCE(z.pp_xxl, 0) AS pp_xxl, COALESCE(z.pp_3xl, 0) AS pp_3xl, COALESCE(z.pp_4xl, 0) AS pp_4xl, COALESCE(z.pp_5xl, 0) AS pp_5xl, COALESCE(z.pp_6xl, 0) AS pp_6xl, COALESCE(z.pp_7xl, 0) AS pp_7xl, COALESCE(z.pp_8xl, 0) AS pp_8xl
    FROM (SELECT sku_group, SUM(packs) AS prepack_packs, SUM(packs * depth) AS prepack_units
          FROM wh_pp GROUP BY 1) t
    LEFT JOIN (
        SELECT sku_group,
               SUM(IFF(slot = 'XS', units, 0)) AS pp_xs,
               SUM(IFF(slot = 'S', units, 0)) AS pp_s,
               SUM(IFF(slot = 'M', units, 0)) AS pp_m,
               SUM(IFF(slot = 'L', units, 0)) AS pp_l,
               SUM(IFF(slot = 'XL', units, 0)) AS pp_xl,
               SUM(IFF(slot = 'XXL', units, 0)) AS pp_xxl,
               SUM(IFF(slot = '3XL', units, 0)) AS pp_3xl,
               SUM(IFF(slot = '4XL', units, 0)) AS pp_4xl,
               SUM(IFF(slot = '5XL', units, 0)) AS pp_5xl,
               SUM(IFF(slot = '6XL', units, 0)) AS pp_6xl,
               SUM(IFF(slot = '7XL', units, 0)) AS pp_7xl,
               SUM(IFF(slot = '8XL', units, 0)) AS pp_8xl
        FROM wh_pp_sized
        GROUP BY 1
    ) z ON z.sku_group = t.sku_group
),
wh_states AS (
    SELECT UPPER(TRIM(CASE
               WHEN UPPER(TRIM(sku)) LIKE '4MTL00%' THEN TRIM(sku)
               WHEN UPPER(TRIM(sku)) LIKE '4C-%' OR UPPER(TRIM(sku)) LIKE 'MP-%' OR UPPER(TRIM(sku)) LIKE 'FK-%'
                   THEN SPLIT_PART(TRIM(sku), '-', 1) || '-' || SPLIT_PART(TRIM(sku), '-', 2) || '-' || SPLIT_PART(TRIM(sku), '-', 3)
               WHEN UPPER(TRIM(sku)) LIKE 'SH%'
                   THEN LEFT(TRIM(sku), LENGTH(TRIM(sku)) - POSITION('-' IN REVERSE(TRIM(sku))))
               WHEN POSITION('-' IN TRIM(sku)) > 0
                   THEN SPLIT_PART(TRIM(sku), '-', 1) || '-' || SPLIT_PART(TRIM(sku), '-', 2)
               ELSE TRIM(sku)
           END)) AS sku_group,
           SUM(bad) AS bad, SUM(blocked) AS blocked, SUM(putaway) AS putaway,
           SUM(putback) AS putback, SUM(not_synced) AS not_synced, SUM(not_found) AS not_found
    FROM wh_raw
    WHERE sku NOT LIKE 'PP%'
    GROUP BY 1
    HAVING sku_group NOT IN ('TEST_SNITCH', 'GIFT')
),
qcom_raw AS (
    SELECT inventory_logs, branch_code, location, UPPER(TRIM(sku)) AS sku, inventory_atp
    FROM snitch_db.maplemonk.omni_inventory_meta_hourly
    WHERE (UPPER(location) LIKE 'BOHQ%' OR (UPPER(location) LIKE 'JNK%' AND branch_code = '90'))
      AND inventory_logs::DATE >= CURRENT_DATE - 7
      AND NOT (UPPER(TRIM(sku)) LIKE 'NT%' OR UPPER(TRIM(sku)) LIKE 'CB%' OR UPPER(TRIM(sku)) LIKE 'NSB%'
              OR UPPER(TRIM(sku)) LIKE '%HANGER%'
              OR REGEXP_LIKE(UPPER(TRIM(sku)), '^(N|PJ)[0-9]+$')
              OR REGEXP_LIKE(UPPER(TRIM(sku)), '^[0-9.E+]+$'))
    QUALIFY inventory_logs::DATE = MAX(inventory_logs::DATE) OVER ()
        AND inventory_logs = MIN(inventory_logs) OVER (PARTITION BY inventory_logs::DATE)
),
qcom_sized AS (
    SELECT sku_group, size,
           CASE
               WHEN size IN ('XS') OR (sku_group NOT LIKE 'SH%' AND size IN ('28')) OR (sku_group LIKE 'SH%' AND size IN ('40')) THEN 'XS'
               WHEN size IN ('S') OR (sku_group NOT LIKE 'SH%' AND size IN ('30')) OR (sku_group LIKE 'SH%' AND size IN ('41')) THEN 'S'
               WHEN size IN ('M') OR (sku_group NOT LIKE 'SH%' AND size IN ('32')) OR (sku_group LIKE 'SH%' AND size IN ('42')) THEN 'M'
               WHEN size IN ('L') OR (sku_group NOT LIKE 'SH%' AND size IN ('34')) OR (sku_group LIKE 'SH%' AND size IN ('43')) THEN 'L'
               WHEN size IN ('XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('36')) OR (sku_group LIKE 'SH%' AND size IN ('44')) THEN 'XL'
               WHEN (sku_group NOT LIKE 'SH%' AND size IN ('XXL', '2XL', '38')) OR (sku_group LIKE 'SH%' AND size IN ('45')) THEN 'XXL'
               WHEN size IN ('3XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('40')) OR (sku_group LIKE 'SH%' AND size IN ('46')) THEN '3XL'
               WHEN size IN ('4XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('42')) OR (sku_group LIKE 'SH%' AND size IN ('47')) THEN '4XL'
               WHEN size IN ('5XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('44')) OR (sku_group LIKE 'SH%' AND size IN ('48')) THEN '5XL'
               WHEN size IN ('6XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('46')) THEN '6XL'
               WHEN size IN ('7XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('48')) THEN '7XL'
               WHEN size IN ('8XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('50')) THEN '8XL'
           END AS slot,
           qty
    FROM (
        SELECT UPPER(TRIM(CASE
                   WHEN UPPER(TRIM(sku)) LIKE '4MTL00%' THEN TRIM(sku)
                   WHEN UPPER(TRIM(sku)) LIKE '4C-%' OR UPPER(TRIM(sku)) LIKE 'MP-%' OR UPPER(TRIM(sku)) LIKE 'FK-%'
                       THEN SPLIT_PART(TRIM(sku), '-', 1) || '-' || SPLIT_PART(TRIM(sku), '-', 2) || '-' || SPLIT_PART(TRIM(sku), '-', 3)
                   WHEN UPPER(TRIM(sku)) LIKE 'SH%'
                       THEN LEFT(TRIM(sku), LENGTH(TRIM(sku)) - POSITION('-' IN REVERSE(TRIM(sku))))
                   WHEN POSITION('-' IN TRIM(sku)) > 0
                       THEN SPLIT_PART(TRIM(sku), '-', 1) || '-' || SPLIT_PART(TRIM(sku), '-', 2)
                   ELSE TRIM(sku)
               END)) AS sku_group,
               UPPER(TRIM(SPLIT_PART(sku, '-', -1))) AS size,
               SUM(inventory_atp) AS qty
        FROM (SELECT * FROM qcom_raw
              QUALIFY ROW_NUMBER() OVER (PARTITION BY inventory_logs, branch_code, sku, location ORDER BY inventory_atp DESC) = 1)
        GROUP BY 1, 2
    )
),
qcom_inv AS (
    SELECT
        sku_group,
        SUM(qty) AS qcom_inventory,
        SUM(IFF(slot = 'XS', qty, 0)) AS qc_xs,
        SUM(IFF(slot = 'S', qty, 0)) AS qc_s,
        SUM(IFF(slot = 'M', qty, 0)) AS qc_m,
        SUM(IFF(slot = 'L', qty, 0)) AS qc_l,
        SUM(IFF(slot = 'XL', qty, 0)) AS qc_xl,
        SUM(IFF(slot = 'XXL', qty, 0)) AS qc_xxl,
        SUM(IFF(slot = '3XL', qty, 0)) AS qc_3xl,
        SUM(IFF(slot = '4XL', qty, 0)) AS qc_4xl,
        SUM(IFF(slot = '5XL', qty, 0)) AS qc_5xl,
        SUM(IFF(slot = '6XL', qty, 0)) AS qc_6xl,
        SUM(IFF(slot = '7XL', qty, 0)) AS qc_7xl,
        SUM(IFF(slot = '8XL', qty, 0)) AS qc_8xl
    FROM qcom_sized
    GROUP BY 1
),
sor_myntra AS (
    SELECT 'Myntra' AS marketplace, TRY_TO_DATE(date::STRING, 'DD-MM-YYYY') AS snapshot_date,
           TRIM(gtin::STRING) AS ean, NULL::STRING AS style_code, SUM(soh) AS qty
    FROM snitch_db.maplemonk.s3_myntra_inventory_test
    WHERE soh > 0
    GROUP BY 1, 2, 3
    QUALIFY snapshot_date = MAX(snapshot_date) OVER ()
),
sor_flipkart AS (
    SELECT 'Flipkart' AS marketplace, TRY_TO_DATE(date::STRING, 'DD-MM-YYYY') AS snapshot_date,
           NULLIF(TRIM(ean::STRING), '') AS ean,
           IFF(NULLIF(TRIM(ean::STRING), '') IS NULL, UPPER(TRIM(style_code::STRING)), NULL) AS style_code,
           SUM(atp) AS qty
    FROM snitch_db.maplemonk.s3_flipkart_inventory_test
    WHERE atp > 0
    GROUP BY 1, 2, 3, 4
    QUALIFY snapshot_date = MAX(snapshot_date) OVER ()
),
sor_feed AS (
    SELECT * FROM sor_myntra
    UNION ALL
    SELECT * FROM sor_flipkart
),
sor_item AS (
    SELECT TRIM(ean::STRING) AS ean, UPPER(TRIM(sku)) AS sku
    FROM snitch_db.maplemonk.uc_final_item_master
    WHERE sku IS NOT NULL AND ean IS NOT NULL AND TRIM(ean::STRING) <> ''
    QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(ean::STRING) ORDER BY cost_price DESC NULLS LAST) = 1
),
sor_sized AS (
    SELECT marketplace, snapshot_date, sku_group, qty,
           CASE
               WHEN size IN ('XS') OR (sku_group NOT LIKE 'SH%' AND size IN ('28')) OR (sku_group LIKE 'SH%' AND size IN ('40')) THEN 'XS'
               WHEN size IN ('S') OR (sku_group NOT LIKE 'SH%' AND size IN ('30')) OR (sku_group LIKE 'SH%' AND size IN ('41')) THEN 'S'
               WHEN size IN ('M') OR (sku_group NOT LIKE 'SH%' AND size IN ('32')) OR (sku_group LIKE 'SH%' AND size IN ('42')) THEN 'M'
               WHEN size IN ('L') OR (sku_group NOT LIKE 'SH%' AND size IN ('34')) OR (sku_group LIKE 'SH%' AND size IN ('43')) THEN 'L'
               WHEN size IN ('XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('36')) OR (sku_group LIKE 'SH%' AND size IN ('44')) THEN 'XL'
               WHEN (sku_group NOT LIKE 'SH%' AND size IN ('XXL', '2XL', '38')) OR (sku_group LIKE 'SH%' AND size IN ('45')) THEN 'XXL'
               WHEN size IN ('3XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('40')) OR (sku_group LIKE 'SH%' AND size IN ('46')) THEN '3XL'
               WHEN size IN ('4XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('42')) OR (sku_group LIKE 'SH%' AND size IN ('47')) THEN '4XL'
               WHEN size IN ('5XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('44')) OR (sku_group LIKE 'SH%' AND size IN ('48')) THEN '5XL'
               WHEN size IN ('6XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('46')) THEN '6XL'
               WHEN size IN ('7XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('48')) THEN '7XL'
               WHEN size IN ('8XL') OR (sku_group NOT LIKE 'SH%' AND size IN ('50')) THEN '8XL'
           END AS slot
    FROM (
        SELECT s.marketplace, s.snapshot_date, s.qty,
               COALESCE(UPPER(TRIM(CASE
                            WHEN UPPER(TRIM(i.sku)) LIKE '4MTL00%' THEN TRIM(i.sku)
                            WHEN UPPER(TRIM(i.sku)) LIKE '4C-%' OR UPPER(TRIM(i.sku)) LIKE 'MP-%' OR UPPER(TRIM(i.sku)) LIKE 'FK-%'
                                THEN SPLIT_PART(TRIM(i.sku), '-', 1) || '-' || SPLIT_PART(TRIM(i.sku), '-', 2) || '-' || SPLIT_PART(TRIM(i.sku), '-', 3)
                            WHEN UPPER(TRIM(i.sku)) LIKE 'SH%'
                                THEN LEFT(TRIM(i.sku), LENGTH(TRIM(i.sku)) - POSITION('-' IN REVERSE(TRIM(i.sku))))
                            WHEN POSITION('-' IN TRIM(i.sku)) > 0
                                THEN SPLIT_PART(TRIM(i.sku), '-', 1) || '-' || SPLIT_PART(TRIM(i.sku), '-', 2)
                            ELSE TRIM(i.sku)
                        END)), s.style_code) AS sku_group,
               IFF(i.sku IS NOT NULL, UPPER(TRIM(SPLIT_PART(i.sku, '-', -1))), NULL) AS size
        FROM sor_feed s
        LEFT JOIN sor_item i ON i.ean = s.ean
        WHERE UPPER(COALESCE(i.sku, s.style_code, '')) NOT LIKE 'FK%'
          AND NOT (UPPER(TRIM(COALESCE(i.sku, s.style_code, ''))) LIKE 'NT%' OR UPPER(TRIM(COALESCE(i.sku, s.style_code, ''))) LIKE 'CB%' OR UPPER(TRIM(COALESCE(i.sku, s.style_code, ''))) LIKE 'NSB%'
                  OR UPPER(TRIM(COALESCE(i.sku, s.style_code, ''))) LIKE '%HANGER%'
                  OR REGEXP_LIKE(UPPER(TRIM(COALESCE(i.sku, s.style_code, ''))), '^(N|PJ)[0-9]+$')
                  OR REGEXP_LIKE(UPPER(TRIM(COALESCE(i.sku, s.style_code, ''))), '^[0-9.E+]+$'))
    )
    WHERE sku_group IS NOT NULL
),
sor_inv AS (
    SELECT
        sku_group,
        SUM(qty)                                    AS sor_total,
        SUM(IFF(marketplace = 'Myntra', qty, 0))    AS sor_myntra,
        SUM(IFF(marketplace = 'Flipkart', qty, 0))  AS sor_flipkart,
        SUM(IFF(slot = 'XS', qty, 0)) AS so_xs,
        SUM(IFF(slot = 'S', qty, 0)) AS so_s,
        SUM(IFF(slot = 'M', qty, 0)) AS so_m,
        SUM(IFF(slot = 'L', qty, 0)) AS so_l,
        SUM(IFF(slot = 'XL', qty, 0)) AS so_xl,
        SUM(IFF(slot = 'XXL', qty, 0)) AS so_xxl,
        SUM(IFF(slot = '3XL', qty, 0)) AS so_3xl,
        SUM(IFF(slot = '4XL', qty, 0)) AS so_4xl,
        SUM(IFF(slot = '5XL', qty, 0)) AS so_5xl,
        SUM(IFF(slot = '6XL', qty, 0)) AS so_6xl,
        SUM(IFF(slot = '7XL', qty, 0)) AS so_7xl,
        SUM(IFF(slot = '8XL', qty, 0)) AS so_8xl
    FROM sor_sized
    GROUP BY 1
),
sor_dates AS (
    SELECT MAX(IFF(marketplace = 'Myntra', snapshot_date, NULL))   AS myntra_date,
           MAX(IFF(marketplace = 'Flipkart', snapshot_date, NULL)) AS flipkart_date
    FROM sor_feed
),
zone_universe AS (
    SELECT sku_group AS sku_group_u, region FROM wh_zone
    UNION
    SELECT sku_group AS sku_group_u, region FROM offline_zone
),
q1 AS (
    SELECT
        u.sku_group_u                                           AS sku_group,
        u.region,

        COALESCE(w.wh_inventory, 0)                             AS wh_inventory,
        COALESCE(w.wh_xs, 0)  AS wh_xs,   COALESCE(w.wh_s, 0)   AS wh_s,
        COALESCE(w.wh_m, 0)   AS wh_m,    COALESCE(w.wh_l, 0)   AS wh_l,
        COALESCE(w.wh_xl, 0)  AS wh_xl,   COALESCE(w.wh_xxl, 0) AS wh_xxl,
        COALESCE(w.wh_3xl, 0) AS wh_3xl,  COALESCE(w.wh_4xl, 0) AS wh_4xl,
        COALESCE(w.wh_5xl, 0) AS wh_5xl,  COALESCE(w.wh_6xl, 0) AS wh_6xl,
        COALESCE(w.wh_7xl, 0) AS wh_7xl,  COALESCE(w.wh_8xl, 0) AS wh_8xl,

        COALESCE(o.offline_inventory, 0)                        AS offline_inventory,
        COALESCE(o.store_count, 0)                              AS store_count,
        COALESCE(o.historical_store_count, 0)                   AS historical_store_count,
        COALESCE(o.offline_xs, 0)  AS offline_xs,  COALESCE(o.offline_s, 0)   AS offline_s,
        COALESCE(o.offline_m, 0)   AS offline_m,   COALESCE(o.offline_l, 0)   AS offline_l,
        COALESCE(o.offline_xl, 0)  AS offline_xl,  COALESCE(o.offline_xxl, 0) AS offline_xxl,
        COALESCE(o.offline_3xl, 0) AS offline_3xl, COALESCE(o.offline_4xl, 0) AS offline_4xl,
        COALESCE(o.offline_5xl, 0) AS offline_5xl, COALESCE(o.offline_6xl, 0) AS offline_6xl

    FROM zone_universe u
    LEFT JOIN wh_zone w
        ON w.sku_group = u.sku_group_u AND w.region = u.region
    LEFT JOIN offline_zone o
        ON o.sku_group = u.sku_group_u AND o.region = u.region
    WHERE COALESCE(w.wh_inventory, 0) + COALESCE(o.offline_inventory, 0) > 0
      AND u.sku_group_u NOT LIKE '8909%'
),
pivot AS (
    SELECT
        q1.sku_group,
        MIN(mf.final_live_date)                                           AS live_date,
        SUM(wh_inventory + offline_inventory)                             AS total_inv_all,
        SUM(wh_inventory)                                                 AS wh_inv_all,
        SUM(offline_inventory)                                            AS offline_inv_all,
        SUM(store_count)                                                  AS store_count_all,
        SUM(historical_store_count)                                       AS store_count_historical,
        SUM(wh_xs  + offline_xs)                                          AS xs_all,
        SUM(wh_s   + offline_s)                                           AS s_all,
        SUM(wh_m   + offline_m)                                           AS m_all,
        SUM(wh_l   + offline_l)                                           AS l_all,
        SUM(wh_xl  + offline_xl)                                          AS xl_all,
        SUM(wh_xxl + offline_xxl)                                         AS xxl_all,
        SUM(wh_3xl + offline_3xl)                                         AS xl3_all,
        SUM(wh_4xl + offline_4xl)                                         AS xl4_all,
        SUM(wh_5xl + offline_5xl)                                         AS xl5_all,
        SUM(wh_6xl + offline_6xl)                                         AS xl6_all,
        SUM(wh_7xl)                                                       AS xl7_all,
        SUM(wh_8xl)                                                       AS xl8_all,
        SUM(wh_xs)                                                        AS wh_xs_all,
        SUM(wh_s)                                                         AS wh_s_all,
        SUM(wh_m)                                                         AS wh_m_all,
        SUM(wh_l)                                                         AS wh_l_all,
        SUM(wh_xl)                                                        AS wh_xl_all,
        SUM(wh_xxl)                                                       AS wh_xxl_all,
        SUM(wh_3xl)                                                       AS wh_xl3_all,
        SUM(wh_4xl)                                                       AS wh_xl4_all,
        SUM(wh_5xl)                                                       AS wh_xl5_all,
        SUM(wh_6xl)                                                       AS wh_xl6_all,
        SUM(wh_7xl)                                                       AS wh_xl7_all,
        SUM(wh_8xl)                                                       AS wh_xl8_all,
        SUM(CASE WHEN region = 'North' THEN wh_inventory + offline_inventory ELSE 0 END) AS total_inv_north,
        SUM(CASE WHEN region = 'North' THEN wh_inventory                     ELSE 0 END) AS wh_inv_north,
        SUM(CASE WHEN region = 'North' THEN offline_inventory                ELSE 0 END) AS offline_inv_north,
        SUM(CASE WHEN region = 'North' THEN store_count                      ELSE 0 END) AS store_count_north,
        SUM(CASE WHEN region = 'North' THEN historical_store_count           ELSE 0 END) AS historical_store_count_north,
        SUM(CASE WHEN region = 'South' THEN wh_inventory + offline_inventory ELSE 0 END) AS total_inv_south,
        SUM(CASE WHEN region = 'South' THEN wh_inventory                     ELSE 0 END) AS wh_inv_south,
        SUM(CASE WHEN region = 'South' THEN offline_inventory                ELSE 0 END) AS offline_inv_south,
        SUM(CASE WHEN region = 'South' THEN store_count                      ELSE 0 END) AS store_count_south,
        SUM(CASE WHEN region = 'South' THEN historical_store_count           ELSE 0 END) AS historical_store_count_south
    FROM q1
    LEFT JOIN snitch_db.maplemonk.metafields_data_cleaned_v1 mf ON mf.sku_group = q1.sku_group
    GROUP BY q1.sku_group
)
SELECT
    COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) AS sku_group,
    COALESCE(f.live_date, mfx.final_live_date) AS live_date,
    COALESCE(f.total_inv_all, 0) AS total_inv_all,
    COALESCE(f.wh_inv_all, 0) AS wh_inv_all,
    COALESCE(f.offline_inv_all, 0) AS offline_inv_all,
    COALESCE(f.store_count_all, 0) AS store_count_all,
    COALESCE(f.store_count_historical, 0) AS store_count_historical,
    COALESCE(f.xs_all, 0) AS xs_all,
    COALESCE(f.s_all, 0) AS s_all,
    COALESCE(f.m_all, 0) AS m_all,
    COALESCE(f.l_all, 0) AS l_all,
    COALESCE(f.xl_all, 0) AS xl_all,
    COALESCE(f.xxl_all, 0) AS xxl_all,
    COALESCE(f.xl3_all, 0) AS xl3_all,
    COALESCE(f.xl4_all, 0) AS xl4_all,
    COALESCE(f.xl5_all, 0) AS xl5_all,
    COALESCE(f.xl6_all, 0) AS xl6_all,
    COALESCE(f.xl7_all, 0) AS xl7_all,
    COALESCE(f.xl8_all, 0) AS xl8_all,
    COALESCE(f.wh_xs_all, 0) AS wh_xs_all,
    COALESCE(f.wh_s_all, 0) AS wh_s_all,
    COALESCE(f.wh_m_all, 0) AS wh_m_all,
    COALESCE(f.wh_l_all, 0) AS wh_l_all,
    COALESCE(f.wh_xl_all, 0) AS wh_xl_all,
    COALESCE(f.wh_xxl_all, 0) AS wh_xxl_all,
    COALESCE(f.wh_xl3_all, 0) AS wh_xl3_all,
    COALESCE(f.wh_xl4_all, 0) AS wh_xl4_all,
    COALESCE(f.wh_xl5_all, 0) AS wh_xl5_all,
    COALESCE(f.wh_xl6_all, 0) AS wh_xl6_all,
    COALESCE(f.wh_xl7_all, 0) AS wh_xl7_all,
    COALESCE(f.wh_xl8_all, 0) AS wh_xl8_all,
    COALESCE(f.total_inv_north, 0) AS total_inv_north,
    COALESCE(f.wh_inv_north, 0) AS wh_inv_north,
    COALESCE(f.offline_inv_north, 0) AS offline_inv_north,
    COALESCE(f.store_count_north, 0) AS store_count_north,
    COALESCE(f.historical_store_count_north, 0) AS historical_store_count_north,
    COALESCE(f.total_inv_south, 0) AS total_inv_south,
    COALESCE(f.wh_inv_south, 0) AS wh_inv_south,
    COALESCE(f.offline_inv_south, 0) AS offline_inv_south,
    COALESCE(f.store_count_south, 0) AS store_count_south,
    COALESCE(f.historical_store_count_south, 0) AS historical_store_count_south,
    COALESCE(p.prepack_packs, 0)  AS wh_prepack_packs_all,
    COALESCE(p.prepack_units, 0)  AS wh_prepack_all,
    COALESCE(p.pp_xs, 0) AS wh_prepack_xs_all,
    COALESCE(p.pp_s, 0) AS wh_prepack_s_all,
    COALESCE(p.pp_m, 0) AS wh_prepack_m_all,
    COALESCE(p.pp_l, 0) AS wh_prepack_l_all,
    COALESCE(p.pp_xl, 0) AS wh_prepack_xl_all,
    COALESCE(p.pp_xxl, 0) AS wh_prepack_xxl_all,
    COALESCE(p.pp_3xl, 0) AS wh_prepack_xl3_all,
    COALESCE(p.pp_4xl, 0) AS wh_prepack_xl4_all,
    COALESCE(p.pp_5xl, 0) AS wh_prepack_xl5_all,
    COALESCE(p.pp_6xl, 0) AS wh_prepack_xl6_all,
    COALESCE(p.pp_7xl, 0) AS wh_prepack_xl7_all,
    COALESCE(p.pp_8xl, 0) AS wh_prepack_xl8_all,
    COALESCE(c.qcom_inventory, 0) AS qcom_inv_all,
    COALESCE(c.qc_xs, 0) AS qcom_xs_all,
    COALESCE(c.qc_s, 0) AS qcom_s_all,
    COALESCE(c.qc_m, 0) AS qcom_m_all,
    COALESCE(c.qc_l, 0) AS qcom_l_all,
    COALESCE(c.qc_xl, 0) AS qcom_xl_all,
    COALESCE(c.qc_xxl, 0) AS qcom_xxl_all,
    COALESCE(c.qc_3xl, 0) AS qcom_xl3_all,
    COALESCE(c.qc_4xl, 0) AS qcom_xl4_all,
    COALESCE(c.qc_5xl, 0) AS qcom_xl5_all,
    COALESCE(c.qc_6xl, 0) AS qcom_xl6_all,
    COALESCE(c.qc_7xl, 0) AS qcom_xl7_all,
    COALESCE(c.qc_8xl, 0) AS qcom_xl8_all,
    COALESCE(o.sor_total, 0)      AS sor_inv_all,
    COALESCE(o.sor_myntra, 0)     AS sor_myntra_all,
    COALESCE(o.sor_flipkart, 0)   AS sor_flipkart_all,
    COALESCE(o.so_xs, 0) AS sor_xs_all,
    COALESCE(o.so_s, 0) AS sor_s_all,
    COALESCE(o.so_m, 0) AS sor_m_all,
    COALESCE(o.so_l, 0) AS sor_l_all,
    COALESCE(o.so_xl, 0) AS sor_xl_all,
    COALESCE(o.so_xxl, 0) AS sor_xxl_all,
    COALESCE(o.so_3xl, 0) AS sor_xl3_all,
    COALESCE(o.so_4xl, 0) AS sor_xl4_all,
    COALESCE(o.so_5xl, 0) AS sor_xl5_all,
    COALESCE(o.so_6xl, 0) AS sor_xl6_all,
    COALESCE(o.so_7xl, 0) AS sor_xl7_all,
    COALESCE(o.so_8xl, 0) AS sor_xl8_all,
    (SELECT myntra_date FROM sor_dates)   AS sor_myntra_date,
    (SELECT flipkart_date FROM sor_dates) AS sor_flipkart_date,
    COALESCE(u.unsell_total, 0)   AS wh_unsellable_all,
    COALESCE(u.un_xs, 0) AS wh_unsell_xs_all,
    COALESCE(u.un_s, 0) AS wh_unsell_s_all,
    COALESCE(u.un_m, 0) AS wh_unsell_m_all,
    COALESCE(u.un_l, 0) AS wh_unsell_l_all,
    COALESCE(u.un_xl, 0) AS wh_unsell_xl_all,
    COALESCE(u.un_xxl, 0) AS wh_unsell_xxl_all,
    COALESCE(u.un_3xl, 0) AS wh_unsell_xl3_all,
    COALESCE(u.un_4xl, 0) AS wh_unsell_xl4_all,
    COALESCE(u.un_5xl, 0) AS wh_unsell_xl5_all,
    COALESCE(u.un_6xl, 0) AS wh_unsell_xl6_all,
    COALESCE(u.un_7xl, 0) AS wh_unsell_xl7_all,
    COALESCE(u.un_8xl, 0) AS wh_unsell_xl8_all,
    COALESCE(w.bad, 0)            AS wh_bad_all,
    COALESCE(w.blocked, 0)        AS wh_blocked_all,
    COALESCE(w.putaway, 0)        AS wh_putaway_all,
    COALESCE(w.putback, 0)        AS wh_putback_all,
    COALESCE(w.not_synced, 0)     AS wh_not_synced_all,
    COALESCE(w.not_found, 0)      AS wh_not_found_all
FROM pivot f
FULL OUTER JOIN wh_prepack p ON p.sku_group = f.sku_group
FULL OUTER JOIN qcom_inv   c ON c.sku_group = COALESCE(f.sku_group, p.sku_group)
FULL OUTER JOIN wh_states  w ON w.sku_group = COALESCE(f.sku_group, p.sku_group, c.sku_group)
FULL OUTER JOIN sor_inv    o ON o.sku_group = COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group)
LEFT JOIN wh_unsell        u ON u.sku_group = COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group)
LEFT JOIN snitch_db.maplemonk.metafields_data_cleaned_v1 mfx
       ON mfx.sku_group = COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group)
WHERE COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) NOT LIKE '8909%'
and COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) NOT LIKE '%WBC%'
and COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) NOT LIKE '%UNIFORM%'
and COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) NOT LIKE '%XYZ%'
and COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) NOT LIKE '%TEST%'
and COALESCE(f.sku_group, p.sku_group, c.sku_group, w.sku_group, o.sku_group) NOT LIKE '%MEMBER%';

CREATE OR REPLACE TABLE snitch_db.maplemonk.t_q2 AS
WITH
po_data AS (
    SELECT po_date, zone, sku_group, po_qty FROM (
        SELECT
            COALESCE(
                TRY_TO_DATE(SPLIT_PART(TRIM(PO_DATE::STRING),' ',1), 'DD-MM-YYYY'),
                TRY_TO_DATE(SPLIT_PART(TRIM(PO_DATE::STRING),' ',1), 'DD/MM/YYYY'),
                TRY_TO_DATE(SPLIT_PART(TRIM(PO_DATE::STRING),' ',1), 'YYYY-MM-DD'),
                TRY_TO_DATE(SPLIT_PART(TRIM(PO_DATE::STRING),' ',1), 'DD-MON-YYYY'),
                TRY_TO_DATE(SPLIT_PART(TRIM(PO_DATE::STRING),' ',1), 'DD-MM-YY')) AS po_date,
            CASE WHEN UPPER(TRIM(gowdon)) LIKE '%NORTH%' THEN 'NORTH' ELSE 'SOUTH' END AS zone,
            CASE
                    WHEN UPPER(TRIM(sku::STRING)) LIKE 'PP%'
                        THEN UPPER(TRIM(SPLIT_PART(TRIM(sku::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 3)))
                    ELSE UPPER(TRIM(CASE
                    WHEN UPPER(TRIM(sku::STRING)) LIKE '4MTL00%' THEN TRIM(sku::STRING)
                    WHEN UPPER(TRIM(sku::STRING)) LIKE '4C-%' OR UPPER(TRIM(sku::STRING)) LIKE 'MP-%' OR UPPER(TRIM(sku::STRING)) LIKE 'FK-%'
                        THEN SPLIT_PART(TRIM(sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 2) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 3)
                    WHEN UPPER(TRIM(sku::STRING)) LIKE 'SH%'
                        THEN LEFT(TRIM(sku::STRING), LENGTH(TRIM(sku::STRING)) - POSITION('-' IN REVERSE(TRIM(sku::STRING))))
                    WHEN POSITION('-' IN TRIM(sku::STRING)) > 0
                        THEN SPLIT_PART(TRIM(sku::STRING), '-', 1) || '-' || SPLIT_PART(TRIM(sku::STRING), '-', 2)
                    ELSE TRIM(sku::STRING)
                END))
                END AS sku_group,
            TRY_TO_NUMBER(REPLACE(NULLIF(TRIM(PO_QTY::STRING), ''), ',', ''), 38, 4)
              * CASE
                  WHEN sku::STRING ILIKE '%MSQ%' THEN 1
                  WHEN UPPER(TRIM(sku::STRING)) LIKE 'PP-%'
                      THEN COALESCE(TRY_TO_NUMBER(SPLIT_PART(TRIM(sku::STRING), '-', 4)), 1)
                  WHEN REGEXP_LIKE(SPLIT_PART(TRIM(sku::STRING), '-', 1), '^PP[0-9]+$', 'i')
                      THEN TRY_TO_NUMBER(REGEXP_SUBSTR(SPLIT_PART(TRIM(sku::STRING), '-', 1), '[0-9]+'))
                  ELSE 1
                END AS po_qty
        FROM SNITCH_DB.MAPLEMONK.S3_UC_PO
        WHERE sku IS NOT NULL
    )
    WHERE po_date IS NOT NULL
),
uc_po_data AS (
    SELECT po_date, zone, sku_group, po_qty FROM (
        SELECT
            COALESCE(TO_DATE(TRY_TO_TIMESTAMP(created::STRING)),
                     COALESCE(
                     TRY_TO_DATE(SPLIT_PART(TRIM(created::STRING),' ',1), 'DD-MM-YYYY'),
                     TRY_TO_DATE(SPLIT_PART(TRIM(created::STRING),' ',1), 'DD/MM/YYYY'),
                     TRY_TO_DATE(SPLIT_PART(TRIM(created::STRING),' ',1), 'YYYY-MM-DD'),
                     TRY_TO_DATE(SPLIT_PART(TRIM(created::STRING),' ',1), 'DD-MON-YYYY'),
                     TRY_TO_DATE(SPLIT_PART(TRIM(created::STRING),' ',1), 'DD-MM-YY'))) AS po_date,
            CASE WHEN UPPER(TRIM(facility)) LIKE '%NORTH%' THEN 'NORTH' ELSE 'SOUTH' END AS zone,
            CASE
                    WHEN UPPER(TRIM("Item SkuCode"::STRING)) LIKE 'PP%'
                        THEN UPPER(TRIM(SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 2) || '-' || SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 3)))
                    ELSE UPPER(TRIM(CASE
                    WHEN UPPER(TRIM("Item SkuCode"::STRING)) LIKE '4MTL00%' THEN TRIM("Item SkuCode"::STRING)
                    WHEN UPPER(TRIM("Item SkuCode"::STRING)) LIKE '4C-%' OR UPPER(TRIM("Item SkuCode"::STRING)) LIKE 'MP-%' OR UPPER(TRIM("Item SkuCode"::STRING)) LIKE 'FK-%'
                        THEN SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 1) || '-' || SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 2) || '-' || SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 3)
                    WHEN UPPER(TRIM("Item SkuCode"::STRING)) LIKE 'SH%'
                        THEN LEFT(TRIM("Item SkuCode"::STRING), LENGTH(TRIM("Item SkuCode"::STRING)) - POSITION('-' IN REVERSE(TRIM("Item SkuCode"::STRING))))
                    WHEN POSITION('-' IN TRIM("Item SkuCode"::STRING)) > 0
                        THEN SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 1) || '-' || SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 2)
                    ELSE TRIM("Item SkuCode"::STRING)
                END))
                END AS sku_group,
            TRY_TO_NUMBER(REPLACE(NULLIF(TRIM("Recieved Quantity"::STRING), ''), ',', ''), 38, 4)
              * CASE
                  WHEN "Item SkuCode"::STRING ILIKE '%MSQ%' THEN 1
                  WHEN UPPER(TRIM("Item SkuCode"::STRING)) LIKE 'PP-%'
                      THEN COALESCE(TRY_TO_NUMBER(SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 4)), 1)
                  WHEN REGEXP_LIKE(SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 1), '^PP[0-9]+$', 'i')
                      THEN TRY_TO_NUMBER(REGEXP_SUBSTR(SPLIT_PART(TRIM("Item SkuCode"::STRING), '-', 1), '[0-9]+'))
                  ELSE 1
                END AS po_qty
        FROM snitch_db.maplemonk.UC_FINAL_GET_PURCHASE_ORDERs
        WHERE "Item SkuCode" IS NOT NULL
      AND NOT (
                UPPER("Vendor Name") LIKE '%STORE%'    OR UPPER("Vendor Name") LIKE '%RETURNS%'
             OR UPPER("Vendor Name") LIKE '%SNITCH%'   OR UPPER("Vendor Name") LIKE '%MYNTRA%'
             OR UPPER("Vendor Name") LIKE '%FLIPKART%' OR UPPER("Vendor Name") LIKE '%BHARTIYA CITY%'
             OR UPPER("Vendor Name") LIKE '%SAPL%'     OR UPPER("Vendor Name") LIKE '%SARATH CITY HYDERABAD%'
             OR UPPER("Vendor Name") LIKE '%LULU MALL%' OR UPPER("Vendor Name") LIKE '%PHOTOSHOOT%'
             OR UPPER("Vendor Name") LIKE '%ZILO SERVICES PRIVATE LIMITED - GHATKOPAR%'
             OR UPPER("Vendor Name") LIKE '%WRONG PRODUCTS%' OR UPPER("Vendor Name") LIKE '%QCOM - DAHISAR%'
             OR UPPER("Vendor Name") LIKE '%HIGHSTREET-RAJPURROAD%' OR UPPER("Vendor Name") LIKE '%GANDHINAGAR%'
             OR UPPER("Vendor Name") LIKE '%JABONG%'   OR UPPER("Vendor Name") LIKE '%EXCESS%'
             OR UPPER("Vendor Name") LIKE '%CLOUDKART%' OR UPPER("Vendor Name") LIKE '%SHIPROCKET%'
             OR UPPER("Vendor Name") LIKE '%WBC%'      OR UPPER("Vendor Name") LIKE '%INSTAMART%'
             OR UPPER("Vendor Name") LIKE '4M%' or       UPPER("Vendor Name") LIKE '%SHIVERA%'
          )
    )
    WHERE po_date IS NOT NULL
),

zone_combined AS (
    SELECT sku_group, zone, po_date, MAX(day_qty) AS day_qty
    FROM (
        SELECT sku_group, zone, po_date, SUM(po_qty) AS day_qty FROM po_data     GROUP BY sku_group, zone, po_date
        UNION ALL
        SELECT sku_group, zone, po_date, SUM(po_qty) AS day_qty FROM uc_po_data  GROUP BY sku_group, zone, po_date
    )
    GROUP BY sku_group, zone, po_date
),

pooled AS (
    SELECT sku_group, po_date, SUM(day_qty) AS day_qty
    FROM zone_combined
    WHERE po_date <= CURRENT_DATE
    GROUP BY sku_group, po_date
),
pooled_flagged AS (
    SELECT
        sku_group,
        po_date,
        day_qty,
        SUM(day_qty) OVER (PARTITION BY sku_group) AS sku_total_qty,
        CASE WHEN day_qty >= 200
              OR day_qty >= 0.10 * SUM(day_qty) OVER (PARTITION BY sku_group)
             THEN 1 ELSE 0 END AS is_real_inward
    FROM pooled

),

real_ep AS (
    SELECT sku_group, po_date,
           SUM(new_ep) OVER (PARTITION BY sku_group ORDER BY po_date
                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ep_no
    FROM (
        SELECT sku_group, po_date,
               CASE WHEN DATEDIFF(day, LAG(po_date) OVER (PARTITION BY sku_group ORDER BY po_date), po_date) <= 15
                    THEN 0 ELSE 1 END AS new_ep
        FROM pooled_flagged
        WHERE is_real_inward = 1
    )
),
count_metric AS (
    SELECT sku_group, MAX(ep_no) AS inward_count
    FROM real_ep
    GROUP BY sku_group
),
last_ep AS (
    SELECT sku_group, MIN(po_date) AS last_inward_date
    FROM (SELECT sku_group, po_date, ep_no,
                 MAX(ep_no) OVER (PARTITION BY sku_group) AS max_ep
          FROM real_ep)
    WHERE ep_no = max_ep
    GROUP BY sku_group
),
last_real AS (
    SELECT l.sku_group, l.last_inward_date, SUM(p.day_qty) AS last_inward_qty
    FROM last_ep l
    JOIN pooled p
      ON p.sku_group = l.sku_group
     AND p.po_date BETWEEN l.last_inward_date AND CURRENT_DATE
    GROUP BY l.sku_group, l.last_inward_date
),
total_qty AS (
    SELECT
        sku_group,
        SUM(day_qty) AS total_inward_qty,
        SUM(CASE WHEN po_date >= DATEADD(day, -30, CURRENT_DATE) AND po_date <= CURRENT_DATE THEN day_qty ELSE 0 END) AS inward_qty_l30,
        SUM(CASE WHEN po_date >= DATEADD(day, -60, CURRENT_DATE) AND po_date <= CURRENT_DATE THEN day_qty ELSE 0 END) AS inward_qty_l60,
        SUM(CASE WHEN po_date >= DATEADD(day, -90, CURRENT_DATE) AND po_date <= CURRENT_DATE THEN day_qty ELSE 0 END) AS inward_qty_l90
    FROM pooled
    GROUP BY sku_group
),

q2 AS (
    SELECT
        t.sku_group,
        COALESCE(c.inward_count, 0)      AS inward_count,
        lr.last_inward_date,
        lr.last_inward_qty,
        t.total_inward_qty,
        t.inward_qty_l30,
        t.inward_qty_l60,
        t.inward_qty_l90
    FROM total_qty t
    LEFT JOIN count_metric c ON c.sku_group = t.sku_group
    LEFT JOIN last_real    lr ON lr.sku_group = t.sku_group
)
SELECT * FROM q2
WHERE sku_group NOT LIKE 'DUMMY%'
AND sku_group NOT LIKE 'NT%'
AND sku_group NOT LIKE 'PJ%'
AND sku_group NOT LIKE 'PSTB%'
AND sku_group NOT LIKE '%WBC%'
AND sku_group NOT LIKE 'RM%'
AND sku_group NOT LIKE 'TEST%'
AND sku_group NOT LIKE '%UNIFORM%'
AND sku_group NOT LIKE '8%'
AND sku_group NOT LIKE 'INK%'
AND sku_group NOT LIKE 'KIT%'
AND sku_group NOT LIKE 'MXP%'
AND sku_group NOT LIKE 'MPB%'
AND sku_group NOT LIKE 'N0%'
AND sku_group NOT LIKE 'CB%'
AND sku_group NOT LIKE 'CARGO%'
AND sku_group NOT LIKE 'CHINOS%'
AND sku_group NOT LIKE 'DENIM%'
AND sku_group NOT LIKE 'GIFT%'
AND sku_group NOT LIKE 'GV%'
AND sku_group NOT LIKE '%INK%'
AND sku_group NOT LIKE '%HANGERS%'
AND sku_group NOT LIKE '%STICKER%'
AND sku_group NOT LIKE '%BOXERS%'
AND sku_group NOT LIKE '%XYZ%'
AND sku_group NOT LIKE 'NSB%'
AND sku_group NOT LIKE 'SB%';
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
            