-- One row per product, with the English category name.
-- Two categories used by products are missing from Olist's translation table; they keep
-- their Portuguese name. Products with no category at all get 'unknown'.

with products as (

    select
        product_id, category_name_pt, name_length, description_length, photos_qty,
        weight_g, length_cm, height_cm, width_cm
    from {{ ref('stg_postgres__products') }}

),

translation as (

    select category_name_pt, category_name_en
    from {{ ref('stg_postgres__product_category_translation') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['products.product_id']) }} as product_key,
    products.product_id,
    coalesce(products.category_name_pt, 'unknown') as category_name_pt,
    coalesce(translation.category_name_en, products.category_name_pt, 'unknown')
        as category_name,
    translation.category_name_en is not null as has_category_translation,
    products.name_length,
    products.description_length,
    products.photos_qty,
    products.weight_g,
    products.length_cm,
    products.height_cm,
    products.width_cm,
    products.length_cm * products.height_cm * products.width_cm as volume_cm3
from products
left join translation on translation.category_name_pt = products.category_name_pt
