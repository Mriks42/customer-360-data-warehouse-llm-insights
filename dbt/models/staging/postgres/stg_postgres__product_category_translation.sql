-- Portuguese -> English category names. Two categories used by products are missing from
-- this table (handled in dim_products).

select
    product_category_name as category_name_pt,
    product_category_name_english as category_name_en
from {{ source('postgres', 'postgres_product_category_name_translation') }}
