with latest_extract as (
    select 
        payload,
        extracted_at
    from {{ source('raw', 'raw_store__carts') }}
    where extracted_at = (
        select max(extracted_at) 
        from {{ source('raw', 'raw_store__carts') }}
    )
),

unnested_carts as (
    select
        (cart_json->>'id')::int as cart_id,
        (cart_json->>'userId')::int as user_id,
        (cart_json->>'date')::timestamp as cart_date,
        (cart_json->>'__v')::int as version,
        cart_json->'products' as products_array,
        extracted_at
    from latest_extract,
         lateral jsonb_array_elements(payload) as cart_json
),

unnested_products as (
    select
        cart_id,
        user_id,
        cart_date,
        version,
        (product_json->>'productId')::int as product_id,
        (product_json->>'quantity')::int as quantity,
        extracted_at
    from unnested_carts,
         lateral jsonb_array_elements(products_array) as product_json
)

select
    cart_id,
    user_id,
    cart_date,
    product_id,
    quantity,
    version,
    extracted_at
from unnested_products