-- Staging: normalização JSONB → relacional
-- Filtra última extração (estado atual)
-- SEM transformações de negócio (macros ficam em marts)

with source_data as (
    select 
        payload,
        extracted_at
    from {{ source('raw', 'raw_store__products') }}
    where extracted_at = (
        select max(extracted_at)
        from {{ source('raw', 'raw_store__products') }}
    )
),

unnested as (
    select 
        product_json,
        extracted_at
    from source_data,
         lateral jsonb_array_elements(payload) as product_json
)

select
    (product_json->>'id')::int as product_id,
    product_json->>'title' as title,
    product_json->>'description' as description,
    (product_json->>'price')::numeric(10,2) as price,
    product_json->>'category' as category,
    product_json->>'image' as image_url,
    (product_json->'rating'->>'rate')::numeric(3,2) as rating_rate,
    (product_json->'rating'->>'count')::int as rating_count,
    extracted_at
from unnested