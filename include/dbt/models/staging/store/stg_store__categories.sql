with latest_extract as (
    select 
        payload,
        extracted_at
    from {{ source('raw', 'raw_store__categories') }}
    where extracted_at = (
        select max(extracted_at) 
        from {{ source('raw', 'raw_store__categories') }}
    )
),

unnested as (
    select 
        category_json::text as category_name,
        extracted_at
    from latest_extract,
         lateral jsonb_array_elements_text(payload) as category_json
)

select
    row_number() over (order by category_name) as category_id,
    {{ capitalize_name('category_name') }} as category_name,
    extracted_at
from unnested