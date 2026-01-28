-- Staging: normalização JSONB → relacional
-- Filtra última extração (estado atual)
-- SEM transformações de negócio (macros ficam em marts)

with source_data as (
    select 
        payload,
        extracted_at
    from {{ source('raw', 'raw_store__users') }}
    where extracted_at = (
        select max(extracted_at)
        from {{ source('raw', 'raw_store__users') }}
    )
),

unnested as (
    select
        (user_json->>'id')::int as user_id,
        user_json->>'username' as username,
        user_json->>'email' as email,
        user_json->'name'->>'firstname' as first_name,
        user_json->'name'->>'lastname' as last_name,
        user_json->>'phone' as phone,
        user_json->'address'->>'street' as address_street,
        user_json->'address'->>'number' as address_number,
        user_json->'address'->>'city' as address_city,
        user_json->'address'->>'zipcode' as address_zipcode,
        (user_json->'address'->'geolocation'->>'lat')::numeric(10,7) as address_geolocation_lat,
        (user_json->'address'->'geolocation'->>'long')::numeric(10,7) as address_geolocation_long,
        (user_json->>'__v')::int as version,
        extracted_at
    from source_data,
         lateral jsonb_array_elements(payload) as user_json
)

select
    user_id,
    username,
    email,
    first_name,
    last_name,
    phone,
    address_street,
    address_number,
    address_city,
    address_zipcode,
    address_geolocation_lat,
    address_geolocation_long,
    version,
    extracted_at
from unnested