{{
    config(
        materialized='table',
        tags=['marts', 'dimensional']
    )
}}

-- Dimensão de Usuários
-- Versão Type 1 (sobrescreve) para usuários

with stg_users as (
    select * from {{ ref('stg_store__users') }}
),

latest_users as (
    select 
        *,
        row_number() over (partition by user_id order by extracted_at desc) as rn
    from stg_users
)

select
    user_id,
    {{ capitalize_name('first_name') }} as first_name,
    {{ capitalize_name('last_name') }} as last_name,
    {{ capitalize_name('first_name') }} || ' ' || {{ capitalize_name('last_name') }} as full_name,
    username,
    {{ validate_email('email') }} as email,
    phone,
    
    -- Endereço
    {{ capitalize_name('address_city') }} as address_city,
    {{ capitalize_name('address_street') }} as address_street,
    address_number,
    address_zipcode,
    address_geolocation_lat,
    address_geolocation_long,
    
    -- Atributos derivados
    case
        when address_city is not null then 'Completo'
        else 'Incompleto'
    end as address_completeness,
    
    extracted_at as loaded_at

from latest_users
where rn = 1
