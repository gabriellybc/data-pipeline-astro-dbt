{{
    config(
        materialized='view',
        tags=['marts', 'fact', 'scd']
    )
}}

-- Fato usando snapshots dbt para SCD Type 2
-- Point-in-time join automático

with stg_carts as (
    select * from {{ ref('stg_store__carts') }}
),

snapshot_products as (
    select * from {{ ref('snapshot_products') }}
),

snapshot_users as (
    select * from {{ ref('snapshot_users') }}
)

select
    -- Chaves (surrogate keys do snapshot)
    p.dbt_scd_id as product_scd_id,
    u.dbt_scd_id as user_scd_id,
    c.cart_date::date as date_key,
    
    -- IDs naturais
    c.cart_id,
    c.user_id,
    c.product_id,
    
    -- Métricas
    c.quantity,
    p.product_price as unit_price,
    c.quantity * p.product_price as line_total,
    p.rating_rate as product_rating,
    p.rating_count as product_review_count,
    
    -- Flags
    case when c.quantity > 1 then 1 else 0 end as is_bulk_purchase,
    case when p.product_price > 200 then 1 else 0 end as is_premium_item,
    
    -- Atributos degenerados
    c.cart_date as transaction_timestamp,
    extract(hour from c.cart_date) as transaction_hour,
    
    -- Metadados SCD
    p.dbt_valid_from as product_valid_from,
    p.dbt_valid_to as product_valid_to,
    u.dbt_valid_from as user_valid_from,
    u.dbt_valid_to as user_valid_to,
    
    c.extracted_at as loaded_at

from stg_carts as c
inner join snapshot_products as p
    on c.product_id = p.product_id
    and c.cart_date >= p.dbt_valid_from
    and (c.cart_date < coalesce(p.dbt_valid_to, '9999-12-31'::timestamp))
inner join snapshot_users as u
    on c.user_id = u.user_id
    and c.cart_date >= u.dbt_valid_from
    and (c.cart_date < coalesce(u.dbt_valid_to, '9999-12-31'::timestamp))
