{{
    config(
        materialized='table',
        tags=['marts', 'fact']
    )
}}

-- Fato de Itens de Carrinho
-- Grain: Uma linha por item em cada carrinho

with stg_carts as (
    select * from {{ ref('stg_store__carts') }}
),

dim_products as (
    select * from {{ ref('dim_products') }}
),

dim_users as (
    select * from {{ ref('dim_users') }}
)

select
    -- Chaves
    c.cart_id,
    c.user_id,
    c.product_id,
    c.cart_date::date as date_key,
    
    -- Métricas aditivas
    c.quantity,
    p.product_price as unit_price,
    c.quantity * p.product_price as line_total,
    
    -- Métricas semi-aditivas (snapshot)
    p.rating_rate as product_rating,
    p.rating_count as product_review_count,
    
    -- Flags binários (para agregações)
    case when c.quantity > 1 then 1 else 0 end as is_bulk_purchase,
    case when p.product_price > 200 then 1 else 0 end as is_premium_item,
    
    -- Atributos degenerados (do carrinho)
    c.cart_date as transaction_timestamp,
    extract(hour from c.cart_date) as transaction_hour,
    
    -- Metadados
    c.extracted_at as loaded_at

from stg_carts as c
inner join dim_products as p
    on c.product_id = p.product_id
inner join dim_users as u
    on c.user_id = u.user_id
