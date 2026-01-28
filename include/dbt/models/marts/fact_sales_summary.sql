{{
    config(
        materialized='table',
        tags=['marts', 'fact', 'aggregate']
    )
}}

-- Fato Agregado - Resumo de Vendas
-- Grain: Uma linha por combinação de data, usuário e produto

with fact_cart_items as (
    select * from {{ ref('fact_cart_items') }}
)

select
    date_key,
    user_id,
    product_id,
    
    -- Métricas agregadas
    count(distinct cart_id) as total_carts,
    sum(quantity) as total_quantity,
    sum(line_total) as total_revenue,
    avg(unit_price) as avg_unit_price,
    
    -- Agregações de flags
    sum(is_bulk_purchase) as bulk_purchase_count,
    sum(is_premium_item) as premium_item_count,
    
    -- Timestamps
    min(transaction_timestamp) as first_purchase,
    max(transaction_timestamp) as last_purchase,
    max(loaded_at) as loaded_at

from fact_cart_items
group by 
    date_key,
    user_id,
    product_id
