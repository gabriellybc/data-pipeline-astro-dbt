{{
    config(
        materialized='table',
        tags=['marts', 'dimensional']
    )
}}

-- Dimensão de Produtos
-- Versão Type 1 (sobrescreve) para produtos

with stg_products as (
    select * from {{ ref('stg_store__products') }}
),

latest_products as (
    select 
        product_id,
        title,
        description,
        price,
        category,
        image_url,
        rating_rate,
        rating_count,
        extracted_at,
        row_number() over (partition by product_id order by extracted_at desc) as rn
    from stg_products
)

select
    product_id,
    {{ capitalize_name('title') }} as product_name,
    description as product_description,
    price as product_price,
    {{ capitalize_name('category') }} as category_name,
    image_url,
    rating_rate,
    rating_count,
    
    -- Atributos derivados
    case
        when price < 50 then 'Baixo'
        when price between 50 and 200 then 'Médio'
        when price > 200 then 'Alto'
        else 'Não classificado'
    end as price_range,
    
    case
        when rating_count >= 100 then 'Alta'
        when rating_count between 50 and 99 then 'Média'
        when rating_count < 50 then 'Baixa'
        else 'Sem avaliações'
    end as popularity_level,
    
    extracted_at as loaded_at

from latest_products
where rn = 1
