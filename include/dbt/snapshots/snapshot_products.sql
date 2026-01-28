{% snapshot snapshot_products %}

{{
    config(
      target_schema='snapshots',
      unique_key='product_id',
      strategy='timestamp',
      updated_at='loaded_at',
      invalidate_hard_deletes=True,
    )
}}

select
    product_id,
    product_name,
    product_description,
    product_price,
    category_name,
    image_url,
    rating_rate,
    rating_count,
    price_range,
    popularity_level,
    loaded_at

from {{ ref('dim_products') }}

{% endsnapshot %}
