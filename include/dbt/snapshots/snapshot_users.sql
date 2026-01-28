{% snapshot snapshot_users %}

{{
    config(
      target_schema='snapshots',
      unique_key='user_id',
      strategy='timestamp',
      updated_at='loaded_at',
      invalidate_hard_deletes=True,
    )
}}

select
    user_id,
    first_name,
    last_name,
    full_name,
    username,
    email,
    phone,
    address_city,
    address_street,
    address_number,
    address_zipcode,
    address_geolocation_lat,
    address_geolocation_long,
    address_completeness,
    loaded_at

from {{ ref('dim_users') }}

{% endsnapshot %}
