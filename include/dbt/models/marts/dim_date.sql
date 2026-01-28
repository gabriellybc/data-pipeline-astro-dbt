{{
    config(
        materialized='table',
        tags=['marts', 'dimensional']
    )
}}

-- Dimensão Calendário
-- Gera datas de 2019 a 2030 com atributos úteis para análise temporal

with date_spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2019-01-01' as date)",
        end_date="cast('2030-12-31' as date)"
    ) }}
),

date_attributes as (
    select
        date_day::date as date_key,
        
        -- Componentes da data
        extract(year from date_day) as year,
        extract(quarter from date_day) as quarter,
        extract(month from date_day) as month,
        extract(day from date_day) as day,
        extract(week from date_day) as week_of_year,
        extract(dow from date_day) as day_of_week,
        extract(doy from date_day) as day_of_year,
        
        -- Nomes
        to_char(date_day, 'Month') as month_name,
        to_char(date_day, 'Mon') as month_name_short,
        {{ get_day_of_week_pt('date_day') }} as day_of_week_name,
        to_char(date_day, 'Dy') as day_of_week_short,
        
        -- Formatações
        to_char(date_day, 'YYYY-MM') as year_month,
        to_char(date_day, 'YYYY-Q') as year_quarter,
        
        -- Flags
        case when extract(dow from date_day) in (0, 6) then true else false end as is_weekend,
        case 
            when extract(day from date_day) = 1 then true 
            else false 
        end as is_month_start,
        case 
            when date_day = (date_trunc('month', date_day) + interval '1 month - 1 day')::date 
            then true 
            else false 
        end as is_month_end,
        
        -- Útil para análises
        date_trunc('month', date_day)::date as first_day_of_month,
        (date_trunc('month', date_day) + interval '1 month - 1 day')::date as last_day_of_month
        
    from date_spine
)

select * from date_attributes
