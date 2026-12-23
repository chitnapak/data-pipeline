with source as (
    select *
    from {{ source('olist_raw', 'raw_orders') }}
    where order_date = cast('{{ var("target_date") }}' as date)
),

cleaned as (
    select
        cast(order_id as string) as order_id,
        cast(customer_id as string) as customer_id,
        cast(customer_unique_id as string) as customer_unique_id,
        cast(customer_zip_code_prefix as string) as customer_zip_code_prefix,
        lower(trim(cast(customer_city as string))) as customer_city,
        upper(trim(cast(customer_state as string))) as customer_state,
        lower(trim(cast(order_status as string))) as order_status,

        -- Olist source timestamps are naive America/Sao_Paulo local time; normalize to UTC
        timestamp(
            safe_cast(order_purchase_timestamp as datetime),
            'America/Sao_Paulo'
        ) as order_purchase_ts_utc,
        timestamp(
            safe_cast(order_approved_at as datetime),
            'America/Sao_Paulo'
        ) as order_approved_ts_utc,
        timestamp(
            safe_cast(order_delivered_carrier_date as datetime),
            'America/Sao_Paulo'
        ) as order_delivered_carrier_ts_utc,
        timestamp(
            safe_cast(order_delivered_customer_date as datetime),
            'America/Sao_Paulo'
        ) as order_delivered_customer_ts_utc,
        timestamp(
            safe_cast(order_estimated_delivery_date as datetime),
            'America/Sao_Paulo'
        ) as order_estimated_delivery_ts_utc,

        coalesce(cast(item_count as int64), 0) as item_count,
        round(coalesce(cast(items_price_total as numeric), 0), 2) as items_price_total,
        round(coalesce(cast(freight_total as numeric), 0), 2) as freight_total,
        round(coalesce(cast(order_total_value as numeric), 0), 2) as order_total_value,
        round(coalesce(cast(payment_total_value as numeric), 0), 2) as payment_total_value,
        coalesce(cast(payment_installments_max as int64), 0) as payment_installments_max,

        cast(order_date as date) as order_date,
        cast(ingested_at as timestamp) as ingested_at
    from source
)

select *
from cleaned
qualify row_number() over (
    partition by order_id
    order by ingested_at desc, order_purchase_ts_utc desc
) = 1
