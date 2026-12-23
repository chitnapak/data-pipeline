{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'order_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        cluster_by=['customer_unique_id', 'order_status'],
        require_partition_filter=true
    )
}}

with staged as (
    select *
    from {{ ref('stg_orders') }}
    where order_date = cast('{{ var("target_date") }}' as date)
)

select
    order_id,
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    order_status,
    order_date,
    order_purchase_ts_utc,
    order_approved_ts_utc,
    order_delivered_carrier_ts_utc,
    order_delivered_customer_ts_utc,
    order_estimated_delivery_ts_utc,
    item_count,
    items_price_total,
    freight_total,
    order_total_value,
    payment_total_value,
    payment_installments_max,
    timestamp_diff(
        order_delivered_customer_ts_utc,
        order_purchase_ts_utc,
        hour
    ) as delivery_hours,
    order_status = 'delivered'
    and order_delivered_customer_ts_utc > order_estimated_delivery_ts_utc as is_late_delivery,
    ingested_at
from staged
