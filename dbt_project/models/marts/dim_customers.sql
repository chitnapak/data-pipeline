{{
    config(
        materialized='table',
        cluster_by=['customer_state', 'customer_city']
    )
}}

with orders as (
    select
        customer_unique_id,
        customer_city,
        customer_state,
        customer_zip_code_prefix,
        order_id,
        order_date,
        order_purchase_ts_utc,
        order_total_value,
        order_status
    from {{ ref('fct_orders') }}
    where order_date >= date('2016-01-01')
),

latest_location as (
    select
        customer_unique_id,
        customer_city,
        customer_state,
        customer_zip_code_prefix
    from orders
    qualify row_number() over (
        partition by customer_unique_id
        order by order_purchase_ts_utc desc, order_id desc
    ) = 1
),

customer_metrics as (
    select
        customer_unique_id,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        count(distinct order_id) as lifetime_orders,
        countif(order_status = 'delivered') as delivered_orders,
        round(sum(order_total_value), 2) as lifetime_revenue
    from orders
    group by customer_unique_id
)

select
    m.customer_unique_id,
    l.customer_zip_code_prefix,
    l.customer_city,
    l.customer_state,
    m.first_order_date,
    m.last_order_date,
    m.lifetime_orders,
    m.delivered_orders,
    m.lifetime_revenue
from customer_metrics as m
left join latest_location as l
    on m.customer_unique_id = l.customer_unique_id
