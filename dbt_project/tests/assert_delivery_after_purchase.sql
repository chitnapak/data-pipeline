-- Ensures delivered orders do not record a delivery timestamp earlier than purchase timestamp.
select
    order_id,
    order_date,
    order_purchase_ts_utc,
    order_delivered_customer_ts_utc
from {{ ref('fct_orders') }}
where order_date >= date('2016-01-01')
  and order_delivered_customer_ts_utc is not null
  and order_delivered_customer_ts_utc < order_purchase_ts_utc
