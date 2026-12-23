-- Ensures no order has a negative total value, item price, or freight total.
select
    order_id,
    order_date,
    items_price_total,
    freight_total,
    order_total_value
from {{ ref('fct_orders') }}
where order_date >= date('2016-01-01')
  and (
      order_total_value < 0
      or items_price_total < 0
      or freight_total < 0
  )
