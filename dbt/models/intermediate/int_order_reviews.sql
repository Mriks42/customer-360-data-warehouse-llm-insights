-- One review per order: the latest answered one.
--
-- Olist trap: 547 orders have more than one review (in 202 of them the scores differ),
-- and some review_ids cover several orders. fct_reviews keeps every (review, order) pair;
-- order-level metrics (fct_orders, the 360 mart) use this model, so an order counts once.
-- Ties on the answer time are broken by review_id, so the choice is deterministic.

select
    order_id,
    review_id,
    review_score,
    comment_title,
    comment_message,
    review_sent_date,
    answered_at,
    answered_date,
    count(*) over (partition by order_id) as reviews_on_order
from {{ ref('stg_postgres__order_reviews') }}
qualify row_number() over (
    partition by order_id order by answered_at desc, review_id desc
) = 1
