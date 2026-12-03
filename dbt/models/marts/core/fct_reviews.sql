-- One row per (review_id, order_id) (99,224). Olist trap: a review_id can cover several
-- orders, and an order can have several reviews. is_order_review marks the one review per
-- order that order-level metrics use (the latest answered; see int_order_reviews).

with reviews as (

    select
        review_id, order_id, review_score, comment_title, comment_message,
        review_sent_date, answered_at, answered_date
    from {{ ref('stg_postgres__order_reviews') }}

),

chosen as (

    select order_id, review_id
    from {{ ref('int_order_reviews') }}

),

orders as (

    select order_id, customer_key, purchase_date
    from {{ ref('fct_orders') }}

)

select
    reviews.review_id,
    reviews.order_id,
    orders.customer_key,
    orders.purchase_date,
    reviews.review_score,
    reviews.review_score <= 2 as is_low_score,
    reviews.comment_title,
    reviews.comment_message,
    reviews.comment_message is not null as has_comment,
    reviews.review_sent_date,
    reviews.answered_at,
    reviews.answered_date,
    chosen.review_id is not null as is_order_review
from reviews
inner join orders on orders.order_id = reviews.order_id
left join chosen
    on chosen.order_id = reviews.order_id
    and chosen.review_id = reviews.review_id
