-- One row per (review_id, order_id), the latest answered version.
--
-- Olist traps: some review_ids appear on several orders (one review covering more than one
-- order), and some orders have more than one review. Both are kept here; the grain is the
-- pair. intermediate/int_order_reviews picks one review per order.

with source as (

    select
        review_id,
        order_id,
        review_score,
        review_comment_title,
        review_comment_message,
        review_creation_date,
        review_answer_timestamp,
        _loaded_at
    from {{ source('postgres', 'postgres_order_reviews') }}
    qualify row_number() over (
        partition by review_id, order_id
        order by review_answer_timestamp desc, _loaded_at desc
    ) = 1

)

select
    review_id,
    order_id,
    review_score,
    nullif(trim(review_comment_title), '') as comment_title,
    nullif(trim(review_comment_message), '') as comment_message,
    -- The survey is sent at midnight (a date); the answer has a time.
    cast(review_creation_date as date) as review_sent_date,
    {{ local_to_utc('review_answer_timestamp') }} as answered_at,
    cast(review_answer_timestamp as date) as answered_date
from source
