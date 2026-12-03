-- Olist trap: payments vs item price + freight. Returns every order whose payments differ
-- from its items for no known reason (status 'mismatch' in int_order_payment_reconciliation).
--
-- Known reasons are not failures: card installment interest, orders paid but never filled
-- (no items). On the full data, 54 orders (0.05%) differ by small amounts with no visible
-- reason. Policy: warn on any (visible on every build), fail above 100 (about 0.1% of
-- orders), which would mean a pipeline bug, not Olist's own noise.
{{ config(severity='error', warn_if='>0', error_if='>100') }}

select
    order_id,
    order_status,
    items_total_brl,
    paid_brl,
    difference_brl,
    max_installments,
    used_voucher
from {{ ref('int_order_payment_reconciliation') }}
where reconciliation_status = 'mismatch'
