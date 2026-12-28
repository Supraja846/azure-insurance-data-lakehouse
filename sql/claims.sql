-- Aggregate each child stream before the join to avoid multiplying payments.
WITH cash AS (
  SELECT reference,
    sum(CASE WHEN kind='payment' THEN value_inr ELSE 0 END) AS paid,
    sum(CASE WHEN kind='recovery' THEN value_inr ELSE 0 END) AS recovered
  FROM accepted WHERE kind IN ('payment','recovery') GROUP BY reference
)
SELECT c.event_id AS claim_id, p.policy_id, p.product, c.dt AS loss_date,
       c.value_inr AS incurred, coalesce(t.paid,0) AS paid,
       coalesce(t.recovered,0) AS recovered
FROM accepted c JOIN policies p
  ON c.reference=p.policy_id AND c.dt>=p.valid_from
    AND (p.valid_to IS NULL OR c.dt<p.valid_to)
LEFT JOIN cash t ON t.reference=c.event_id
WHERE c.kind='claim'
