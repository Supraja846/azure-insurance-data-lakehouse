-- Preserve raw text so a rejected amount remains visible.
WITH parsed AS (
  SELECT *, try_cast(event_date AS date) AS dt,
         try_cast(amount AS decimal(18,2)) AS value_inr
  FROM bronze
), ranked AS (
  SELECT *,
    row_number() OVER (
      PARTITION BY kind, event_id, CASE WHEN kind='policy' THEN dt END
      ORDER BY batch, line_no
    ) AS occurrence
  FROM parsed
), checked AS (
  SELECT *,
    CASE
      WHEN kind NOT IN ('policy','claim','payment','recovery') THEN 'unknown_feed'
      WHEN trim(event_id)='' THEN 'missing_key'
      WHEN dt IS NULL OR cast(dt AS string) <> event_date THEN 'bad_date'
      WHEN kind='policy' AND (trim(product)='' OR amount<>'') THEN 'invalid_policy'
      WHEN kind<>'policy' AND (NOT (amount RLIKE '^[0-9]+([.][0-9]{1,2})?$')
            OR value_inr IS NULL OR value_inr<=0) THEN 'invalid_amount'
      WHEN occurrence>1 THEN 'duplicate_key'
    END AS issue
  FROM ranked
), linked AS (
  SELECT c.*,
    CASE WHEN c.kind='claim' AND NOT EXISTS (
      SELECT 1 FROM checked p WHERE p.kind='policy' AND p.issue IS NULL
        AND p.event_id=c.reference AND p.dt<=c.dt
    ) THEN 'missing_policy' END AS policy_issue
  FROM checked c
)
SELECT e.*, coalesce(issue,policy_issue,
  CASE WHEN kind IN ('payment','recovery') AND NOT EXISTS (
    SELECT 1 FROM linked c WHERE c.kind='claim' AND c.issue IS NULL
      AND c.policy_issue IS NULL AND c.event_id=e.reference AND c.dt<=e.dt
  ) THEN 'missing_claim' END) AS reason
FROM linked e
