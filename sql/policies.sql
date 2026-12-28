SELECT event_id AS policy_id, product, dt AS valid_from,
       lead(dt) OVER (PARTITION BY event_id ORDER BY dt) AS valid_to
FROM accepted WHERE kind='policy'
