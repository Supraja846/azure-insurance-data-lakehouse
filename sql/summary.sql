SELECT date_format(loss_date,'yyyy-MM') AS loss_month, product,
       count(*) AS claims, sum(incurred) AS incurred,
       sum(paid) AS paid, sum(recovered) AS recovered,
       sum(incurred-paid) AS outstanding, sum(paid-recovered) AS net_paid
FROM claims GROUP BY date_format(loss_date,'yyyy-MM'), product
