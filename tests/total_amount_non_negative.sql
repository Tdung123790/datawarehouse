SELECT *
FROM {{ ref('stg_yellow_trips') }}
WHERE total_amount < 0