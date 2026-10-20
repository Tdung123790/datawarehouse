SELECT *
FROM {{ ref('stg_yellow_trips') }}
WHERE fare_amount < 0