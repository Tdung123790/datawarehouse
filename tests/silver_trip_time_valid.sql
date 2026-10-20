SELECT *
FROM {{ ref('stg_yellow_trips') }}
WHERE dropoff_datetime <= pickup_datetime