SELECT *
FROM {{ ref('stg_yellow_trips') }}
WHERE trip_distance < 0