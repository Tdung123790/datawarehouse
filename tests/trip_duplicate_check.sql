SELECT
    vendor_id,
    pickup_datetime,
    dropoff_datetime,
    pu_location_id,
    do_location_id,
    COUNT(*) AS cnt
FROM {{ ref('stg_yellow_trips') }}
GROUP BY 1,2,3,4,5
HAVING COUNT(*) > 1