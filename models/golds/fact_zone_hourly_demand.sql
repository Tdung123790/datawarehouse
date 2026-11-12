{{ config(materialized='table') }}

SELECT

    dz.zone_sk,

    dd.date_sk,

    dt.time_sk,

    COUNT(*) AS trip_count,

    SUM(trip.passenger_count) AS passenger_count,

    AVG(trip.trip_distance) AS avg_trip_distance,

    SUM(trip.total_amount) AS total_revenue

FROM {{ ref('stg_yellow_trips') }} trip

LEFT JOIN {{ ref('dim_zone') }} dz
    ON trip.pu_location_id = dz.zone_id

LEFT JOIN {{ ref('dim_date') }} dd
    ON CAST(trip.pickup_datetime AS DATE)
        = dd.date_key

LEFT JOIN {{ ref('dim_time') }} dt
    ON EXTRACT(HOUR FROM trip.pickup_datetime)
        = dt.time_sk

WHERE trip.is_valid_for_demand_analysis = TRUE

GROUP BY
    dz.zone_sk,
    dd.date_sk,
    dt.time_sk