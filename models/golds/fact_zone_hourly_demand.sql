{{ config(materialized='table') }}

SELECT

    pu_location_id AS zone_key,

    CAST(pickup_datetime AS DATE) AS date_key,

    EXTRACT(HOUR FROM pickup_datetime) AS hour_key,

    COUNT(*) AS trip_count,

    SUM(passenger_count) AS passenger_count,

    AVG(trip_distance) AS avg_trip_distance,

    SUM(total_amount) AS total_revenue

FROM {{ ref('stg_yellow_trips') }}

WHERE is_valid_for_demand_analysis = TRUE

GROUP BY
    pu_location_id,
    CAST(pickup_datetime AS DATE),
    EXTRACT(HOUR FROM pickup_datetime)