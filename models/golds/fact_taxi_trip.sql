{{ config(materialized='table') }}

SELECT

    CAST(pickup_datetime AS DATE) AS date_key,

    EXTRACT(HOUR FROM pickup_datetime) AS hour_key,

    pu_location_id,
    do_location_id,

    payment_type,

    vendor_id,

    passenger_count,
    trip_distance,

    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount,

    congestion_surcharge,
    cbd_congestion_fee,

    fare_validity_flag,
    is_valid_for_demand_analysis,
    is_valid_for_revenue_analysis

FROM {{ ref('stg_yellow_trips') }}

WHERE is_valid_trip_time = TRUE