{{ config(materialized='table') }}

SELECT

    d.date_sk,

    t.time_sk,

    puz.zone_sk AS pickup_zone_sk,

    doz.zone_sk AS dropoff_zone_sk,

    p.payment_sk,

    trip.vendor_id,

    trip.passenger_count,
    trip.trip_distance,

    trip.fare_amount,
    trip.tip_amount,
    trip.tolls_amount,
    trip.total_amount,

    trip.congestion_surcharge,
    trip.cbd_congestion_fee,

    trip.fare_validity_flag,
    trip.is_valid_for_demand_analysis,
    trip.is_valid_for_revenue_analysis

FROM {{ ref('stg_yellow_trips') }} trip

LEFT JOIN {{ ref('dim_date') }} d
    ON CAST(trip.pickup_datetime AS DATE)
       = d.date_key

LEFT JOIN {{ ref('dim_time') }} t
    ON EXTRACT(HOUR FROM trip.pickup_datetime)
       = t.time_sk

LEFT JOIN {{ ref('dim_zone') }} puz
    ON trip.pu_location_id
       = pu.zone_id

LEFT JOIN {{ ref('dim_zone') }} doz
    ON trip.do_location_id
       = do.zone_id

LEFT JOIN {{ ref('dim_payment') }} p
    ON trip.payment_type
       = p.payment_type

WHERE trip.is_valid_trip_time = TRUE