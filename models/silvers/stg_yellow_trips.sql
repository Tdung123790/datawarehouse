{{ config(materialized='table') }}

SELECT
    CAST(VendorID AS TINYINT) AS vendor_id,

    CAST(tpep_pickup_datetime AS TIMESTAMP)
        AS pickup_datetime,

    CAST(tpep_dropoff_datetime AS TIMESTAMP)
        AS dropoff_datetime,

    CAST(COALESCE(passenger_count, 1) AS TINYINT)
        AS passenger_count,

    CAST(trip_distance AS REAL)
        AS trip_distance,

    CAST(RatecodeID AS TINYINT)
        AS ratecode_id,

    CAST(PULocationID AS SMALLINT)
        AS pu_location_id,

    CAST(DOLocationID AS SMALLINT)
        AS do_location_id,

    CAST(payment_type AS TINYINT)
        AS payment_type,

    CAST(fare_amount AS DECIMAL(10, 2))
        AS fare_amount,

    CAST(tip_amount AS DECIMAL(10, 2))
        AS tip_amount,

    CAST(tolls_amount AS DECIMAL(10, 2))
        AS tolls_amount,

    CAST(total_amount AS DECIMAL(10, 2))
        AS total_amount,

    CAST(congestion_surcharge AS DECIMAL(8, 2))
        AS congestion_surcharge,

    CAST(
        COALESCE(cbd_congestion_fee, 0.0)
        AS DECIMAL(8, 2)
    ) AS cbd_congestion_fee,

    ----------------------------------------------------
    -- DQ FLAGS
    ----------------------------------------------------

    CASE
        WHEN tpep_dropoff_datetime > tpep_pickup_datetime
        THEN TRUE
        ELSE FALSE
    END AS is_valid_trip_time,

    CASE
        WHEN fare_amount < 0
             AND payment_type IN (3, 4, 6)
        THEN 'adjustment_or_dispute'

        WHEN fare_amount < 0
             AND payment_type IN (1, 2)
        THEN 'suspicious_negative'

        WHEN fare_amount < 0
        THEN 'negative_other'

        ELSE 'valid'
    END AS fare_validity_flag,

    CASE
        WHEN tpep_dropoff_datetime > tpep_pickup_datetime
        THEN TRUE
        ELSE FALSE
    END AS is_valid_for_demand_analysis,

    CASE
        WHEN tpep_dropoff_datetime > tpep_pickup_datetime
             AND NOT (
                 fare_amount < 0
                 AND payment_type IN (1, 2)
             )
        THEN TRUE
        ELSE FALSE
    END AS is_valid_for_revenue_analysis

FROM {{ source('bronze_taxi', 'yellow_tripdata') }}