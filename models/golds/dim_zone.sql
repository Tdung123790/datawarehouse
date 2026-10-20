{{ config(materialized='table') }}

SELECT
    location_id AS zone_key,

    borough,
    zone,
    service_zone

FROM {{ ref('stg_taxi_zones') }}