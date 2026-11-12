{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (
        ORDER BY location_id
    ) AS zone_sk,

    location_id AS zone_id,

    borough,
    zone,
    service_zone

FROM {{ ref('stg_taxi_zones') }}