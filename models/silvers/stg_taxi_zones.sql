{{ config(materialized='table') }}

SELECT
    CAST(LocationID AS SMALLINT) AS location_id,
    TRIM(CAST(Borough AS VARCHAR)) AS borough,
    TRIM(CAST(Zone AS VARCHAR)) AS zone,
    TRIM(CAST(service_zone AS VARCHAR)) AS service_zone

FROM {{ source('bronze_zones', 'taxi_zone_lookup') }}
