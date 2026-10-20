{{ config(materialized='table') }}

SELECT DISTINCT
    CAST(pickup_datetime AS DATE) AS date_key,

    EXTRACT(YEAR FROM pickup_datetime) AS year,
    EXTRACT(MONTH FROM pickup_datetime) AS month,
    EXTRACT(DAY FROM pickup_datetime) AS day,

    DAYNAME(pickup_datetime) AS day_name,

    CASE
        WHEN EXTRACT(MONTH FROM pickup_datetime) IN (12,1,2)
        THEN 'Winter'

        WHEN EXTRACT(MONTH FROM pickup_datetime) IN (3,4,5)
        THEN 'Spring'

        WHEN EXTRACT(MONTH FROM pickup_datetime) IN (6,7,8)
        THEN 'Summer'

        ELSE 'Fall'
    END AS season

FROM {{ ref('stg_yellow_trips') }}