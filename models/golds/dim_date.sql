{{ config(materialized='table') }}

SELECT DISTINCT

    CAST(
        STRFTIME(
            CAST(pickup_datetime AS DATE),
            '%Y%m%d'
        )
        AS INTEGER
    ) AS date_sk,

    CAST(pickup_datetime AS DATE) AS date_key,

    EXTRACT(YEAR FROM pickup_datetime) AS year,
    EXTRACT(MONTH FROM pickup_datetime) AS month,
    EXTRACT(DAY FROM pickup_datetime) AS day,

    DAYNAME(pickup_datetime) AS day_name

FROM {{ ref('stg_yellow_trips') }}