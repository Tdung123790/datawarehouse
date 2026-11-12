{{ config(materialized='table') }}

SELECT DISTINCT

    EXTRACT(HOUR FROM pickup_datetime)
        AS time_sk,

    EXTRACT(HOUR FROM pickup_datetime)
        AS hour_of_day,

    CASE
        WHEN EXTRACT(HOUR FROM pickup_datetime)
                BETWEEN 6 AND 11
        THEN 'Morning'

        WHEN EXTRACT(HOUR FROM pickup_datetime)
                BETWEEN 12 AND 17
        THEN 'Afternoon'

        WHEN EXTRACT(HOUR FROM pickup_datetime)
                BETWEEN 18 AND 21
        THEN 'Evening'

        ELSE 'Night'
    END AS time_bucket

FROM {{ ref('stg_yellow_trips') }}