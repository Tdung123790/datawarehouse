{{ config(materialized='table') }}

SELECT

    ROW_NUMBER() OVER (
        ORDER BY payment_type
    ) AS payment_sk,

    payment_type,

    CASE payment_type
        WHEN 0 THEN 'Flex Fare'
        WHEN 1 THEN 'Credit Card'
        WHEN 2 THEN 'Cash'
        WHEN 3 THEN 'No Charge'
        WHEN 4 THEN 'Dispute'
        WHEN 5 THEN 'Unknown'
        WHEN 6 THEN 'Voided Trip'
    END AS payment_description

FROM (
    SELECT DISTINCT payment_type
    FROM {{ ref('stg_yellow_trips') }}
)