{{ config(materialized='table') }}

SELECT
    CAST(time AS TIMESTAMP) AS weather_datetime,

    CAST("temperature_2m (°C)" AS REAL)
        AS temperature_c,

    CAST("rain (mm)" AS REAL)
        AS rain_mm,

    CAST("snowfall (cm)" AS REAL)
        AS snowfall_cm,

    CAST("precipitation (mm)" AS REAL)
        AS precipitation_mm,

    CAST("wind_speed_10m (km/h)" AS REAL)
        AS wind_speed_kmh,

    CAST("weather_code (wmo code)" AS SMALLINT)
        AS weather_code

FROM {{ source('bronze_weather', 'nyc_weather') }}