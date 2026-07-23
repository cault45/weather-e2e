-- city
-- date_key

-- avg_temperature
-- max_temperature
-- min_temperature

-- avg_cloud_cover

-- total_precipitation
-- total_rainfall

-- avg_visibility

-- avg_humidity


WITH weather_aggs as (
    SELECT city,
        date_key,
        avg(temperature) as avg_temp,
        max(temperature) as max_temp,
        min(temperature) as min_temp,
        avg(cloud_cover) as avg_cloud_cover,
        sum(precipitation) as total_precipitation,
        sum(rain) as total_rainfall,
        avg(visibility) as avg_visibility,
        avg(humidity) as avg_humidity,
        avg(windspeed) as avg_windspeed,
        max(temperature) - min(temperature) as temperature_variability
    GROUP BY city, date_key
    FROM fact_weather
)
SELECT *,
    CASE WHEN avg_cloud_cover < 40
        AND total_precipitation < 1
    THEN 1
    ELSE 0
    END AS sunny_day
FROM weather_aggs
