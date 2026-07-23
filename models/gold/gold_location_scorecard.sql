-- city
-- month
-- avg_temp
-- max_temp
-- total_rainfall
-- rain_days
-- sunny_days
-- temperature_variability

-- wettest_city_rank
-- warmest_city_rank
-- most_stable_weather_rank

WITH weather_aggs as (
    SELECT city,
        month,
        avg(temperature) as avg_temp,
        max(temperature) as max_temp,
        sum(rain) as total_rainfall,
        count()
        max(temperature) - min(temperature) as temperature_variability
)
