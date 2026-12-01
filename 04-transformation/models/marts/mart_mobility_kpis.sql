SELECT
    DATE(started_at) AS trip_date,
    EXTRACT(DOW FROM started_at) AS day_of_week,
    EXTRACT(HOUR FROM started_at) AS hour_of_day,
    rideable_type,
    user_type,
    COUNT(ride_id) AS total_trips,
    ROUND(AVG(duration_minutes)::NUMERIC, 2) AS avg_duration_minutes,
    ROUND(SUM(duration_minutes)::NUMERIC, 2) AS total_duration_minutes
FROM {{ ref('stg_citibike_trips') }}
GROUP BY 1, 2, 3, 4, 5