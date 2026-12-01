SELECT
    start_station_id AS station_id,
    MAX(start_station_name) AS station_name,
    ROUND(AVG(start_lat)::NUMERIC, 5) AS latitude,
    ROUND(AVG(start_lng)::NUMERIC, 5) AS longitude,
    COUNT(ride_id) AS total_departures,
    ROUND(AVG(duration_minutes)::NUMERIC, 2) AS avg_trip_duration_min
FROM {{ ref('stg_citibike_trips') }}
WHERE start_station_name IS NOT NULL
GROUP BY 1
ORDER BY total_departures DESC