WITH source AS (
    SELECT * FROM {{ source('raw_citibike', 'trips') }}
),

cleaned AS (
    SELECT
        ride_id,
        rideable_type,
        CAST(started_at AS TIMESTAMP) AS started_at,
        CAST(ended_at AS TIMESTAMP) AS ended_at,
        EXTRACT(EPOCH FROM (CAST(ended_at AS TIMESTAMP) - CAST(started_at AS TIMESTAMP))) / 60.0 AS duration_minutes,
        start_station_name,
        start_station_id,
        end_station_name,
        end_station_id,
        CAST(start_lat AS DOUBLE PRECISION) AS start_lat,
        CAST(start_lng AS DOUBLE PRECISION) AS start_lng,
        CAST(end_lat AS DOUBLE PRECISION) AS end_lat,
        CAST(end_lng AS DOUBLE PRECISION) AS end_lng,
        member_casual AS user_type
    FROM source
    WHERE ride_id IS NOT NULL
      AND started_at IS NOT NULL
      AND ended_at IS NOT NULL
)

SELECT *
FROM cleaned
WHERE duration_minutes >= 1
  AND duration_minutes <= 1440