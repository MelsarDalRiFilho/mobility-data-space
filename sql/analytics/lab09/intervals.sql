WITH counted AS (
    SELECT *,
        COUNT(*) OVER (PARTITION BY operator_id, vehicle_id, event_date, event_time) AS timestamp_count,
        CAST(odometer_km AS DECIMAL(24, 6)) AS distance_counter,
        CAST(fuel_consumed_l AS DECIMAL(24, 6)) AS fuel_counter,
        CAST(energy_consumed_kwh AS DECIMAL(24, 6)) AS energy_counter
    FROM gold_silver_telemetry
), ordered AS (
    SELECT *,
        LAG(event_time) OVER vehicle_day AS prior_time,
        LAG(timestamp_count) OVER vehicle_day AS prior_timestamp_count,
        LAG(route_id) OVER vehicle_day AS prior_route,
        LAG(trip_id) OVER vehicle_day AS prior_trip,
        LAG(distance_counter) OVER vehicle_day AS prior_distance,
        LAG(fuel_counter) OVER vehicle_day AS prior_fuel,
        LAG(energy_counter) OVER vehicle_day AS prior_energy,
        LAG(operating_hours) OVER vehicle_day AS prior_operating_hours
    FROM counted
    WINDOW vehicle_day AS (PARTITION BY operator_id, vehicle_id, event_date ORDER BY event_time, event_id)
), eligible AS (
    SELECT *,
        COALESCE(
            timestamp_count = 1 AND prior_timestamp_count = 1
            AND unix_micros(event_time) - unix_micros(prior_time) BETWEEN 1 AND 30000000
            AND COALESCE(distance_counter >= prior_distance, TRUE)
            AND COALESCE(fuel_counter >= prior_fuel, TRUE)
            AND COALESCE(energy_counter >= prior_energy, TRUE)
            AND COALESCE(operating_hours >= prior_operating_hours, TRUE),
            FALSE
        ) AS interval_valid
    FROM ordered
)
SELECT event_date, operator_id, vehicle_id, route_id, speed_kmh,
    CAST(passenger_count / vehicle_capacity AS DECIMAL(24, 9)) AS occupancy_ratio,
    interval_valid,
    interval_valid AND COALESCE(route_id = prior_route AND trip_id = prior_trip, FALSE) AS route_interval_valid,
    distance_counter - prior_distance AS distance_km,
    fuel_counter - prior_fuel AS fuel_l,
    energy_counter - prior_energy AS energy_kwh
FROM eligible
