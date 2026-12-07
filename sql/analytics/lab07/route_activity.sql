WITH ranked AS (
    SELECT payload AS event,
           ROW_NUMBER() OVER (
               PARTITION BY payload.event_id ORDER BY ingestion_time
           ) AS delivery_rank
    FROM ${bronze_database}.telemetry AS t
    WHERE ${telemetry_filter}
),
operators AS (
    SELECT operator_id, name
    FROM ${bronze_database}.operators
    WHERE ${registry_filter}
),
vehicles AS (
    SELECT operator_id, vehicle_id
    FROM ${bronze_database}.vehicles
    WHERE ${registry_filter}
),
routes AS (
    SELECT operator_id, route_id
    FROM ${bronze_database}.routes
    WHERE ${registry_filter}
)
SELECT o.operator_id, o.name AS operator_name, r.route_id,
       COUNT(*) AS event_count,
       CAST(ROUND(AVG(t.event.speed_kmh), 3) AS DECIMAL(24, 3)) AS average_speed_kmh
FROM ranked AS t
JOIN operators AS o ON t.event.operator_id = o.operator_id
JOIN vehicles AS v ON o.operator_id = v.operator_id AND t.event.vehicle_id = v.vehicle_id
JOIN routes AS r ON o.operator_id = r.operator_id AND t.event.route_id = r.route_id
WHERE t.delivery_rank = 1
GROUP BY o.operator_id, o.name, r.route_id
ORDER BY o.operator_id, r.route_id
