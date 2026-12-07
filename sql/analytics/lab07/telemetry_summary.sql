SELECT COUNT(*) AS deliveries, COUNT(DISTINCT event_id) AS unique_events,
       COUNT(*) - COUNT(DISTINCT event_id) AS duplicates,
       CAST(ROUND(SUM(speed_kmh), 3) AS DECIMAL(24, 3)) AS speed_sum
FROM (
    ${projection}
) AS readings
