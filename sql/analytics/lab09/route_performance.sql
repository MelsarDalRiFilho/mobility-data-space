CREATE VIEW ${database}.v_route_performance AS
SELECT f.event_date, f.operator_id, o.operator_name, f.route_id, r.route_name,
    COUNT(*) AS vehicle_count,
    SUM(f.sample_count) AS sample_count,
    CAST(SUM(f.speed_sum_kmh) / NULLIF(SUM(f.sample_count), 0) AS DECIMAL(24, 6)) AS avg_speed_kmh,
    CAST(100 * SUM(f.occupancy_ratio_sum) / NULLIF(SUM(f.occupancy_sample_count), 0)
        AS DECIMAL(24, 6)) AS avg_occupancy_pct,
    SUM(f.observed_distance_km) AS observed_distance_km,
    SUM(f.observed_fuel_l) AS observed_fuel_l,
    SUM(f.observed_energy_kwh) AS observed_energy_kwh,
    CAST(SUM(f.efficiency_energy_kwh) / NULLIF(SUM(f.efficiency_distance_km), 0)
        AS DECIMAL(24, 6)) AS electric_kwh_per_km
FROM ${database}.route_activity_daily f
JOIN ${database}.dim_operator o ON o.operator_id = f.operator_id
JOIN ${database}.dim_route r ON r.operator_id = f.operator_id AND r.route_id = f.route_id
GROUP BY f.event_date, f.operator_id, o.operator_name, f.route_id, r.route_name
