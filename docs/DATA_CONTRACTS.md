# Contratos de dados

Os contratos executáveis de [telemetria](../schemas/v1/vehicle_telemetry.json), [eventos](../schemas/v1/vehicle_events.json) e [configuração](../schemas/v1/simulation_config.json) usam JSON Schema Draft 2020-12. Os datasets dos laboratórios posteriores permanecem especificados nesta página. Campos do contrato e valores enumerados são expressos em inglês.

## Message routing

```text
mobility/v1/{operator_id}/{vehicle_id}/telemetry
mobility/v1/{operator_id}/{vehicle_id}/events
mobility/v1/{operator_id}/{vehicle_id}/battery
mobility/v1/{operator_id}/{vehicle_id}/diagnostics
```

The authorized topic provides producer identity. Ingestion records `topic_operator_id`, `topic_vehicle_id`, `mqtt_topic`, and `ingestion_time` in a separate Bronze envelope around the original `payload`. Store timestamps as UTC ISO 8601 with a `Z` suffix. If the IoT rule initially provides epoch milliseconds, retain that transport value and normalize it to ISO 8601 in Silver. The producer provides `event_time`. A local simulation has no AWS ingestion timestamp.

## Common event fields

| Field | Type | Required | Semantics and validation |
| --- | --- | --- | --- |
| `event_id` | string | Yes | UUID identifying a logical event. Retransmissions retain the same ID. |
| `schema_version` | string | Yes | Exact version supported by the dataset validator, starting at `1.0.0`. |
| `event_time` | string | Yes | Time when the measured state or event occurred, UTC ISO 8601. |
| `operator_id`, `vehicle_id` | string | Yes | Non-empty registered identifiers, matching authorized topic segments when ingested. |
| `vehicle_type` | string | Yes | `bus` or `train`. |
| `propulsion_type` | string | Yes | `diesel` or `electric` in v1; the split follows the fleet configuration. |
| `route_id`, `trip_id` | string or null | During a trip | Valid route and trip for the operator; null when out of service. |

## Measurements and events

| Field | Dataset | Type and unit | Required and validation |
| --- | --- | --- | --- |
| `latitude_deg`, `longitude_deg` | vehicle_telemetry | number, decimal degrees | Required together for a valid fix. Latitude in [-90, 90], longitude in [-180, 180]. |
| `speed_kmh`, `odometer_km`, `operating_hours` | vehicle_telemetry | number, km/h, km, hours | Required, finite and non-negative. Counters are nondecreasing in event order within a counter epoch. |
| `engine_temperature_c` | vehicle_telemetry | number or null, °C | Required for diesel when the sensor is operational; range per vehicle profile. |
| `component_temperatures_c` | vehicle_diagnostics | object of numbers, °C | Optional; finite temperatures keyed by component ID. |
| `fuel_consumed_l` | vehicle_telemetry | number or null, liters | Diesel only. Cumulative volume since counter epoch, non-negative. |
| `energy_consumed_kwh` | vehicle_telemetry | number or null, kWh | Electric only when metered. Cumulative traction energy draw; recuperation is tracked separately. |
| `soc_pct`, `soh_pct` | battery_telemetry | number, % | SoC required for battery-equipped vehicles, SoH when measured. Both bounded by [0, 100]. |
| `passenger_count` | vehicle_telemetry | integer or null, passengers | Non-negative when measured; validate against vehicle capacity where available. |
| `door_state` | vehicle_telemetry | string or null | `open` or `closed` when measured; moving with doors open is an anomaly. |
| `diagnostic_codes` | vehicle_diagnostics | array of strings | Required, empty list when no codes are present; codes and namespace defined per system. |
| `event_type`, `severity`, `fault_code` | vehicle_events | strings | Type and severity required. Fault code required for fault events. |

Null denotes an unavailable or inapplicable measurement, never a numeric zero. Counter resets require an explicit epoch or reset event before computing deltas. Quarantine malformed records and contract violations with error code, original source and processing run. Treat operational anomalies that satisfy the contract as business signals. Late and out-of-order records retain their original event time. Use deterministic conflict handling and deduplicate by logical event ID before KPI aggregation.

## Dataset inventory

| Dataset | Grain or business key | Subject |
| --- | --- | --- |
| `vehicle_telemetry` | One vehicle sample per `event_id` | Location, movement, consumption and occupancy |
| `vehicle_events` | One event per `event_id` | Operational events and faults |
| `battery_telemetry` | One battery sample per `event_id` | State of charge and state of health |
| `vehicle_diagnostics` | One report per `event_id` | Diagnostic codes and component measurements |
| `vehicles` | `operator_id`, `vehicle_id` | Fleet type, propulsion, capacity |
| `operators` | `operator_id` | Transport operator registry |
| `routes` | `operator_id`, `route_id` | Route registry |
| `stops` | `feed_id`, `stop_id` | Stop coordinates and GTFS mapping |
| `trips` | `feed_id`, `trip_id`, `service_date` | Scheduled trips and route references |
| `maintenance_orders` | `operator_id`, `maintenance_order_id` | Work orders, vehicle, status, cost and repair timestamps |
| `energy_prices` | Supplier, tariff, effective interval | Currency per kWh, validity and applicable geography |
| `weather` | Source, location, observation time | Contextual observations with explicit measurement units |

Version schemas by dataset and contract version. Evaluate backward compatibility for additive changes and use a new major version for incompatible semantics. Represent cross-reference keys and effective timestamps in the schemas before exposing each dataset.

## Local delivery metadata

Each NDJSON line contains the `dataset`, `mqtt_topic`, UTC `sent_time`, `is_duplicate`, `validation_errors`, and `payload`. The dataset schema validates `payload`. An empty `validation_errors` array means the payload passed validation. A duplicate keeps the original payload and event ID and has a later simulated send time. The current fault generator uses `event_type=fault` and `severity=warning` or `critical`.

O [LAB 02](labs/LAB_02.md) documenta a configuração externa, a reprodução e os parâmetros para gerar atrasos, duplicatas e registros inválidos.

## MQTT transport v1

Publish the validated `payload` as UTF-8 JSON directly to its matching `mqtt_topic`. The receiver can correlate the topic and `event_id` with the simulated delivery. Use MQTT 5 with QoS 1, clean start and retain disabled in the LAB 03 verification. A retransmission may carry the same `event_id` and payload. The exercise caps application payloads at 5,000 bytes. The connection uses TLS with the AWS IoT ATS endpoint and an individual X.509 client certificate. [LAB 03](labs/LAB_03.md)
