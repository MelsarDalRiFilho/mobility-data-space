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

## Bronze telemetry envelope v1

The Lab 04 IoT rule emits the following JSON object for the authorized telemetry topics. Firehose stores it as UTF-8 NDJSON in GZIP with one LF after each record.

| Field | Type | Meaning |
| --- | --- | --- |
| `mqtt_topic` | string | The MQTT topic observed by the IoT Rules Engine. |
| `topic_operator_id` | string | Segment 3 of the observed topic. |
| `topic_vehicle_id` | string | Segment 4 of the observed topic. |
| `ingestion_time` | integer | UTC Unix epoch time in milliseconds generated by IoT SQL. |
| `payload` | object | Original telemetry fields with the semantics of `vehicle_telemetry` v1. The JSON serialization may differ from the MQTT bytes. |

Duplicates retain their logical `payload.event_id`. Replay and reconciliation use that identifier with the topic and payload. The S3 path reflects the arrival of the oldest record in the object at Firehose. [LAB 04](labs/LAB_04.md)

## Bronze batch and replay manifest v1

Registry CSVs are UTF-8 with a header. Keys are `operator_id` for operators, `(operator_id, vehicle_id)` for vehicles, and `(operator_id, route_id)` for routes. The vehicle capacity field counts passengers. The GTFS Schedule file is a ZIP containing the original feed files.

| Field | Type | Meaning |
| --- | --- | --- |
| `schema_version` | string | Manifest version, `1.0.0`. |
| `bucket` | string | Source and destination S3 bucket. |
| `batch_id` | string | Between 6 and 24 lowercase ASCII letters or digits. |
| `ingestion_date` | string | UTC batch preparation date, `YYYY-MM-DD`. |
| `objects` | array | One entry per source object, with unique keys. |
| `objects[].dataset` | string | `telemetry`, `operators`, `vehicles`, `routes` or `gtfs`. |
| `objects[].source` | string | Input file name for batch datasets, or `lab04-firehose` for telemetry. |
| `objects[].key` | string | Full bucket-relative storage key. |
| `objects[].size_bytes` | integer | Size in bytes as stored, including compression where applicable. |
| `objects[].sha256` | string | Lowercase hexadecimal SHA-256 of the stored bytes. |

The manifest contains at least one telemetry object plus one object per batch dataset, with a combined limit of 20 objects and 5 MiB in Lab 05. Telemetry duplicates remain in the original GZIP files. Batch and manifest keys are write-once in the lab workflow. [LAB 05](labs/LAB_05.md)

## Bronze Glue catalog v1

The contract database exposes external tables `telemetry`, `operators`, `vehicles`, and `routes`. The manifest supplies the exact partition values and locations. Telemetry partitions are `(arrival_date, hour)` and registry partitions are `(ingestion_date, batch_id)`, in that order. All partition values are strings.

The telemetry table uses the Hive JSON SerDe. The ingestion timestamp is `bigint` and the original event timestamp is a UTC string inside the `payload` struct. Registry tables use OpenCSVSerde and skip one header line per file. The `vehicles.capacity` column is an integer. [Catalog contract and operations](labs/LAB_06.md) · [ADR 0004](decisions/0004-bronze-catalog-contract.md)

## Silver telemetry and quarantine v1

`vehicle_telemetry` stores one row per `event_id` within a run-scoped batch. Preserve the v1 payload fields, map timestamps `event_time` and `ingestion_time` to UTC timestamp columns, map numeric measurements to double and passenger count to bigint. Enrich with `operator_name`, `route_name` (nullable), and `vehicle_capacity` (integer). `ingestion_lag_ms` is a signed bigint computed from the original times. Keep `mqtt_topic`, `source_key`, `source_line` (one-based bigint), `batch_id`, and `run_id` for provenance. Partition Snappy Parquet by the UTC date of `event_time`. The external table uses `event_date` as a string partition key.

Rejected rows preserve `source_key`, `source_line`, `raw_record`, `event_id` when available, `batch_id`, `run_id`, and one `error_code`. Codes are `MALFORMED_JSON`, `INVALID_ENVELOPE`, `INVALID_PAYLOAD`, `CONFLICTING_EVENT_ID`, `UNKNOWN_OPERATOR`, `UNKNOWN_VEHICLE`, `VEHICLE_MISMATCH`, `UNKNOWN_ROUTE`, and `CAPACITY_EXCEEDED`. Exact duplicates are counted separately. Preserve valid business anomalies for downstream analysis. The batch does not compute counter deltas or discard records based on a lateness window. [Lab 08](labs/LAB_08.md)

## Gold fleet and route performance v1

`fleet_daily_kpi` has grain `(event_date, operator_id, vehicle_id)`. `route_activity_daily` adds nullable `route_id`. `dim_operator`, `dim_vehicle` and `dim_route` represent stable attributes observed in the input snapshot. Fact partitions use string `event_date` in UTC. Facts carry sample counts, additive speed and occupancy sums, valid interval counts, observed distance in km, fuel in L and energy in kWh. Aggregate ratios use the corresponding denominators. A missing measurement has a null total and zero eligible intervals. The electrical efficiency numerator and denominator use the same positive-distance intervals. Route interval attribution requires equal non-null route and trip IDs at both endpoints. [Lab 09](labs/LAB_09.md)

## Incremental manifest and checkpoint v1

A manifest contains `schema_version` and `objects`. Each object has `event_date` (UTC ISO date), `key`, `size_bytes`, and `sha256`. A checkpoint contains `schema_version`, an ordered `processed` list of manifest SHA-256 values and `days` keyed by UTC date. A published day carries the immutable Bronze references, the attempt and output locations, reconciliation counts, and observed event IDs. Updates are conditional on the prior checkpoint ETag. A stale attempt cannot replace a newer checkpoint. The Glue report references the exact work SHA-256. [Lab 10](labs/LAB_10.md)

## Governed products

The Lab 11 sharing contract v1 exposes explicit Iceberg column allowlists per consumer. Fleet rows are scoped by `operator_id`, with one row per `event_date, operator_id, vehicle_id`. The route product exposes only `event_date, route_id, sample_count, distance_km`. The fixture assigns both operators to `route-a` on the first date and assigns the later observation to `route-b`. The nullable additive field `quality_status` stays outside the v1 consumer allowlists. [Lab 11](labs/LAB_11.md#contrato-v1)

## Observability v1

The incremental controller logs `schema_version`, `RunId`, `request_id`, `attempt`, `operation`, and `outcome`. Each committed promotion emits `PromotionTime` in milliseconds and `QuarantinedRecords` as a count limited to the affected dates. Both metrics use only the `RunId` dimension. Failed attempts and duplicate skips are observable as logs without promoting a checkpoint. [Lab 12](labs/LAB_12.md#contrato-de-observabilidade-v1)
