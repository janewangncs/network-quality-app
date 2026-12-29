# Ingestion - bringing school network & ICT infrastructure data into Databricks

This package implements the ingestion architecture from the POC deck:
five school / ICT sources, five ingestion patterns, one governed landing zone.

## What runs today (POC)

| Piece | What it does |
| --- | --- |
| `generate_vendor_exports.py` | Simulates the network / wireless management system's scheduled export: slices the 30-day history into per-day CSV folders in the `network_exports` volume. Deployed as the `network_exports_generator` job. |
| `../pipelines/network_quality_ingest/raw_network_exports.py` | The **files + Auto Loader lane**: a streaming table (`raw_network_telemetry_exports`) that incrementally and exactly-once ingests those CSVs - real column types, schema evolution, rescued data, bronze expectations, `_ingested_at` audit column. Deployed as the `network_quality_ingest` pipeline. |

## The five patterns and where each lives

| Source | Pattern | Where in this repo |
| --- | --- | --- |
| Service desk (ServiceNow) | **Lakeflow Connect managed connector** - incremental, SCD type 2, schema evolution, DAB-deployable | `resources/servicenow_connector.pipeline.yml` (template - needs a UC connection) |
| Network & wireless management | **Files + Auto Loader** - vendor exports to S3/ADLS/GCS, incremental exactly-once ingestion | **Runnable today**: generator + `network_quality_ingest` pipeline |
| Performance probes / agents | **Message bus** (Kafka / Kinesis / Pub/Sub) → streaming table | `kafka_ingest.py` (template - needs a UC connection) |
| Firewall / gateway | **Push ingestion** (syslog collector → Zerobus Ingest endpoint) | Platform-side: create the push endpoint + service principal, land into the same landing schema |
| On-prem / legacy ICT | **Push or scheduled files** - no broker infrastructure needed | Same as the two lanes above, pointed at the on-prem bridge |

## Design rules

1. **Land raw first.** Every lane writes append-only bronze tables in
   `workspace.moe_network_raw` / `moe_network_rt`; everything downstream is
   rebuildable.
2. **The table shapes are the contract.** Sources land in the existing
   `raw_network_*` / `telemetry_live` shapes, so no consumer (dashboard, both
   apps, the alert) changes when a real source replaces a synthetic one.
3. **Credentials never live in code.** Every external lane authenticates via
   a Unity Catalog connection (or a service credential); grants follow the
   same least-privilege SP model the apps use.

## Swapping in real sources

- Replace the generator job with the vendor's real export schedule and point
  `EXPORT_PATH` at the UC external location - the pipeline is unchanged.
- Create the UC connections (`databricks connections create ...`), then
  uncomment the ServiceNow resource in `resources/servicenow_connector.pipeline.yml`
  and the Kafka lane in `kafka_ingest.py`.
- The `raw_network_telemetry_exports` bronze table exists so the file lane can
  be reconciled against `raw_network_telemetry` during the cutover.
