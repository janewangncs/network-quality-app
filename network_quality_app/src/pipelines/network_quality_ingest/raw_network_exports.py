"""Ingestion pipeline - files + Auto Loader lane (bronze).

Watches the `network_exports` volume for CSV exports and lands them
incrementally into bronze streaming tables:

- network-management telemetry exports -> `raw_network_telemetry_exports`
- ServiceNow ITSM exports from AWS (incidents, service requests, KB
  usage) -> `raw_servicenow_*_exports`

Every lane shares the same guarantees:

- exactly-once per file (Auto Loader tracks file identity by path)
- real column types (`cloudFiles.inferColumnTypes`) from CSV inference
- schema evolution: new vendor columns land automatically (`addNewColumns`),
  unexpected/renamed fields are rescued rather than dropped (`_rescued_data`)
- ingestion audit column `_ingested_at` on every landed row
- data-quality expectations gate the bronze tables (WARN on violation, rows kept)

In production the same pipeline points at the vendor's real export bucket
(S3 / ADLS / GCS via a UC external location) - only the path changes.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

EXPORT_PATH = "/Volumes/workspace/moe_network_raw/network_exports/telemetry"
SERVICENOW_PATH = "/Volumes/workspace/moe_network_raw/network_exports/servicenow"


def _autoloader_csv(path: str):
    """Shared Auto Loader reader for the CSV export lanes."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("header", "true")
        .load(path)
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name="raw_network_telemetry_exports",
    comment=(
        "Bronze landing table for network-management CSV exports "
        "(Auto Loader ingestion lane). Append-only, exactly-once per file."
    ),
    cluster_by=["school_code"],
)
@dp.expect_all(
    {
        "valid_ap_id": "ap_id IS NOT NULL",
        "valid_school": "school_code IS NOT NULL",
        "non_negative_latency": "avg_latency_ms >= 0",
        "bounded_loss": "packet_loss_pct BETWEEN 0 AND 100",
    }
)
def raw_network_telemetry_exports():
    return _autoloader_csv(EXPORT_PATH)


@dp.table(
    name="raw_servicenow_incidents_exports",
    comment=(
        "Bronze landing table for ServiceNow incident exports (AWS file lane). "
        "30-day incident history keyed on school/site/AP."
    ),
    cluster_by=["school_code"],
)
@dp.expect_all(
    {
        "valid_incident_id": "incident_id IS NOT NULL",
        "valid_school": "school_code IS NOT NULL",
        "non_negative_resolution": "resolution_minutes IS NULL OR resolution_minutes >= 0",
    }
)
def raw_servicenow_incidents_exports():
    return _autoloader_csv(f"{SERVICENOW_PATH}/incidents")


@dp.table(
    name="raw_servicenow_service_requests_exports",
    comment="Bronze landing table for ServiceNow service-request exports (AWS file lane).",
    cluster_by=["school_code"],
)
@dp.expect_all(
    {
        "valid_request_id": "request_id IS NOT NULL",
        "valid_school": "school_code IS NOT NULL",
    }
)
def raw_servicenow_service_requests_exports():
    return _autoloader_csv(f"{SERVICENOW_PATH}/service_requests")


@dp.table(
    name="raw_servicenow_kb_usage_exports",
    comment="Bronze landing table for ServiceNow knowledge-base usage exports (AWS file lane).",
    cluster_by=["school_code"],
)
@dp.expect_all({"valid_school": "school_code IS NOT NULL"})
def raw_servicenow_kb_usage_exports():
    return _autoloader_csv(f"{SERVICENOW_PATH}/kb_usage")
