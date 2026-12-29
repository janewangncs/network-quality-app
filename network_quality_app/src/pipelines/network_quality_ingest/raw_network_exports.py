"""Ingestion pipeline - files + Auto Loader lane (bronze).

Watches the `network_exports` volume for CSV exports from the network /
wireless management system and lands them incrementally into the bronze
streaming table `raw_network_telemetry_exports`:

- exactly-once per file (Auto Loader tracks file identity by path)
- real column types (`cloudFiles.inferColumnTypes`) from CSV inference
- schema evolution: new vendor columns land automatically (`addNewColumns`),
  unexpected/renamed fields are rescued rather than dropped (`_rescued_data`)
- ingestion audit column `_ingested_at` on every landed row
- data-quality expectations gate the bronze table (WARN on violation, rows kept)

In production the same pipeline points at the vendor's real export bucket
(S3 / ADLS / GCS via a UC external location) - only the path changes.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

EXPORT_PATH = "/Volumes/workspace/moe_network_raw/network_exports/telemetry"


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
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("header", "true")
        .load(EXPORT_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
    )
