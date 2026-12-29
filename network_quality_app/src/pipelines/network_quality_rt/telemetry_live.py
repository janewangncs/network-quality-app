"""Live synthetic MOE network telemetry generator (v2).

Streaming tables over the real school/AP universe in `moe_network_raw`:

- `telemetry_live` emits one synthetic AP telemetry event per second with
  realistic latency, loss, jitter and quality distributions.
- `telemetry_live_assets` (v2 enhancement, extended scope) streams
  `telemetry_live` joined to the Nexonius asset inventory, so every live
  event carries its asset lifecycle context (asset id, lifecycle stage,
  warranty status) - the live side of the asset-to-incident story.

Continuously refreshed by the always-on pipeline schedule.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SOURCE_SCHEMA = "workspace.moe_network_raw"
ROWS_PER_SECOND = 1
AP_COUNT = 360  # rows in raw_network_access_points


@dp.table(
    name="telemetry_live",
    comment="Synthetic real-time MOE network telemetry (1 event/sec) over the v1 school/AP universe.",
)
def telemetry_live():
    events = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", ROWS_PER_SECOND)
        .load()
        .withColumn("ap_index", F.pmod(F.col("value"), F.lit(AP_COUNT)))
    )

    aps = (
        spark.read.table(f"{SOURCE_SCHEMA}.raw_network_access_points")
        .select(
            "ap_id", "school_code", "site_id", "location_label",
            "area_type", "is_degraded", "max_theoretical_mbps",
        )
        .withColumn("ap_index", F.row_number().over(Window.orderBy("ap_id")) - 1)
    )

    schools = (
        spark.read.table(f"{SOURCE_SCHEMA}.raw_schools")
        .select("school_code", "school_name", "cluster_zone", "region")
        .withColumn(
            "school_base_latency",
            12.0 + F.pmod(F.abs(F.hash(F.col("school_code"))), F.lit(18)),
        )
    )

    picked = (
        events.join(F.broadcast(aps), "ap_index")
        .join(F.broadcast(schools), "school_code")
    )

    degraded_extra = F.when(F.col("is_degraded"), F.lit(22.0)).otherwise(F.lit(0.0))
    latency = (
        F.col("school_base_latency") + degraded_extra
        + 10.0 * F.rand() + 6.0 * F.abs(F.randn())
    )
    loss = F.greatest(
        F.lit(0.0),
        F.when(F.col("is_degraded"), F.lit(1.5) + 3.0 * F.rand())
        .otherwise(F.lit(0.15) + 9.6 * F.pow(F.rand(), F.lit(3.0))),
    )
    quality = (
        F.when((latency < 25) & (loss < 0.5), F.lit("excellent"))
        .when((latency < 40) & (loss < 1.5), F.lit("good"))
        .when((latency < 60) & (loss < 3.0), F.lit("fair"))
        .otherwise(F.lit("poor"))
    )

    return (
        picked
        .withColumn("event_ts", F.col("timestamp"))
        .withColumn("avg_latency_ms", F.round(latency, 1))
        .withColumn("packet_loss_pct", F.round(loss, 3))
        .withColumn(
            "jitter_ms",
            F.round(
                1.0 + 4.0 * F.rand()
                + F.when(F.col("is_degraded"), F.lit(5.0)).otherwise(F.lit(0.0)),
                1,
            ),
        )
        .withColumn("avg_signal_strength_dbm", F.round(-45.0 - 25.0 * F.rand(), 1))
        .withColumn("connected_clients", (5 + F.floor(55 * F.rand())).cast("long"))
        .withColumn(
            "download_mbps",
            F.round(F.col("max_theoretical_mbps") * (0.25 + 0.45 * F.rand()), 1),
        )
        .withColumn(
            "upload_mbps",
            F.round(F.col("max_theoretical_mbps") * (0.1 + 0.2 * F.rand()), 1),
        )
        .withColumn(
            "disconnect_count",
            F.when(F.rand() > 0.95, (1 + F.floor(3 * F.rand())).cast("long"))
            .otherwise(F.lit(0)),
        )
        .withColumn(
            "dns_failure_count",
            F.when(loss > 3.0, F.lit(1)).otherwise(F.lit(0)).cast("long"),
        )
        .withColumn("network_quality", quality)
        .withColumn("hour_of_day", F.hour(F.col("event_ts")).cast("long"))
        .withColumn("day_of_week", F.date_format(F.col("event_ts"), "EEEE"))
        .withColumn("is_school_day", F.dayofweek(F.col("event_ts")).between(2, 6))
        .withColumn(
            "telemetry_timestamp",
            F.date_format(F.col("event_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
        .withColumn("date", F.date_format(F.col("event_ts"), "yyyy-MM-dd"))
        .select(
            "telemetry_timestamp", "event_ts", "date", "hour_of_day", "day_of_week",
            "is_school_day", "ap_id", "site_id", "location_label", "area_type",
            "school_code", "school_name", "cluster_zone", "region", "is_degraded",
            "connected_clients", "avg_signal_strength_dbm", "avg_latency_ms",
            "jitter_ms", "packet_loss_pct", "download_mbps", "upload_mbps",
            "disconnect_count", "dns_failure_count", "network_quality",
        )
    )


@dp.table(
    name="telemetry_live_assets",
    comment=(
        "Live telemetry enriched with Nexonius asset lifecycle context "
        "(asset id, stage, warranty status) - stream-static join, one row "
        "per live event."
    ),
)
def telemetry_live_assets():
    """Stream telemetry_live joined to the Nexonius asset inventory.

    The assets table is small (one row per AP), so a broadcast stream-static
    join adds lifecycle context to every live event without changing the
    core telemetry stream. `under_warranty` is evaluated against the event
    timestamp so historical rows stay correct.
    """
    assets = (
        spark.read.table("workspace.nexonius_raw.raw_assets")
        .select(
            "asset_id", "ap_id", "asset_type", "model", "lifecycle_stage",
            "warranty_end", "replacement_due",
        )
    )

    return (
        spark.readStream.table("workspace.moe_network_rt.telemetry_live")
        .join(F.broadcast(assets), "ap_id")
        .withColumn(
            "under_warranty",
            F.col("warranty_end").cast("date") > F.col("event_ts").cast("date"),
        )
        .select(
            "event_ts", "telemetry_timestamp", "ap_id", "site_id",
            "location_label", "area_type", "school_code", "school_name",
            "cluster_zone", "is_degraded", "connected_clients",
            "avg_latency_ms", "jitter_ms", "packet_loss_pct",
            "disconnect_count", "dns_failure_count", "network_quality",
            "asset_id", "asset_type", "model", "lifecycle_stage",
            "warranty_end", "replacement_due", "under_warranty",
        )
    )
