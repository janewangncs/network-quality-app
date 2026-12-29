"""Network-management export simulator (ingestion lane: files + Auto Loader).

In production, the network / wireless management platform (Cisco, Aruba/HPE,
Fortinet, ...) exports telemetry on a schedule to cloud storage. This job
plays that role for the POC: it slices the 30-day synthetic history in
`raw_network_telemetry` into per-day CSV export folders inside the
`network_exports` volume, laid out exactly like a vendor export job.

The `network_quality_ingest` pipeline picks those files up incrementally
with Auto Loader - exactly-once, no duplicates, no reruns.

Idempotent: dates already present under EXPORT_ROOT/<date>/ are skipped, so
the job can run on any schedule without double-exporting.

Deployed as the `network_exports_generator` job (see
resources/network_exports_generator.job.yml).
"""

from pyspark.sql import functions as F

SOURCE_TABLE = "workspace.moe_network_raw.raw_network_telemetry"
EXPORT_ROOT = "/Volumes/workspace/moe_network_raw/network_exports/telemetry"


def _exported_dates():
    """Dates already on disk under EXPORT_ROOT/<date>/ (idempotency guard)."""
    try:
        listing = dbutils.fs.ls(EXPORT_ROOT)  # noqa: F821 - injected on job compute
        return {p.name.rstrip("/") for p in listing if p.name != "_checkpoint/"}
    except Exception:
        # Root does not exist yet (first run) - nothing exported.
        return set()


def main():
    source = spark.read.table(SOURCE_TABLE)  # noqa: F821 - injected on job compute
    dates = [r.date for r in source.select("date").distinct().orderBy("date").collect()]
    done = _exported_dates()
    todo = [d for d in dates if d not in done]

    for d in todo:
        (
            source
            .where(F.col("date") == F.lit(d))
            .write
            # default save mode is error-if-exists; combined with the
            # date-skip guard above this keeps reruns idempotent.
            .option("header", True)
            .csv(f"{EXPORT_ROOT}/{d}")
        )

    print(
        f"vendor exports: wrote {len(todo)} day-folder(s) to {EXPORT_ROOT}; "
        f"skipped {len(dates) - len(todo)} already-exported day(s)"
    )


main()
