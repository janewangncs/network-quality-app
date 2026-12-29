"""TEMPLATE (not wired in) - message-bus ingestion lane (Kafka / Kinesis / Pub/Sub).

For continuous device telemetry (performance probes, AP event streams), the
recommended pattern is a streaming table reading from a message bus through
a Unity Catalog connection - credentials never appear in code.

To activate this lane:
1. Create a UC connection to the bus:
     databricks connections create --name school_telemetry_bus --connection-type KAFKA \
       --option kafka.bootstrap.servers=<brokers> --option sasl_mechanism=PLAIN \
       --option user=<user> --option password={{secret:scope/key}}
   (Kinesis / Pub/Sub connections follow the same UC connection pattern.)
2. Add this file to the `network_quality_ingest` pipeline libraries in
   resources/network_quality_ingest.pipeline.yml.
3. Adjust topic + payload column below; the table lands in moe_network_rt
   next to telemetry_live and the live app picks it up with zero changes.

The code below is kept fully commented out so that merely having this file
in the repo cannot break any pipeline; uncomment it when wiring the lane.
"""

# ---------------------------------------------------------------------------
# from pyspark import pipelines as dp
# from pyspark.sql import functions as F
#
# KAFKA_CONNECTION = "school_telemetry_bus"
# KAFKA_TOPIC = "moe.ap.telemetry"
#
#
# @dp.table(
#     name="telemetry_bus",
#     comment="Continuous AP telemetry events from the message bus (streaming ingestion lane).",
# )
# def telemetry_bus():
#     raw = (
#         spark.readStream.format("kafka")
#         .option("kafka.bootstrap.servers", "${connection:bootstrap_servers}")
#         .option("kafka.security.protocol", "SASL_SSL")
#         .option("kafka.sasl.mechanism", "PLAIN")
#         .option("kafka.bootstrap.servers", "placeholder")
#         .subscribe(KAFKA_TOPIC)
#         .load()
#     )
#     # UC connection authentication for Kafka sources is configured via the
#     # pipeline's `configuration` block (connection options) - see
#     # resources/network_quality_ingest.pipeline.yml for the wiring example.
#     payload = F.from_json(
#         F.col("value").cast("string"),
#         "telemetry_timestamp STRING, ap_id STRING, school_code STRING, "
#         "avg_latency_ms DOUBLE, packet_loss_pct DOUBLE, network_quality STRING",
#     )
#     return (
#         raw.select("timestamp", "partition", "offset", "key", payload.alias("payload"))
#         .select("timestamp", "partition", "offset", "payload.*")
#         .withColumn("_ingested_at", F.current_timestamp())
#     )
# ---------------------------------------------------------------------------
