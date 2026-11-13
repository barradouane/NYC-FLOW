import json
import logging
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from traffic.config import Settings
from traffic.exploration import OPTIONAL_EVENT_FIELDS, recent_snapshot
from traffic.simulation import SimulationRepository

logger = logging.getLogger(__name__)


def schema():
    return T.StructType(
        [
            T.StructField(name, kind)
            for name, kind in [
                ("run_id", T.StringType()),
                ("event_id", T.StringType()),
                ("pickup_at", T.StringType()),
                ("observed_at", T.StringType()),
                ("pickup_zone", T.IntegerType()),
                ("dropoff_zone", T.IntegerType()),
                ("distance_miles", T.DoubleType()),
                ("duration_minutes", T.DoubleType()),
                ("speed_mph", T.DoubleType()),
                ("source", T.StringType()),
                ("event_time", T.TimestampType()),
                ("speed_alert_level", T.IntegerType()),
                ("duration_alert_level", T.IntegerType()),
                *[
                    (
                        name,
                        {
                            "int": T.IntegerType(),
                            "double": T.DoubleType(),
                            "string": T.StringType(),
                        }[kind],
                    )
                    for name, kind in OPTIONAL_EVENT_FIELDS.items()
                ],
            ]
        ]
    )


def cache_insights(repository, run_id):
    result = recent_snapshot(repository.recent_events(run_id), repository.settings.reference_dir)
    if result is not None:
        repository.client.set("flow:run:" + run_id + ":insights", json.dumps(result))


def persist_batch(batch, batch_id):
    repository = SimulationRepository(Settings.from_env())
    values = [row.asDict() for row in batch.drop("event_time").toLocalIterator()]
    for index in range(0, len(values), 1000):
        repository.ingest(values[index : index + 1000], f"{batch_id}:{index}")
    for run_id in {event["run_id"] for event in values}:
        cache_insights(repository, run_id)
    repository.heartbeat(
        "streaming", "running", f"Lot transformé {batch_id} : {len(values)} événements"
    )


def cache_windows(batch, batch_id):
    repository = SimulationRepository(Settings.from_env())
    rows = batch.toJSON().collect()
    groups = {}
    for raw in rows:
        value = json.loads(raw)
        groups.setdefault(value["run_id"], []).append(raw)
    for run_id, items in groups.items():
        key = "flow:run:" + run_id + ":windows"
        with repository.client.pipeline() as pipeline:
            pipeline.lpush(key, *items)
            pipeline.ltrim(key, 0, 100)
            pipeline.execute()


def main():
    settings = Settings.from_env()
    repository = SimulationRepository(settings)
    repository.initialize()
    logging.basicConfig(level=logging.WARNING)
    spark = (
        SparkSession.builder.appName("Flow-NYC-TP-Kafka")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    def kafka_source(topic):
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", 10000)
            .load()
        )

    def checkpoint(name):
        target = settings.runtime_dir / "checkpoints" / name
        target.mkdir(parents=True, exist_ok=True)
        return target.resolve().as_uri()

    queries = []
    try:
        raw = kafka_source(settings.kafka_topic)
        events = raw.select(
            F.from_json(F.col("value").cast("string"), schema()).alias("event"),
            F.col("timestamp").alias("transport_time"),
        ).select("event.*", "transport_time")
        events = events.where(
            (F.col("source") == "taxi_replay")
            & F.col("run_id").isNotNull()
            & F.col("event_id").isNotNull()
        )
        transformed = events.withColumn("event_time", F.col("transport_time")).drop(
            "transport_time"
        )
        transformed = transformed.withColumn(
            "speed_alert_level",
            F.when(F.col("speed_mph") < 10, 2).when(F.col("speed_mph") < 20, 1).otherwise(0),
        )
        transformed = transformed.withColumn(
            "duration_alert_level",
            F.when(F.col("duration_minutes") > 60, 2)
            .when(F.col("duration_minutes") > 30, 1)
            .otherwise(0),
        )
        output = transformed.select(
            F.col("run_id").alias("key"),
            F.to_json(F.struct(*[F.col(name) for name in transformed.columns])).alias("value"),
        )
        queries.append(
            output.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
            .option("topic", settings.kafka_transformed_topic)
            .option("checkpointLocation", checkpoint("taxi-transform-tp-v1"))
            .queryName("tp-taxi-transformation")
            .trigger(processingTime="3 seconds")
            .start()
        )
        decoded = (
            kafka_source(settings.kafka_transformed_topic)
            .select(F.from_json(F.col("value").cast("string"), schema()).alias("event"))
            .select("event.*")
        )
        queries.append(
            decoded.writeStream.foreachBatch(persist_batch)
            .option("checkpointLocation", checkpoint("taxi-cache-tp-v1"))
            .queryName("taxi-simulation-insights")
            .trigger(processingTime="3 seconds")
            .start()
        )
        windows = (
            decoded.withWatermark("event_time", "1 minute")
            .groupBy(F.window("event_time", "1 minute", "30 seconds"), "run_id", "pickup_zone")
            .agg(
                F.count("*").alias("trips"),
                F.sum(F.when(F.col("speed_alert_level") == 1, 1).otherwise(0)).alias(
                    "speed_level_1"
                ),
                F.sum(F.when(F.col("speed_alert_level") == 2, 1).otherwise(0)).alias(
                    "speed_level_2"
                ),
                F.sum(F.when(F.col("duration_alert_level") == 1, 1).otherwise(0)).alias(
                    "duration_level_1"
                ),
                F.sum(F.when(F.col("duration_alert_level") == 2, 1).otherwise(0)).alias(
                    "duration_level_2"
                ),
                F.avg("speed_mph").alias("mean_speed_mph"),
                F.min("speed_mph").alias("min_speed_mph"),
                F.max("speed_mph").alias("max_speed_mph"),
            )
        )
        queries.append(
            windows.writeStream.outputMode("update")
            .foreachBatch(cache_windows)
            .option("checkpointLocation", checkpoint("taxi-tp-windows-v1"))
            .queryName("tp-sliding-1m-30s")
            .trigger(processingTime="5 seconds")
            .start()
        )
        archive_path = settings.hdfs_url + "/nyc-traffic/simulation/events"
        queries.append(
            decoded.writeStream.format("json")
            .outputMode("append")
            .partitionBy("run_id", "pickup_zone")
            .option("path", archive_path)
            .option("checkpointLocation", checkpoint("taxi-hdfs-archive-v1"))
            .queryName("tp-hdfs-append-only")
            .trigger(processingTime="5 seconds")
            .start()
        )
        while all(query.isActive for query in queries):
            repository.heartbeat(
                "streaming",
                "running",
                "2 topics, fenêtres 1 min / 30 s, watermark 1 min, archive HDFS append",
            )
            run = repository.current()
            if run and run["status"] == "completed" and run.get("archived", 0) < run["produced"]:
                try:
                    stored = spark.read.schema(schema()).json(archive_path + "/run_id=" + run["id"])
                    actual = (
                        stored.dropDuplicates(["event_id"])
                        .agg(
                            F.count("*").alias("events"),
                            F.sum("distance_miles").alias("distance"),
                            F.sum("duration_minutes").alias("duration"),
                        )
                        .first()
                        .asDict()
                    )
                    repository.update(
                        run["id"],
                        archived=actual["events"],
                        archive_distance=actual["distance"] or 0,
                        archive_duration=actual["duration"] or 0,
                    )
                except Exception:
                    logger.exception("HDFS archive is not committed yet")
            time.sleep(5)
        for query in queries:
            query.awaitTermination(1)
    except Exception as error:
        repository.heartbeat("streaming", "error", str(error))
        raise
    finally:
        for query in queries:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
