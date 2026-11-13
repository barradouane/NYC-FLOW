import hashlib
import json
from datetime import UTC, datetime

from pyspark import StorageLevel
from pyspark.sql import functions as F


def publish_rollups(spark, settings):
    directory = settings.warehouse_dir / "mobility"
    records = {
        path.stem: json.loads(path.read_text())
        for path in sorted((directory / "months").glob("*.json"))
    }
    if not records:
        return
    sources = {month: item["source"] for month, item in records.items()}
    history_source = hashlib.sha256(
        (settings.warehouse_dir / "gold-manifest.json").read_bytes()
    ).hexdigest()
    generation = hashlib.sha256(
        json.dumps([2, sources, history_source], sort_keys=True).encode()
    ).hexdigest()
    marker = directory / "rollups.json"
    if marker.exists() and json.loads(marker.read_text()).get("generation") == generation:
        return
    root = settings.hdfs_url + "/nyc-traffic/gold/mobility-rollups-v1/" + generation
    activity_root = settings.hdfs_url + "/nyc-traffic/gold/mobility-activity-v1/" + generation
    monthly = (
        spark.read.parquet(*[item["hdfs"] for item in records.values()])
        .withColumn("period", F.substring("date", 1, 7))
        .groupBy("period", "origin_id", "destination_id")
        .agg(F.sum("trips").alias("trips"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        yearly = (
            monthly.withColumn("period", F.substring("period", 1, 4))
            .groupBy("period", "origin_id", "destination_id")
            .agg(F.sum("trips").alias("trips"))
        )
        monthly.unionByName(yearly).repartition(8, "period").write.mode("overwrite").partitionBy(
            "period"
        ).parquet(root)
        totals = {
            str(row.period): row.trips
            for row in spark.read.option("partitionColumnTypeInference.enabled", "false")
            .parquet(root)
            .groupBy("period")
            .agg(F.sum("trips").alias("trips"))
            .collect()
        }
        for month, item in records.items():
            if totals.get(month) != item["trips"]:
                raise ValueError(f"Monthly rollup mismatch: {month}")
        for year in {month[:4] for month in records}:
            expected = sum(
                item["trips"] for month, item in records.items() if month.startswith(year)
            )
            if totals.get(year) != expected:
                raise ValueError(f"Yearly rollup mismatch: {year}")
        activity = (
            spark.read.option("recursiveFileLookup", "true")
            .parquet(settings.hdfs_url + "/nyc-traffic/gold/history")
            .where(F.col("kind") == "zone_hourly")
            .select("date", "location_id", "hour", "trips")
            .withColumn("period", F.substring("date", 1, 7))
            .withColumn("weekday", (F.dayofweek(F.to_date("date")) + 5) % 7)
            .groupBy("period", "location_id", "weekday", "hour")
            .agg(F.sum("trips").alias("trips"))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        try:
            annual_activity = (
                activity.withColumn("period", F.substring("period", 1, 4))
                .groupBy("period", "location_id", "weekday", "hour")
                .agg(F.sum("trips").alias("trips"))
            )
            activity.unionByName(annual_activity).repartition(8, "period").write.mode(
                "overwrite"
            ).partitionBy("period").parquet(activity_root)
            activity_totals = {
                str(row.period): row.trips
                for row in spark.read.parquet(activity_root)
                .groupBy("period")
                .agg(F.sum("trips").alias("trips"))
                .collect()
            }
            if activity_totals != totals:
                raise ValueError("Activity and OD rollups do not reconcile")
        finally:
            activity.unpersist()
        payload = {
            "version": 1,
            "generation": generation,
            "hdfs": root,
            "sources": sources,
            "activity_hdfs": activity_root,
            "history_source": history_source,
            "totals": totals,
            "updated_at": datetime.now(UTC).isoformat(),
        }
        temporary = marker.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload), encoding="utf-8")
        temporary.replace(marker)
        print(f"Published monthly/yearly rollups: {len(records)} months", flush=True)
    finally:
        monthly.unpersist()


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    from traffic.config import Settings

    session = SparkSession.builder.appName("Flow-NYC-Mobility-Rollups").getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    try:
        publish_rollups(session, Settings.from_env())
    finally:
        session.stop()
