import hashlib
import json
import logging
import threading
import time

import uvicorn
from fastapi import FastAPI
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from services.insights.analytics import HistoricalInsights
from services.mobility.analytics import MobilityAnalytics
from traffic.cache import Cache
from traffic.config import Settings

logger = logging.getLogger(__name__)
settings = Settings.from_env()
cache = Cache(settings)
insights = HistoricalInsights(settings, cache)
mobility = MobilityAnalytics(settings, cache)
spark = None
frame = None
generation = "warming"
coverage = None
loaded_months = []
lock = threading.RLock()
app = FastAPI(title="Flow NYC — Spark analytics")
gold = settings.hdfs_url + "/nyc-traffic/gold/history"
columns = [
    "date",
    "kind",
    "hour",
    "location_id",
    "pickup_id",
    "dropoff_id",
    "trips",
    "median_duration_minutes",
    "median_speed_mph",
    "avg_distance_miles",
]
schema = T.StructType(
    [
        T.StructField(
            key,
            T.StringType()
            if key in {"date", "kind"}
            else T.LongType()
            if key == "trips"
            else T.IntegerType()
            if key in {"hour", "location_id", "pickup_id", "dropoff_id"}
            else T.DoubleType(),
        )
        for key in columns
    ]
)


def warm():
    global frame, generation, loaded_months, coverage
    if frame is not None:
        frame.unpersist(blocking=True)
    spark.catalog.refreshByPath(gold)
    replacement = (
        spark.read.schema(schema)
        .option("recursiveFileLookup", "true")
        .parquet(gold)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    replacement.count()
    frame = replacement
    published = (settings.warehouse_dir / "gold-manifest.json").read_text(encoding="utf-8")
    generation = hashlib.sha256(published.encode()).hexdigest()
    loaded_months = sorted(json.loads(published))
    coverage = frame.agg(F.min("date").alias("start"), F.max("date").alias("end")).first().asDict()


def refresh():
    published = {}
    manifest = settings.warehouse_dir / "gold-manifest.json"
    if manifest.exists():
        published = json.loads(manifest.read_text(encoding="utf-8"))
    while True:
        try:
            changes = 0
            for marker in sorted((settings.warehouse_dir / "months").glob("*.json"), reverse=True):
                signature = str(marker.stat().st_mtime_ns)
                if published.get(marker.stem) == signature:
                    continue
                metadata = json.loads(marker.read_text(encoding="utf-8"))
                staging = settings.runtime_dir / "gold-staging"
                staging.mkdir(exist_ok=True)
                path = staging / f"{marker.stem}.jsonl"
                with path.open("w", encoding="utf-8") as stream:
                    for day in metadata["days"]:
                        payload = json.loads(
                            (settings.warehouse_dir / "days" / f"{day}.json").read_text(
                                encoding="utf-8"
                            )
                        )
                        for kind in ("daily", "hourly", "zones", "zone_hourly", "routes"):
                            for row in payload.get(kind, []):
                                normalized = {key: row.get(key) for key in columns}
                                normalized.update(date=day, kind=kind)
                                stream.write(json.dumps(normalized) + "\n")
                with lock:
                    spark.read.schema(schema).json(path.resolve().as_uri()).write.mode(
                        "overwrite"
                    ).parquet(gold + f"/month={marker.stem}/data")
                    published[marker.stem] = signature
                    temporary = manifest.with_suffix(".tmp")
                    temporary.write_text(json.dumps(published), encoding="utf-8")
                    temporary.replace(manifest)
                    changes += 1
                    if frame is None or changes % 4 == 0:
                        warm()
                    publish_availability(published)
                path.unlink(missing_ok=True)
                cache.heartbeat(
                    "analytics", "running", f"Parquet HDFS et cache Spark : {len(published)} mois"
                )
            with lock:
                if changes or (frame is None and published):
                    warm()
                publish_availability(published)
            cache.heartbeat("analytics", "running", f"{len(published)} mois, Spark MEMORY_AND_DISK")
        except Exception as error:
            logger.exception("Analytics cache refresh failed")
            cache.heartbeat("analytics", "error", str(error))
        time.sleep(15)


def publish_availability(published):
    months = loaded_months
    source = settings.warehouse_dir / "raw-manifest.json"
    raw = json.loads(source.read_text(encoding="utf-8")) if source.exists() else {}
    progress = settings.warehouse_dir / "import-status.json"
    cache.client.set(
        "flow:history:availability",
        json.dumps(
            {
                "coverage": coverage,
                "months": months,
                "processed_files": len(months),
                "total_files": 117,
                "raw_files_in_hdfs": raw.get("file_count", 0),
                "import": json.loads(progress.read_text(encoding="utf-8"))
                if progress.exists()
                else None,
                "engine": "Spark SQL / MEMORY_AND_DISK",
                "generation": generation,
            }
        ),
    )


def metrics():
    return [F.sum("trips").cast("long").alias("trips")] + [
        (
            F.sum(F.col("trips") * F.col(name))
            / F.sum(F.when(F.col(name).isNotNull(), F.col("trips")))
        ).alias(name)
        for name in ("median_duration_minutes", "median_speed_mph", "avg_distance_miles")
    ]


def rows(source, keys, limit=None):
    result = source.groupBy(*keys).agg(*metrics())
    if keys == ["date"]:
        result = result.orderBy("date")
    elif keys == ["hour"]:
        result = result.orderBy("hour")
    else:
        result = result.orderBy(F.desc("trips"))
    if limit:
        result = result.limit(limit)
    return [row.asDict() for row in result.collect()]


@app.get("/insights/historical")
def historical_insights(start: str | None = None, end: str | None = None, zone: int | None = None):
    with lock:
        return insights.query(spark, frame, start, end, zone)


@app.get("/mobility/history")
def mobility_history(start: str = "2017-01-01", end: str = "2026-09-30", zone: int | None = None):
    with lock:
        return mobility.history(frame, generation, start, end, zone)


@app.get("/mobility/flows")
def mobility_flows(start: str = "2017-01-01", end: str = "2026-09-30"):
    with lock:
        return mobility.flows(spark, start, end)


@app.get("/mobility/profile")
def mobility_profile(origin: int, destination: int, band: int, as_of: str):
    with lock:
        return mobility.profile(spark, origin, destination, band, as_of)


@app.get("/mobility/calendar")
def mobility_calendar(as_of: str, zone: int | None = None):
    with lock:
        return mobility.calendar(frame, generation, as_of, zone)


@app.get("/mobility/busyness")
def busyness_profile(zone: int, day: str):
    with lock:
        return mobility.busyness.profile(spark, zone, day)


@app.get("/mobility/busyness-snapshot")
def busyness_snapshot(zone: int, at: str):
    with lock:
        return mobility.busyness.snapshot(spark, zone, at)


@app.get("/historical")
def historical(start: str | None = None, end: str | None = None, zone: int | None = None):
    with lock:
        availability = json.loads(cache.client.get("flow:history:availability") or "{}")
        key = (
            "flow:history:query:"
            + hashlib.sha256(json.dumps([generation, start, end, zone]).encode()).hexdigest()
        )
        cached = cache.client.get(key)
        if cached:
            return json.loads(cached)
        result = {
            "status": "empty",
            "daily": [],
            "hourly": [],
            "zones": [],
            "routes": [],
            "availability": availability,
            "quality": {},
            "coverage": None,
            "aggregation_note": "Les agrégats HDFS sont en cours de chargement dans Spark.",
        }
        if frame is None:
            return result
        selected = frame.where(F.col("date").between(start or "2017-01-01", end or "2026-09-30"))
        zoned = selected.where(F.col("location_id") == zone) if zone else selected
        daily = rows(zoned.where(F.col("kind") == ("zone_hourly" if zone else "daily")), ["date"])
        hourly = rows(zoned.where(F.col("kind") == "zone_hourly"), ["hour"])
        zones = rows(zoned.where(F.col("kind") == "zone_hourly"), ["location_id"])
        routes_source = selected.where(F.col("kind") == "routes")
        if zone:
            routes_source = routes_source.where(F.col("pickup_id") == zone)
        routes = rows(routes_source, ["pickup_id", "dropoff_id"], 50)
        quality = {name: 0 for name in ("raw_rows", "valid_rows", "rejected_rows")}
        for month in availability.get("months", []):
            if (start and month < start[:7]) or (end and month > end[:7]):
                continue
            item = json.loads(
                (settings.warehouse_dir / "months" / f"{month}.json").read_text(encoding="utf-8")
            )
            for name in quality:
                quality[name] += item["quality"][name]
        result.update(
            status="ready" if daily else "empty",
            daily=daily,
            hourly=hourly,
            zones=zones,
            routes=routes,
            quality=quality,
            coverage={
                "start": daily[0]["date"] if daily else None,
                "end": daily[-1]["date"] if daily else None,
            },
            aggregation_note="Spark SQL sur Parquet HDFS en cache MEMORY_AND_DISK. Indicateurs types : médianes de groupes pondérées. Volumes exacts sur les lignes retenues.",
        )
        cache.client.set(key, json.dumps(result), ex=300)
        return result


def main():
    global spark
    logging.basicConfig(level=logging.INFO)
    spark = (
        SparkSession.builder.appName("Flow-NYC-HDFS-Analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.codegen.maxFields", 500)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    threading.Thread(target=refresh, daemon=True).start()
    try:
        uvicorn.run(app, host="127.0.0.1", port=8001, log_level="warning")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
