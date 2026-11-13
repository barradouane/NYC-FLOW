import argparse
import json
import logging
import re
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from traffic.config import Settings

ROOT = Path(__file__).resolve().parents[2]
logger = logging.getLogger(__name__)


def save_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    for attempt in range(20):
        try:
            temporary.replace(path)
            return
        except PermissionError:
            if attempt == 19:
                raise
            time.sleep(0.05)


def summarize(frame, columns: list[str]) -> list[dict]:
    result = frame.groupBy(*columns).agg(
        F.count("*").alias("trips"),
        F.percentile_approx("duration_minutes", 0.5, 100).alias("median_duration_minutes"),
        F.percentile_approx("speed_mph", 0.5, 100).alias("median_speed_mph"),
        F.avg("trip_distance").alias("avg_distance_miles"),
    )
    return [row.asDict() for row in result.collect()]


def process_file(
    spark: SparkSession, source: Path, warehouse: Path, force: bool, hdfs: str | None
) -> None:
    month = re.search(r"(\d{4})-(\d{2})", source.stem)
    if month is None:
        raise ValueError(f"Invalid monthly filename: {source.name}")
    year, number = map(int, month.groups())
    key = f"{year:04d}-{number:02d}"
    marker = warehouse / "months" / f"{key}.json"
    identity = {
        "file": source.name,
        "size": source.stat().st_size,
        "mtime_ns": source.stat().st_mtime_ns,
    }
    if marker.exists() and not force:
        previous = json.loads(marker.read_text(encoding="utf-8"))
        if previous.get("identity") == identity and (not hdfs or previous.get("hdfs") == hdfs):
            logger.info("Already processed: %s", source.name)
            return
    raw = spark.read.parquet(
        Settings.from_env().hdfs_url
        + "/nyc-traffic/raw/yellow/"
        + source.parent.name
        + "/"
        + source.name
    )
    start = f"{year:04d}-{number:02d}-01"
    next_year, next_month = (year + 1, 1) if number == 12 else (year, number + 1)
    end = f"{next_year:04d}-{next_month:02d}-01"
    enriched = raw.select(
        F.col("tpep_pickup_datetime").alias("pickup"),
        F.col("tpep_dropoff_datetime").alias("dropoff"),
        F.col("PULocationID").cast("int").alias("location_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_id"),
        F.col("trip_distance").cast("double").alias("trip_distance"),
    ).withColumn(
        "duration_minutes", F.timestamp_diff("SECOND", F.col("pickup"), F.col("dropoff")) / 60
    )
    enriched = enriched.withColumn(
        "speed_mph",
        F.col("trip_distance")
        * 60
        / F.when(F.col("duration_minutes") > 0, F.col("duration_minutes")),
    )
    valid = (
        (F.col("pickup") >= F.lit(start).cast("timestamp"))
        & (F.col("pickup") < F.lit(end).cast("timestamp"))
        & F.col("location_id").between(1, 263)
        & F.col("dropoff_id").between(1, 263)
        & F.col("duration_minutes").between(1, 360)
        & (F.col("trip_distance") > 0)
        & F.col("speed_mph").between(0.1, 80)
    )
    quality = (
        enriched.agg(
            F.count("*").alias("raw_rows"), F.sum(F.when(valid, 1).otherwise(0)).alias("valid_rows")
        )
        .first()
        .asDict()
    )
    quality["valid_rows"] = quality["valid_rows"] or 0
    quality["rejected_rows"] = quality["raw_rows"] - quality["valid_rows"]
    daily_quality = {}
    for row in (
        enriched.withColumn("date", F.date_format("pickup", "yyyy-MM-dd"))
        .groupBy("date")
        .agg(
            F.count("*").alias("raw_rows"), F.sum(F.when(valid, 1).otherwise(0)).alias("valid_rows")
        )
        .collect()
    ):
        entry = row.asDict()
        day = entry.pop("date")
        entry["valid_rows"] = entry["valid_rows"] or 0
        entry["rejected_rows"] = entry["raw_rows"] - entry["valid_rows"]
        daily_quality[day] = entry
    clean = (
        enriched.filter(valid)
        .withColumn("date", F.date_format("pickup", "yyyy-MM-dd"))
        .withColumn("hour", F.hour("pickup"))
        .repartition(8, "date")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    try:
        groups = {
            "daily": summarize(clean, ["date"]),
            "hourly": summarize(clean, ["date", "hour"]),
            "zones": summarize(clean, ["date", "location_id"]),
            "zone_hourly": summarize(clean, ["date", "location_id", "hour"]),
            "routes": summarize(clean, ["date", "location_id", "dropoff_id"]),
        }
        days = defaultdict(lambda: {name: [] for name in groups})
        for name, rows in groups.items():
            for row in rows:
                day = row.pop("date")
                if name == "daily":
                    row["date"] = day
                if name == "routes":
                    row["pickup_id"] = row.pop("location_id")
                days[day][name].append(row)
        generated = datetime.now(UTC).isoformat()
        for day, values in days.items():
            values["routes"] = sorted(values["routes"], key=lambda row: row["trips"], reverse=True)[
                :100
            ]
            payload = {
                "status": "ready",
                "generated_at": generated,
                "files": [source.name],
                "coverage": {"start": day, "end": day},
                "quality": daily_quality[day],
                "method": "approximate_group_medians",
                **values,
            }
            save_json(warehouse / "days" / f"{day}.json", payload)
        if hdfs:
            target = f"{hdfs.rstrip('/')}/nyc-traffic/processed/taxi/year={year}/month={number:02d}"
            clean.write.mode("overwrite").parquet(target)
        month_payload = {
            "identity": identity,
            "quality": quality,
            "generated_at": generated,
            "days": sorted(days),
            "hdfs": hdfs,
        }
        save_json(marker, month_payload)
        logger.info(
            "Processed %s: %s valid / %s rows", key, quality["valid_rows"], quality["raw_rows"]
        )
    finally:
        clean.unpersist()


def publish_manifest(warehouse: Path) -> None:
    months = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted((warehouse / "months").glob("*.json"))
    ]
    days = sorted(day for month in months for day in month["days"])
    quality = {
        name: sum(month["quality"][name] for month in months)
        for name in ("raw_rows", "valid_rows", "rejected_rows")
    }
    save_json(
        warehouse / "history.json",
        {
            "status": "ready" if days else "empty",
            "generated_at": datetime.now(UTC).isoformat(),
            "files": [month["identity"]["file"] for month in months],
            "quality": quality,
            "coverage": {"start": days[0] if days else None, "end": days[-1] if days else None},
            "daily": [],
            "hourly": [],
            "zones": [],
            "routes": [],
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", type=Path)
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--hdfs", default=None)
    parser.add_argument("--start-month")
    parser.add_argument("--end-month")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sources = sorted((ROOT / "NYC-YELLOW-TAXI-DATA").rglob("*.parquet"))
    candidates = list(reversed(sources))
    if args.start_month:
        candidates = [path for path in candidates if path.stem[-7:] >= args.start_month]
    if args.end_month:
        candidates = [path for path in candidates if path.stem[-7:] <= args.end_month]
    files = [args.file.resolve()] if args.file else candidates if args.all else candidates[:1]
    if not files:
        raise SystemExit("No Yellow Taxi Parquet files found")
    warehouse = Settings.from_env().warehouse_dir
    spark = (
        SparkSession.builder.appName("NYC-Traffic-Historical")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        for index, source in enumerate(files):
            save_json(
                warehouse / "import-status.json",
                {
                    "status": "running",
                    "current_file": source.name,
                    "completed": index,
                    "total": len(files),
                    "updated_at": datetime.now(UTC).isoformat(),
                },
            )
            process_file(spark, source, warehouse, args.force, args.hdfs)
            publish_manifest(warehouse)
        save_json(
            warehouse / "import-status.json",
            {
                "status": "complete",
                "current_file": None,
                "completed": len(files),
                "total": len(files),
                "updated_at": datetime.now(UTC).isoformat(),
            },
        )
    except Exception as error:
        save_json(
            warehouse / "import-status.json",
            {
                "status": "error",
                "message": str(error)[:500],
                "updated_at": datetime.now(UTC).isoformat(),
            },
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
