import json
import logging
from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from services.mobility.rollups import publish_rollups
from traffic.cache import Cache
from traffic.config import Settings

logger = logging.getLogger(__name__)


def save(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value), encoding="utf-8")
    temporary.replace(path)


def main():
    settings = Settings.from_env()
    cache = Cache(settings)
    directory = settings.warehouse_dir / "mobility"
    markers = directory / "months"
    markers.mkdir(parents=True, exist_ok=True)
    sources = sorted((settings.warehouse_dir / "months").glob("*.json"), reverse=True)
    spark = SparkSession.builder.appName("Flow-NYC-Complete-Zone-Connections").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for source in sources:
            month = source.stem
            marker = markers / source.name
            signature = str(source.stat().st_mtime_ns)
            if marker.exists() and json.loads(marker.read_text())["source"] == signature:
                continue
            completed = len(list(markers.glob("*.json")))
            save(
                directory / "status.json",
                {
                    "status": "running",
                    "current_month": month,
                    "completed": completed,
                    "total": len(sources),
                },
            )
            cache.heartbeat("mobility", "running", f"Connexions exhaustives : {month}")
            year, number = month.split("-")
            clean = spark.read.parquet(
                settings.hdfs_url + f"/nyc-traffic/processed/taxi/year={year}/month={number}"
            ).select("date", "location_id", "dropoff_id")
            output = settings.hdfs_url + f"/nyc-traffic/gold/mobility-od-v1/month={month}/data"
            aggregate = clean.groupBy(
                F.col("date").cast("string").alias("date"),
                F.col("location_id").alias("origin_id"),
                F.col("dropoff_id").alias("destination_id"),
            ).agg(F.count("*").alias("trips"))
            aggregate.repartition(2).write.mode("overwrite").parquet(output)
            actual = spark.read.parquet(output).agg(F.sum("trips")).first()[0]
            expected = json.loads(source.read_text())["quality"]["valid_rows"]
            if actual != expected:
                raise ValueError(f"{month}: {actual} courses OD contre {expected} courses retenues")
            save(
                marker,
                {
                    "version": 1,
                    "source": signature,
                    "hdfs": output,
                    "trips": actual,
                    "updated_at": datetime.now(UTC).isoformat(),
                },
            )
            logger.warning("Published complete connections: %s (%s trips)", month, actual)
        publish_rollups(spark, settings)
        save(
            directory / "status.json",
            {
                "status": "complete",
                "completed": len(sources),
                "total": len(sources),
            },
        )
        cache.heartbeat("mobility", "complete", f"{len(sources)} mois, tous les couples de zones")
    except Exception as error:
        save(
            directory / "status.json",
            {
                "status": "error",
                "message": str(error)[:1000],
                "completed": len(list(markers.glob("*.json"))),
                "total": len(sources),
            },
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
