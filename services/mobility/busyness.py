from datetime import date, datetime, timedelta

from pyspark import StorageLevel
from pyspark.sql import functions as F

from traffic.enrichment import normalize_taxi_frame, retained_taxi_frame
from traffic.mobility import local_time, mobility_version


class BusynessAnalytics:
    def __init__(self, settings, cached):
        self.settings = settings
        self.cached = cached
        self.reference = None
        self.reference_key = None

    def arrivals(self, spark, start, end):
        first = (start.date() - timedelta(days=1)).isoformat()[:7]
        last = end.date().isoformat()[:7]
        months = [
            path.stem
            for path in sorted((self.settings.warehouse_dir / "months").glob("*.json"))
            if first <= path.stem <= last
        ]
        frames = [
            retained_taxi_frame(
                normalize_taxi_frame(
                    spark.read.parquet(
                        self.settings.hdfs_url
                        + f"/nyc-traffic/raw/yellow/{month[:4]}/yellow_tripdata_{month}.parquet"
                    )
                ),
                month,
            ).select("dropoff_id", F.col("dropoff").alias("arrival"))
            for month in months
        ]
        if not frames:
            return None
        selected = frames[0]
        for frame in frames[1:]:
            selected = selected.unionByName(frame)
        return selected.where(
            (F.col("arrival") >= F.lit(start.isoformat()).cast("timestamp_ntz"))
            & (F.col("arrival") < F.lit(end.isoformat()).cast("timestamp_ntz"))
        )

    def profile(self, spark, zone, day):
        return self.cached(
            ["busyness-profile-local-v2", zone, day], lambda: self.build_profile(spark, zone, day)
        )

    def build_profile(self, spark, zone, day):
        current = date.fromisoformat(day)
        days = [
            (current - timedelta(days=offset)).isoformat()
            for offset in range(56, 0, -7)
            if current - timedelta(days=offset) >= date(2017, 1, 1)
            and (
                self.settings.warehouse_dir
                / "months"
                / f"{(current - timedelta(days=offset)).isoformat()[:7]}.json"
            ).exists()
        ]
        result = {
            "status": "insufficient_history",
            "zone": zone,
            "date": day,
            "reference_days": days,
            "minutes": [None] * 1440,
        }
        if len(days) < 4:
            return result
        key = (mobility_version(self.settings), day)
        if self.reference_key != key:
            if self.reference is not None:
                self.reference.unpersist()
            start, end = (
                datetime.fromisoformat(days[0]),
                datetime.fromisoformat(days[-1]) + timedelta(days=1),
            )
            source = self.arrivals(spark, start, end)
            if source is None:
                return result
            self.reference = (
                source.where(F.date_format("arrival", "yyyy-MM-dd").isin(days))
                .select(
                    "dropoff_id", (F.hour("arrival") * 60 + F.minute("arrival")).alias("minute")
                )
                .persist(StorageLevel.MEMORY_AND_DISK)
            )
            self.reference_key = key
        rows = self.reference.where(F.col("dropoff_id") == zone).groupBy("minute").count().collect()
        minutes = [0.0] * 1440
        for row in rows:
            minutes[row.minute] = row["count"] / len(days)
        return {**result, "status": "ready", "minutes": minutes}

    def snapshot(self, spark, zone, at):
        clock = local_time(at).replace(second=0, microsecond=0)
        return self.cached(
            ["busyness-snapshot-local-v2", zone, clock.isoformat()],
            lambda: self.build_snapshot(spark, zone, clock),
        )

    def build_snapshot(self, spark, zone, clock):
        start = clock.replace(minute=0, second=0, microsecond=0)
        source = self.arrivals(spark, start.replace(tzinfo=None), clock.replace(tzinfo=None))
        minutes = [0] * 60
        if source is not None:
            for row in (
                source.where(F.col("dropoff_id") == zone)
                .groupBy(F.minute("arrival").alias("minute"))
                .count()
                .collect()
            ):
                minutes[row.minute] = row["count"]
        return {
            "status": "ready",
            "zone": zone,
            "source": "snapshot",
            "run_status": None,
            "date": clock.date().isoformat(),
            "clock": clock.isoformat(),
            "window_start": start.isoformat(),
            "window_end": clock.isoformat(),
            "minutes": minutes,
        }
