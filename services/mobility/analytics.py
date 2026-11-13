import hashlib
import json
import time
from calendar import monthrange
from collections import Counter
from datetime import date, timedelta
from statistics import median

from pyspark import StorageLevel
from pyspark.sql import functions as F

from services.mobility.busyness import BusynessAnalytics
from traffic.mobility import (
    activity_calendar,
    dense_flows,
    local_time,
    mobility_cache_key,
    mobility_version,
)


class MobilityAnalytics:
    def __init__(self, settings, cache):
        self.settings = settings
        self.cache = cache
        self.rollups = None
        self.rollup_generation = None
        self.reference = None
        self.reference_key = None
        self.activity_rollups = None
        self.activity_generation = None
        self.busyness = BusynessAnalytics(settings, self.cached)

    def cached(self, key, build):
        token = mobility_cache_key("engine", mobility_version(self.settings), {"query": key})
        stored = self.cache.client.get(token)
        if stored:
            return json.loads(stored)
        result = build()
        if result.get("status") not in {"warming", "building"}:
            self.cache.client.set(token, json.dumps(result), ex=86400)
        return result

    def history(self, frame, generation, start, end, zone):
        base = self.cached(
            ["history-base", generation, start, end],
            lambda: self.build_history(frame, start, end, None),
        )
        if base.get("status") == "ready":
            public_key = mobility_cache_key(
                "history", mobility_version(self.settings), {"start": start, "end": end}
            )
            self.cache.client.set(public_key, json.dumps(base), ex=86400, nx=True)
        if not zone or base.get("status") != "ready":
            return base
        heatmap = self.cached(
            ["heatmap", generation, start, end, zone],
            lambda: self.build_zone_heatmap(frame, start, end, zone, base),
        )
        return {
            **base,
            "zone": zone,
            "trips": base["zones"][zone - 1]["trips"],
            "heatmap": heatmap["cells"],
        }

    def build_zone_heatmap(self, frame, start, end, zone, base):
        stored = self.cache.client.hget(self.heatmap_key(start, end), str(zone))
        if stored:
            return {"cells": json.loads(stored)}
        selected = frame.where(
            F.col("date").between(start, end)
            & (F.col("kind") == "zone_hourly")
            & (F.col("location_id") == zone)
        )
        rows = (
            selected.withColumn("weekday", (F.dayofweek(F.to_date("date")) + 5) % 7)
            .groupBy("weekday", "hour")
            .agg(F.sum("trips").alias("trips"))
            .collect()
        )
        values = {(row.weekday, row.hour): row.trips for row in rows}
        return {
            "cells": [
                {
                    **cell,
                    "trips": values.get((cell["weekday"], cell["hour"]), 0),
                    "mean_trips": values.get((cell["weekday"], cell["hour"]), 0) / cell["days"]
                    if cell["days"]
                    else None,
                }
                for cell in base["heatmap"]
            ]
        }

    def heatmap_key(self, start, end):
        return mobility_cache_key(
            "zone-heatmaps", mobility_version(self.settings), {"start": start, "end": end}
        )

    def hourly_source(self, selected, start, end):
        marker = self.settings.warehouse_dir / "mobility" / "rollups.json"
        metadata = json.loads(marker.read_text()) if marker.exists() else {}
        signature = hashlib.sha256(
            (self.settings.warehouse_dir / "gold-manifest.json").read_bytes()
        ).hexdigest()
        if not metadata.get("activity_hdfs") or metadata.get("history_source") != signature:
            return selected.where(F.col("kind") == "zone_hourly").withColumn(
                "weekday", (F.dayofweek(F.to_date("date")) + 5) % 7
            )
        if self.activity_generation != metadata["generation"]:
            if self.activity_rollups is not None:
                self.activity_rollups.unpersist()
            self.activity_rollups = selected.sparkSession.read.parquet(
                metadata["activity_hdfs"]
            ).persist(StorageLevel.MEMORY_AND_DISK)
            self.activity_generation = metadata["generation"]
        included = {month for month in metadata["sources"] if start[:7] <= month <= end[:7]}
        full = {
            month
            for month in included
            if start <= month + "-01"
            and month + f"-{monthrange(int(month[:4]), int(month[5:]))[1]:02d}" <= end
        }
        years = {
            year
            for year in {month[:4] for month in full}
            if {month for month in metadata["sources"] if month.startswith(year)} <= full
        }
        periods = sorted(years | {month for month in full if month[:4] not in years})
        result = self.activity_rollups.where(F.col("period").isin(periods)).select(
            "location_id", "weekday", "hour", "trips"
        )
        boundaries = sorted(included - full)
        if boundaries:
            daily = selected.where(
                (F.col("kind") == "zone_hourly") & F.substring("date", 1, 7).isin(boundaries)
            ).select(
                "location_id",
                ((F.dayofweek(F.to_date("date")) + 5) % 7).alias("weekday"),
                "hour",
                "trips",
            )
            result = result.unionByName(daily)
        return result

    def build_history(self, frame, start, end, zone):
        if frame is None:
            return {"status": "warming"}
        selected = frame.where(F.col("date").between(start, end))
        covered = [
            row["date"]
            for row in selected.where("kind = 'daily'").select("date").distinct().collect()
        ]
        count = len(covered)
        if not count:
            return {"status": "empty"}
        days_by_weekday = Counter(date.fromisoformat(day).weekday() for day in covered)
        aggregated = (
            selected.where("kind = 'zones'")
            .groupBy("location_id")
            .agg(
                F.sum("trips").alias("trips"),
                F.collect_list("trips").alias("days"),
            )
            .collect()
        )
        lookup = {row.location_id: row.asDict() for row in aggregated}
        population_path = self.settings.reference_dir / "zone-population-2020.json"
        population = (
            json.loads(population_path.read_text(encoding="utf-8"))
            if population_path.exists()
            else None
        )
        zones = []
        for location_id in range(1, 264):
            item = lookup.get(location_id, {"trips": 0, "days": []})
            typical = median(item["days"] + [0] * (count - len(item["days"])))
            residents = population["zones"].get(str(location_id)) if population else None
            zones.append(
                {
                    "location_id": location_id,
                    "trips": item["trips"],
                    "mean_daily": item["trips"] / count,
                    "median_daily": typical,
                    "zero_days": count - len(item["days"]),
                    "population": residents,
                    "per_1000_residents": typical * 1000 / residents if residents else None,
                }
            )
        groups = (
            self.hourly_source(selected, start, end)
            .groupBy("location_id", "weekday", "hour")
            .agg(F.sum("trips").alias("trips"))
            .collect()
        )
        values = {(row.location_id, row.weekday, row.hour): row.trips for row in groups}
        city = Counter()
        for row in groups:
            city[(row.weekday, row.hour)] += row.trips

        def cells_for(location_id=None):
            return [
                {
                    "weekday": weekday,
                    "hour": hour,
                    "trips": values.get((location_id, weekday, hour), 0)
                    if location_id
                    else city[(weekday, hour)],
                    "mean_trips": (
                        values.get((location_id, weekday, hour), 0)
                        if location_id
                        else city[(weekday, hour)]
                    )
                    / days_by_weekday[weekday]
                    if days_by_weekday[weekday]
                    else None,
                    "days": days_by_weekday[weekday],
                }
                for weekday in range(7)
                for hour in range(24)
            ]

        key = self.heatmap_key(start, end)
        pipeline = self.cache.client.pipeline()
        pipeline.hset(
            key,
            mapping={
                str(location_id): json.dumps(cells_for(location_id))
                for location_id in range(1, 264)
            },
        )
        pipeline.expire(key, 86400)
        pipeline.zadd("flow:mobility:heatmap-index", {key: time.time()})
        pipeline.execute()
        excess = self.cache.client.zcard("flow:mobility:heatmap-index") - 16
        if excess > 0:
            oldest = self.cache.client.zrange("flow:mobility:heatmap-index", 0, excess - 1)
            self.cache.client.delete(*oldest)
            self.cache.client.zrem("flow:mobility:heatmap-index", *oldest)
        cells = cells_for()
        active = zones[zone - 1]["trips"] if zone else sum(item["trips"] for item in zones)
        return {
            "status": "ready",
            "coverage": {"start": min(covered), "end": max(covered), "days": count},
            "trips": active,
            "zone": zone,
            "zones": zones,
            "heatmap": cells,
            "population": {key: value for key, value in population.items() if key != "zones"}
            if population
            else None,
            "medians": {
                "population": median(
                    [item["population"] for item in zones if item["population"] is not None]
                ),
                "daily_trips": median(
                    [item["median_daily"] for item in zones if item["population"] is not None]
                ),
            }
            if population
            else None,
        }

    def flows(self, spark, start, end):
        directory = self.settings.warehouse_dir / "mobility"
        records = [
            {**json.loads(path.read_text()), "month": path.stem}
            for path in sorted((directory / "months").glob("*.json"))
            if start[:7] <= path.stem <= end[:7]
        ]
        return self.cached(
            ["flows", start, end, [item["source"] for item in records]],
            lambda: self.build_flows(spark, start, end, records),
        )

    def flow_source(self, spark, start, end, records):
        marker = self.settings.warehouse_dir / "mobility" / "rollups.json"
        metadata = json.loads(marker.read_text()) if marker.exists() else None
        if not metadata or any(
            metadata["sources"].get(item["month"]) != item["source"] for item in records
        ):
            return (
                spark.read.parquet(*[item["hdfs"] for item in records])
                .where(F.col("date").between(start, end))
                .select("origin_id", "destination_id", "trips")
            )
        if self.rollup_generation != metadata["generation"]:
            if self.rollups is not None:
                self.rollups.unpersist()
            self.rollups = spark.read.parquet(metadata["hdfs"]).persist(
                StorageLevel.MEMORY_AND_DISK
            )
            self.rollup_generation = metadata["generation"]
        full = {
            item["month"]
            for item in records
            if start <= item["month"] + "-01"
            and item["month"]
            + f"-{monthrange(int(item['month'][:4]), int(item['month'][5:]))[1]:02d}"
            <= end
        }
        years = {
            year
            for year in {month[:4] for month in full}
            if {month for month in metadata["sources"] if month.startswith(year)} <= full
        }
        periods = sorted(years | {month for month in full if month[:4] not in years})
        pieces = []
        if periods:
            pieces.append(
                self.rollups.where(F.col("period").isin(periods)).select(
                    "origin_id", "destination_id", "trips"
                )
            )
        boundaries = [item["hdfs"] for item in records if item["month"] not in full]
        if boundaries:
            pieces.append(
                spark.read.parquet(*boundaries)
                .where(F.col("date").between(start, end))
                .select("origin_id", "destination_id", "trips")
            )
        selected = pieces[0]
        for piece in pieces[1:]:
            selected = selected.unionByName(piece)
        return selected

    def build_flows(self, spark, start, end, records):
        expected = [
            path.stem
            for path in (self.settings.warehouse_dir / "months").glob("*.json")
            if start[:7] <= path.stem <= end[:7]
        ]
        result = {
            "status": "building" if len(records) < len(expected) else "ready",
            "counts": [],
            "total": 0,
            "months": len(records),
            "expected_months": len(expected),
            "start": start,
            "end": end,
        }
        if not records:
            return result
        rows = (
            self.flow_source(spark, start, end, records)
            .groupBy("origin_id", "destination_id")
            .agg(F.sum("trips").alias("trips"))
            .collect()
        )
        result["counts"] = dense_flows(
            (row.origin_id, row.destination_id, row.trips) for row in rows
        )
        result["total"] = sum(result["counts"])
        return result

    def profile(self, spark, origin, destination, band, as_of):
        clock = local_time(as_of)
        profiles = self.cached(
            ["profiles", origin, destination, clock.date().isoformat()],
            lambda: self.build_profiles(spark, origin, destination, clock),
        )
        pipeline = self.cache.client.pipeline()
        choices = {}
        for option in range(4):
            hours = [item for item in profiles["hours"] if item["band"] == option]
            choices[option] = {
                **profiles,
                "hours": hours,
                "band": option,
                "status": "ready"
                if any(item["median"] is not None for item in hours)
                else "insufficient_history",
            }
            key = mobility_cache_key(
                "profile",
                mobility_version(self.settings),
                {"origin": origin, "destination": destination, "band": option, "as_of": as_of},
            )
            pipeline.set(key, json.dumps(choices[option]), ex=86400, nx=True)
        pipeline.execute()
        return choices[band]

    def reference_frame(self, spark, clock, days):
        key = (mobility_version(self.settings), clock.date().isoformat())
        if self.reference_key == key:
            return self.reference
        if self.reference is not None:
            self.reference.unpersist()
            self.reference = None
        self.reference_key = key
        sources = [
            self.settings.hdfs_url
            + f"/nyc-traffic/processed/taxi/year={month[:4]}/month={month[5:]}"
            for month in sorted({day[:7] for day in days})
            if (self.settings.warehouse_dir / "months" / f"{month}.json").exists()
        ]
        if not sources:
            return None
        frames = [
            spark.read.parquet(path).select(
                F.col("pickup").cast("timestamp_ntz").alias("pickup"),
                F.col("dropoff").cast("timestamp_ntz").alias("dropoff"),
                "location_id",
                "dropoff_id",
                "trip_distance",
                "duration_minutes",
            )
            for path in sources
        ]
        selected = frames[0]
        for frame in frames[1:]:
            selected = selected.unionByName(frame)
        cutoff = clock.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
        self.reference = (
            selected.where(
                F.date_format("pickup", "yyyy-MM-dd").isin(days)
                & (F.col("dropoff") < F.lit(cutoff))
            )
            .select(
                "location_id",
                "dropoff_id",
                "duration_minutes",
                F.to_date("pickup").alias("date"),
                F.hour("pickup").alias("hour"),
                F.when(F.col("trip_distance") < 2, 0)
                .when(F.col("trip_distance") < 5, 1)
                .when(F.col("trip_distance") < 10, 2)
                .otherwise(3)
                .alias("band"),
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        return self.reference

    def build_profiles(self, spark, origin, destination, clock):
        cutoff = clock.date()
        days = [
            (cutoff - timedelta(days=offset)).isoformat()
            for offset in range(56, 0, -7)
            if cutoff - timedelta(days=offset) >= date(2017, 1, 1)
        ]
        result = {
            "hours": [],
            "origin": origin,
            "destination": destination,
            "as_of": cutoff.isoformat(),
            "reference_days": days,
            "minimum_trips": 30,
            "minimum_days": 3,
        }
        if not days:
            return result
        source = self.reference_frame(spark, clock, days)
        if source is None:
            return result
        rows = (
            source.where((F.col("location_id") == origin) & (F.col("dropoff_id") == destination))
            .groupBy("band", "hour")
            .agg(
                F.count("*").alias("trips"),
                F.countDistinct("date").alias("days"),
                F.percentile_approx("duration_minutes", [0.25, 0.5, 0.75], 10000).alias(
                    "quantiles"
                ),
            )
            .orderBy("band", "hour")
            .collect()
        )
        result["hours"] = [
            {
                "hour": row.hour,
                "band": row.band,
                "trips": row.trips,
                "days": row.days,
                "q1": row.quantiles[0] if row.trips >= 30 and row.days >= 3 else None,
                "median": row.quantiles[1] if row.trips >= 30 and row.days >= 3 else None,
                "q3": row.quantiles[2] if row.trips >= 30 and row.days >= 3 else None,
            }
            for row in rows
        ]
        return result

    def calendar(self, frame, generation, as_of, zone):
        clock = local_time(as_of)
        return self.cached(
            ["calendar", generation, clock.date().isoformat(), zone],
            lambda: self.build_calendar(frame, as_of, zone),
        )

    def build_calendar(self, frame, as_of, zone):
        if frame is None:
            return {"status": "warming"}
        cutoff = (local_time(as_of).date() - timedelta(days=2)).isoformat()
        selected = frame.where(
            (F.col("date") <= cutoff) & (F.col("kind") == ("zones" if zone else "daily"))
        )
        if zone:
            selected = selected.where(F.col("location_id") == zone)
        values = {row.date: row.trips for row in selected.select("date", "trips").collect()}
        covered = [
            row.date
            for row in frame.where((F.col("date") <= cutoff) & (F.col("kind") == "daily"))
            .select("date")
            .collect()
        ]
        result = activity_calendar(
            [{"date": day, "trips": values.get(day, 0)} for day in covered], as_of
        )
        result.update(status="ready", zone=zone)
        return result
