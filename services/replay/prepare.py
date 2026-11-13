import argparse
import hashlib
import json
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from services.historical.cleaning import cleaned_month
from traffic.config import Settings
from traffic.exploration import OPTIONAL_EVENT_FIELDS, recent_snapshot
from traffic.simulation import SimulationRepository, timestamp

NY = ZoneInfo("America/New_York")
ENRICH_RECENT = """
local updates=cjson.decode(ARGV[1])
local changed=0
for id,fields in pairs(updates) do
  local raw=redis.call('HGET',KEYS[1],id)
  if raw then
    local event=cjson.decode(raw)
    for name,value in pairs(fields) do event[name]=value end
    redis.call('HSET',KEYS[1],id,cjson.encode(event))
    changed=changed+1
  end
end
return changed
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--refresh-existing", action="store_true")
    args = parser.parse_args()
    settings = Settings.from_env()
    repository = SimulationRepository(settings)
    run = repository.get(args.run_id)
    accepted = {"running", "paused"} if args.refresh_existing else {"preparing"}
    if not run or run["status"] not in accepted:
        return
    if args.refresh_existing and not run.get("chunk_file"):
        raise ValueError("No current prepared chunk to enrich")
    recent_ids = (
        set(repository.client.hkeys("flow:run:" + run["id"] + ":bodies"))
        if args.refresh_existing
        else set()
    )
    recent_updates = {}
    start = timestamp(run["chunk_start"]).astimezone(NY)
    end = timestamp(run["chunk_end"]).astimezone(NY)
    months = {
        (start - timedelta(hours=6)).strftime("%Y-%m"),
        start.strftime("%Y-%m"),
        (end - timedelta(seconds=1)).strftime("%Y-%m"),
    }
    sources = [
        path
        for path in sorted((settings.project_root / "NYC-YELLOW-TAXI-DATA").rglob("*.parquet"))
        if path.stem[-7:] in months
    ]
    spark = (
        SparkSession.builder.appName("Flow-NYC-Replay-Preparation")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        frame = None
        for source in sources:
            current = cleaned_month(spark, source).withColumn("source_file", F.lit(source.name))
            current = current.where(
                (
                    F.col("dropoff")
                    >= F.lit(start.replace(tzinfo=None).isoformat()).cast("timestamp_ntz")
                )
                & (
                    F.col("dropoff")
                    < F.lit(end.replace(tzinfo=None).isoformat()).cast("timestamp_ntz")
                )
            )
            frame = current if frame is None else frame.unionByName(current)
        if frame is None:
            raise ValueError("No source file for selected simulation dates")
        frame = frame.orderBy(
            "dropoff", "pickup", "location_id", "dropoff_id", "trip_distance"
        ).select(
            F.date_format("pickup", "yyyy-MM-dd'T'HH:mm:ss").alias("pickup"),
            F.date_format("dropoff", "yyyy-MM-dd'T'HH:mm:ss").alias("dropoff"),
            "location_id",
            "dropoff_id",
            "trip_distance",
            "duration_minutes",
            "speed_mph",
            "source_file",
            *OPTIONAL_EVENT_FIELDS,
        )
        directory = settings.runtime_dir / "replay" / run["id"]
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{start.strftime('%Y%m%dT%H%M%S')}.jsonl"
        temporary = target.with_suffix(".tmp")
        count = 0
        distance = duration = 0.0
        original = target.open(encoding="utf-8") if args.refresh_existing else None
        original_count = 0
        original_distance = original_duration = 0.0
        with temporary.open("w", encoding="utf-8") as stream:
            for index, row in enumerate(frame.toLocalIterator()):
                value = row.asDict()
                pickup = (
                    datetime.fromisoformat(value["pickup"])
                    .replace(tzinfo=NY)
                    .astimezone(ZoneInfo("UTC"))
                    .isoformat()
                )
                observed = (
                    datetime.fromisoformat(value["dropoff"])
                    .replace(tzinfo=NY)
                    .astimezone(ZoneInfo("UTC"))
                    .isoformat()
                )
                event = {
                    "run_id": run["id"],
                    "event_id": hashlib.sha256(
                        f"{value['source_file']}:{start.isoformat()}:{index}".encode()
                    ).hexdigest(),
                    "source": "taxi_replay",
                    "pickup_at": pickup,
                    "observed_at": observed,
                    "pickup_zone": value["location_id"],
                    "dropoff_zone": value["dropoff_id"],
                    "distance_miles": value["trip_distance"],
                    "duration_minutes": value["duration_minutes"],
                    "speed_mph": value["speed_mph"],
                    **{field: value[field] for field in OPTIONAL_EVENT_FIELDS},
                }
                if original is not None:
                    line = next(original, None)
                    if line is None:
                        raise ValueError("Enrichment changes the prepared chunk event count")
                    previous = json.loads(line)
                    for field in ("pickup_at", "observed_at", "pickup_zone", "dropoff_zone"):
                        if event[field] != previous[field]:
                            raise ValueError("Enrichment changes the prepared chunk chronology")
                    for field in ("distance_miles", "duration_minutes", "speed_mph"):
                        if abs(event[field] - previous[field]) > 1e-6:
                            raise ValueError("Enrichment changes a prepared trip metric")
                    event["event_id"] = previous["event_id"]
                    if event["event_id"] in recent_ids:
                        recent_updates[event["event_id"]] = {
                            field: event[field] for field in OPTIONAL_EVENT_FIELDS
                        }
                    original_count += 1
                    original_distance += previous["distance_miles"]
                    original_duration += previous["duration_minutes"]
                stream.write(json.dumps(event, separators=(",", ":")) + "\n")
                count += 1
                distance += value["trip_distance"]
                duration += value["duration_minutes"]
        if original is not None:
            extra = next(original, None)
            original.close()
            if extra or count != original_count:
                raise ValueError("Enrichment changes the prepared chunk event count")
            if (
                abs(distance - original_distance) > 0.001
                or abs(duration - original_duration) > 0.001
            ):
                raise ValueError("Enrichment changes the prepared totals")
        temporary.replace(target)
        if recent_updates:
            repository.client.eval(
                ENRICH_RECENT,
                1,
                "flow:run:" + run["id"] + ":bodies",
                json.dumps(recent_updates),
            )
            snapshot = recent_snapshot(repository.recent_events(run["id"]), settings.reference_dir)
            if snapshot is not None:
                repository.client.set("flow:run:" + run["id"] + ":insights", json.dumps(snapshot))
        current = repository.get(run["id"])
        if not args.refresh_existing and current["status"] == "preparing":
            repository.update(
                run["id"],
                status="running",
                chunk_file=str(target),
                chunk_sent=0,
                prepared=current["prepared"] + count,
                expected_distance=current["expected_distance"] + distance,
                expected_duration=current["expected_duration"] + duration,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
