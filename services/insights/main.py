import argparse
import csv
import json
import logging
from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from traffic.cache import Cache
from traffic.config import Settings
from traffic.enrichment import (
    MONEY_FIELDS,
    SOURCE_COLUMNS,
    normalize_taxi_frame,
    retained_taxi_frame,
    source_column_map,
)

VERSION = 2
BOROUGHS = ("Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island", "EWR", "Unknown")
CATEGORIES = {
    "payment": ("payment_type", [0, 1, 2, 3, 4, 5, 6]),
    "vendor": ("vendor_id", [1, 2, 4, 6, 7]),
    "rate": ("rate_code_id", [1, 2, 3, 4, 5, 6, 99]),
    "passengers": ("passenger_count", [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
}
COHORTS = (
    [
        ("payment", label, "payment_type", (code,))
        for code, label in enumerate(
            ("Flex Fare", "Carte", "Espèces", "Sans paiement", "Litige", "Inconnu", "Annulation")
        )
    ]
    + [
        ("vendor", label, "vendor_id", (code,))
        for code, label in ((1, "CMT"), (2, "Curb"), (4, "Code 4"), (6, "Myle"), (7, "Helix"))
    ]
    + [
        ("rate", label, "rate_code_id", (code,))
        for code, label in (
            (1, "Standard"),
            (2, "JFK"),
            (3, "Newark"),
            (4, "Nassau / Westchester"),
            (5, "Négocié"),
            (6, "Collectif"),
            (99, "Code 99"),
        )
    ]
    + [
        ("passengers", "1 passager", "passenger_count", (1,)),
        ("passengers", "2 passagers", "passenger_count", (2,)),
        ("passengers", "3 à 6 passagers", "passenger_count", (3, 4, 5, 6)),
        ("passengers", "Zéro renseigné", "passenger_count", (0,)),
        ("store", "Différé", "store_and_fwd_flag", ("Y",)),
        ("store", "Transmission normale", "store_and_fwd_flag", ("N",)),
    ]
    + [
        ("request", code, "request_source", (code,))
        for code in ("HV0003", "HV0005", "A", "EH0004", "EH0010", "CC")
    ]
)
for _dimension, _name in (
    ("payment", "payment_type"),
    ("vendor", "vendor_id"),
    ("rate", "rate_code_id"),
    ("passengers", "passenger_count"),
    ("store", "store_and_fwd_flag"),
    ("request", "request_source"),
):
    _values = tuple(
        value
        for dim, _, name, values in COHORTS
        if dim == _dimension and name == _name
        for value in values
    )
    COHORTS.extend(
        [
            (_dimension, "Autres codes", "?" + _name, _values),
            (_dimension, "Non renseigné", "!" + _name, ()),
        ]
    )
COHORTS.extend(
    [
        ("airport", "Aéroports JFK / LGA / EWR", "@airport", (1,)),
        ("airport", "Autres trajets", "@airport", (0,)),
    ]
)
logger = logging.getLogger(__name__)


def save(path, value):
    from services.historical.main import save_json

    save_json(path, value)


def money_value(name):
    value = F.col(name)
    return F.when(value.between(0, 10000), value)


def aggregate(frame):
    financial = money_value("total_amount")
    fare = money_value("fare_amount")
    tip = money_value("tip_amount")
    card_tip = (F.col("payment_type") == 1) & (fare > 0) & tip.isNotNull()
    stats = [
        F.count("*").alias("trips"),
        F.sum("trip_distance").alias("distance_sum"),
        F.sum("duration_minutes").alias("duration_sum"),
        F.sum("speed_mph").alias("speed_sum"),
        F.sum(F.when(F.col("passenger_count").between(1, 9), F.col("passenger_count"))).alias(
            "passengers_sum"
        ),
        F.count(F.when(F.col("passenger_count").between(1, 9), 1)).alias("passengers_n"),
        F.count(F.when(F.col("speed_mph") < 10, 1)).alias("slow_n"),
        F.count(F.when(F.col("tolls_amount") > 0, 1)).alias("toll_n"),
        F.count(
            F.when(
                F.col("location_id").isin(1, 132, 138) | F.col("dropoff_id").isin(1, 132, 138), 1
            )
        ).alias("airport_n"),
        F.count(F.when(F.hour("pickup").isin(22, 23, 0, 1, 2, 3, 4, 5), 1)).alias("night_n"),
        F.count(F.when(F.dayofweek("pickup").isin(1, 7), 1)).alias("weekend_n"),
        F.count(F.when(F.col("total_amount") < 0, 1)).alias("refund_n"),
        F.count(F.when(card_tip, 1)).alias("card_tip_n"),
        F.sum(F.when(card_tip, tip)).alias("card_tip_sum"),
        F.sum(F.when(card_tip, fare)).alias("card_fare_sum"),
        F.count(F.when(F.upper("store_and_fwd_flag") == "Y", 1)).alias("stored_n"),
        F.count(F.when(F.upper("store_and_fwd_flag") == "N", 1)).alias("direct_n"),
        F.count(F.when(F.col("payment_type") == 1, 1)).alias("card_n"),
        F.count(F.when(F.col("payment_type") == 2, 1)).alias("cash_n"),
        F.sum(F.when(F.col("speed_mph") < 10, F.col("duration_minutes"))).alias(
            "slow_duration_sum"
        ),
        F.sum(F.when(financial.isNotNull(), F.col("duration_minutes"))).alias(
            "financial_duration_sum"
        ),
        F.sum(F.when(financial.isNotNull(), F.col("trip_distance"))).alias("paired_distance_sum"),
        F.sum(F.when(financial.isNotNull(), F.col("trip_distance") * F.col("trip_distance"))).alias(
            "paired_distance_squared_sum"
        ),
        F.sum(financial * financial).alias("paired_amount_squared_sum"),
        F.sum(financial * F.col("trip_distance")).alias("paired_distance_amount_sum"),
        F.sum(
            F.when(
                F.col("location_id").isin(1, 132, 138) | F.col("dropoff_id").isin(1, 132, 138),
                financial,
            )
        ).alias("airport_amount_sum"),
        F.count(
            F.when(
                (F.col("location_id").isin(1, 132, 138) | F.col("dropoff_id").isin(1, 132, 138))
                & financial.isNotNull(),
                1,
            )
        ).alias("airport_financial_n"),
    ]
    for name in SOURCE_COLUMNS:
        stats.append(F.count(name).alias("observed_" + name))
    for name in MONEY_FIELDS:
        stats.extend(
            [
                F.sum(money_value(name)).alias(name + "_sum"),
                F.count(money_value(name)).alias(name + "_n"),
            ]
        )
    for index, (_, _, name, values) in enumerate(COHORTS):
        if name == "@airport":
            airport = F.col("location_id").isin(1, 132, 138) | F.col("dropoff_id").isin(1, 132, 138)
            selected = airport if values[0] else ~airport
        elif name.startswith("!"):
            selected = F.col(name[1:]).isNull()
        elif name.startswith("?"):
            selected = F.col(name[1:]).isNotNull() & ~F.col(name[1:]).isin(*values)
        else:
            selected = F.col(name).isin(*values)
        stats.extend(
            [
                F.count(F.when(selected, 1)).alias(f"cohort_{index}_n"),
                F.sum(F.when(selected, financial)).alias(f"cohort_{index}_amount"),
                F.count(F.when(selected & financial.isNotNull(), 1)).alias(
                    f"cohort_{index}_financial_n"
                ),
                F.sum(F.when(selected, F.col("duration_minutes"))).alias(
                    f"cohort_{index}_duration"
                ),
                F.sum(F.when(selected, F.col("speed_mph"))).alias(f"cohort_{index}_speed"),
            ]
        )
    for index, borough in enumerate(BOROUGHS):
        selected = F.col("destination") == borough
        stats.extend(
            [
                F.count(F.when(selected, 1)).alias(f"flow_{index}_n"),
                F.sum(F.when(selected, F.col("duration_minutes"))).alias(f"flow_{index}_duration"),
                F.sum(F.when(selected, F.col("speed_mph"))).alias(f"flow_{index}_speed"),
                F.sum(F.when(selected, financial)).alias(f"flow_{index}_amount"),
                F.count(F.when(selected & financial.isNotNull(), 1)).alias(
                    f"flow_{index}_financial_n"
                ),
            ]
        )
    return frame.groupBy(
        F.date_format("pickup", "yyyy-MM-dd").alias("date"), "location_id", "origin"
    ).agg(*stats)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--file")
    parser.add_argument("--start-month")
    parser.add_argument("--end-month")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    settings = Settings.from_env()
    cache = Cache(settings)
    target = settings.warehouse_dir / "insights"
    markers = target / "months"
    markers.mkdir(parents=True, exist_ok=True)
    sources = json.loads(
        (settings.warehouse_dir / "raw-manifest.json").read_text(encoding="utf-8")
    )["files"]
    sources = [
        item
        for item in reversed(sources)
        if (not args.start_month or item["file"][-15:-8] >= args.start_month)
        and (not args.end_month or item["file"][-15:-8] <= args.end_month)
    ]
    if args.file:
        sources = [
            item
            for item in sources
            if item["file"].endswith(args.file.replace("\\", "/").split("/")[-1])
        ]
    elif not args.all:
        sources = sources[:1]
    spark = (
        SparkSession.builder.appName("Flow-NYC-All-Column-Insights")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.codegen.maxFields", 500)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    with (settings.reference_dir / "taxi_zone_lookup.csv").open(encoding="utf-8-sig") as stream:
        lookup = {int(row["LocationID"]): row["Borough"] for row in csv.DictReader(stream)}
    mapping = F.create_map(*[F.lit(value) for pair in lookup.items() for value in pair])
    try:
        for source in sources:
            month = source["file"][-15:-8]
            marker = markers / (month + ".json")
            if marker.exists() and not args.force:
                cached = json.loads(marker.read_text(encoding="utf-8"))
                if cached.get("version") == VERSION and cached.get("bytes") == source["bytes"]:
                    continue
            completed = len(list(markers.glob("*.json")))
            save(
                target / "status.json",
                {"status": "running", "current_month": month, "completed": completed, "total": 117},
            )
            cache.heartbeat(
                "insights", "running", f"Toutes les colonnes : {month}, {completed}/117 mois"
            )
            raw = spark.read.parquet(
                settings.hdfs_url + "/nyc-traffic/raw/yellow/" + source["file"]
            )
            names = source_column_map(raw)
            aliases = {name for name in names.values() if name}
            unknown = [name for name in raw.columns if name not in aliases]
            clean = (
                retained_taxi_frame(normalize_taxi_frame(raw), month)
                .withColumn("origin", F.coalesce(mapping[F.col("location_id")], F.lit("Unknown")))
                .withColumn(
                    "destination", F.coalesce(mapping[F.col("dropoff_id")], F.lit("Unknown"))
                )
            )
            output = settings.hdfs_url + "/nyc-traffic/gold/insights-v2/month=" + month + "/data"
            aggregate(clean.repartition(8, F.date_format("pickup", "yyyy-MM-dd"))).repartition(
                1
            ).write.mode("overwrite").parquet(output)
            save(
                marker,
                {
                    "version": VERSION,
                    "month": month,
                    "bytes": source["bytes"],
                    "source_columns": raw.columns,
                    "field_sources": names,
                    "unknown_columns": unknown,
                    "hdfs": output,
                    "updated_at": datetime.now(UTC).isoformat(),
                },
            )
            logger.warning("Published all-column insights: %s", month)
        completed = len(list(markers.glob("*.json")))
        save(target / "status.json", {"status": "complete", "completed": completed, "total": 117})
        cache.heartbeat("insights", "complete", f"Toutes les colonnes : {completed}/117 mois")
    except Exception as error:
        save(
            target / "status.json",
            {
                "status": "error",
                "message": str(error)[:1000],
                "completed": len(list(markers.glob("*.json"))),
                "total": 117,
            },
        )
        cache.heartbeat("insights", "error", str(error)[:300])
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
