import hashlib
import json
import math

from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

from services.insights.main import BOROUGHS, COHORTS, VERSION
from traffic.enrichment import FIELD_LABELS, MONEY_FIELDS, SOURCE_COLUMNS
from traffic.exploration import build_exploration, ratio


class HistoricalInsights:
    def __init__(self, settings, cache):
        self.settings = settings
        self.cache = cache
        self.frame = None
        self.months = []
        self.signatures = {}
        self.generation = None

    def progress(self):
        path = self.settings.warehouse_dir / "insights" / "status.json"
        return (
            json.loads(path.read_text(encoding="utf-8"))
            if path.exists()
            else {"status": "building", "completed": 0, "total": 117}
        )

    def refresh(self, spark, force=False):
        directory = self.settings.warehouse_dir / "insights" / "months"
        published = {}
        for path in sorted(directory.glob("*.json")):
            item = json.loads(path.read_text(encoding="utf-8"))
            if item.get("version") == VERSION:
                published[path.stem] = (str(path.stat().st_mtime_ns), item["hdfs"])
        signatures = {month: record[0] for month, record in published.items()}
        if not published or signatures == self.signatures:
            return
        complete = self.progress().get("status") == "complete"
        if (
            not force
            and self.frame is not None
            and not complete
            and len(published) - len(self.months) < 6
        ):
            return
        if self.frame is not None:
            self.frame.unpersist(blocking=True)
        paths = [record[1] for record in published.values()]
        self.frame = (
            spark.read.option("recursiveFileLookup", "true")
            .parquet(*paths)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        self.frame.count()
        self.months = sorted(published)
        self.signatures = signatures
        self.generation = hashlib.sha256(
            json.dumps([VERSION, 1, signatures], sort_keys=True).encode()
        ).hexdigest()
        self.cache.client.set(
            "flow:insights:availability",
            json.dumps({"months": self.months, "generation": self.generation, "version": VERSION}),
        )

    def empty(self):
        return {
            "status": "building",
            "coverage": {
                "start": None,
                "end": None,
                "months": len(self.months),
                "total_months": 117,
            },
            "summary": {},
            "cards": [],
            "flows": [],
            "segments": [],
            "heatmap": [],
            "monthly": [],
            "fields": [],
            "progress": self.progress(),
        }

    @staticmethod
    def summary(values):
        trips = int(values.get("trips") or 0)
        financial = values.get("total_amount_n", 0)
        passengers = values.get("passengers_n", 0)
        solo = next(
            (
                values.get(f"cohort_{index}_n", 0)
                for index, (dimension, label, _, _) in enumerate(COHORTS)
                if dimension == "passengers" and label == "1 passager"
            ),
            0,
        )
        known_payment = sum(
            values.get(f"cohort_{index}_n", 0)
            for index, (dimension, _, name, _) in enumerate(COHORTS)
            if dimension == "payment" and not name.startswith(("!", "?"))
        )
        airport_financial = values.get("airport_financial_n", 0)
        result = {
            "trips": trips,
            "total_amount": values.get("total_amount_sum") if financial else None,
            "mean_total_amount": ratio(values.get("total_amount_sum", 0), financial),
            "mean_fare_amount": ratio(
                values.get("fare_amount_sum", 0), values.get("fare_amount_n", 0)
            ),
            "mean_distance_miles": ratio(values.get("distance_sum", 0), trips),
            "mean_duration_minutes": ratio(values.get("duration_sum", 0), trips),
            "mean_speed_mph": ratio(values.get("speed_sum", 0), trips),
            "mean_passengers": ratio(
                values.get("passengers_sum", 0), values.get("passengers_n", 0)
            ),
            "financial_trips": int(financial),
            "card_tip_trips": int(values.get("card_tip_n", 0)),
            "passenger_trips": int(passengers),
            "payment_trips": int(known_payment),
            "card_share": ratio(values.get("card_n", 0), known_payment),
            "cash_share": ratio(values.get("cash_n", 0), known_payment),
            "solo_share": ratio(solo, passengers),
            "e_tip_rate": ratio(values.get("card_tip_sum", 0), values.get("card_fare_sum", 0)),
            "slow_share": ratio(values.get("slow_n", 0), trips),
            "slow_duration_share": ratio(
                values.get("slow_duration_sum", 0), values.get("duration_sum", 0)
            ),
            "amount_per_minute": ratio(
                values.get("total_amount_sum", 0), values.get("financial_duration_sum", 0)
            ),
            "toll_share": ratio(values.get("toll_n", 0), values.get("observed_tolls_amount", 0)),
            "airport_share": ratio(values.get("airport_n", 0), trips),
            "night_share": ratio(values.get("night_n", 0), trips),
            "weekend_share": ratio(values.get("weekend_n", 0), trips),
            "stored_share": ratio(
                values.get("stored_n", 0), values.get("stored_n", 0) + values.get("direct_n", 0)
            ),
            "refund_share": ratio(
                values.get("refund_n", 0), values.get("observed_total_amount", 0)
            ),
            "mean_airport_amount": ratio(values.get("airport_amount_sum", 0), airport_financial),
            "mean_city_amount": ratio(
                values.get("total_amount_sum", 0) - values.get("airport_amount_sum", 0),
                financial - airport_financial,
            ),
        }
        n = financial
        x, y = values.get("paired_distance_sum", 0), values.get("total_amount_sum", 0)
        variance_x = n * values.get("paired_distance_squared_sum", 0) - x * x
        variance_y = n * values.get("paired_amount_squared_sum", 0) - y * y
        if variance_x > 0 and variance_y > 0:
            result["distance_price_correlation"] = max(
                -1.0,
                min(
                    1.0,
                    (n * values.get("paired_distance_amount_sum", 0) - x * y)
                    / math.sqrt(variance_x * variance_y),
                ),
            )
        return result

    def query(self, spark, legacy, start=None, end=None, zone=None):
        self.refresh(spark)
        if self.frame is None:
            return self.empty()
        key = (
            "flow:insights:query:"
            + hashlib.sha256(json.dumps([self.generation, start, end, zone]).encode()).hexdigest()
        )
        cached = self.cache.client.get(key)
        if cached:
            result = json.loads(cached)
            result["progress"] = self.progress()
            return result
        selected = self.frame.where(
            F.col("date").between(start or "2017-01-01", end or "2026-09-30")
        )
        if zone:
            selected = selected.where(F.col("location_id") == zone)
        names = [
            field.name
            for field in selected.schema
            if isinstance(field.dataType, NumericType) and field.name != "location_id"
        ]
        grouped = selected.groupBy("origin").agg(
            *[F.sum(name).alias(name) for name in names],
            F.min("date").alias("_start"),
            F.max("date").alias("_end"),
        )
        origin_rows = [row.asDict() for row in grouped.collect()]
        totals = {name: sum((row[name] or 0) for row in origin_rows) for name in names}
        summary = self.summary(totals)
        trips = summary["trips"]
        flows = []
        for row in origin_rows:
            for index, destination in enumerate(BOROUGHS):
                count = int(row.get(f"flow_{index}_n") or 0)
                if count:
                    flows.append(
                        {
                            "origin": row["origin"],
                            "destination": destination,
                            "trips": count,
                            "mean_duration_minutes": ratio(
                                row.get(f"flow_{index}_duration") or 0, count
                            ),
                            "mean_speed_mph": ratio(row.get(f"flow_{index}_speed") or 0, count),
                            "mean_total_amount": ratio(
                                row.get(f"flow_{index}_amount") or 0,
                                row.get(f"flow_{index}_financial_n") or 0,
                            ),
                        }
                    )
        summary["cross_borough_share"] = ratio(
            sum(row["trips"] for row in flows if row["origin"] != row["destination"]), trips
        )
        segments = []
        for index, (dimension, label, _, _) in enumerate(COHORTS):
            count = int(totals.get(f"cohort_{index}_n", 0))
            if count:
                segments.append(
                    {
                        "dimension": dimension,
                        "label": label,
                        "trips": count,
                        "financial_trips": int(totals.get(f"cohort_{index}_financial_n", 0)),
                        "mean_total_amount": ratio(
                            totals.get(f"cohort_{index}_amount", 0),
                            totals.get(f"cohort_{index}_financial_n", 0),
                        ),
                        "mean_speed_mph": ratio(totals.get(f"cohort_{index}_speed", 0), count),
                        "mean_duration_minutes": ratio(
                            totals.get(f"cohort_{index}_duration", 0), count
                        ),
                        "e_tip_rate": summary["e_tip_rate"]
                        if dimension == "payment" and label == "Carte"
                        else None,
                    }
                )
        for name in MONEY_FIELDS:
            if name != "total_amount" and totals.get(name + "_n", 0):
                segments.append(
                    {
                        "dimension": "charge",
                        "label": FIELD_LABELS[name],
                        "trips": int(totals[name + "_n"]),
                        "mean_total_amount": ratio(
                            totals.get(name + "_sum", 0), totals[name + "_n"]
                        ),
                        "mean_speed_mph": None,
                        "mean_duration_minutes": None,
                        "e_tip_rate": None,
                    }
                )
        month_names = ("trips", "total_amount_sum", "total_amount_n", "duration_sum", "speed_sum")
        monthly = []
        for raw in (
            selected.groupBy(F.substring("date", 1, 7).alias("month"))
            .agg(*[F.sum(name).alias(name) for name in month_names])
            .orderBy("month")
            .collect()
        ):
            row = raw.asDict()
            count = int(row["trips"])
            monthly.append(
                {
                    "month": row["month"],
                    "trips": count,
                    "mean_total_amount": ratio(row["total_amount_sum"] or 0, row["total_amount_n"]),
                    "mean_speed_mph": ratio(row["speed_sum"], count),
                    "mean_duration_minutes": ratio(row["duration_sum"], count),
                }
            )
        heatmap = []
        if legacy is not None:
            hourly = legacy.where(
                (F.col("kind") == "zone_hourly")
                & F.col("date").between(start or "2017-01-01", end or "2026-09-30")
            )
            if zone:
                hourly = hourly.where(F.col("location_id") == zone)
            hourly = hourly.where(F.substring("date", 1, 7).isin(*self.months))
            for row in (
                hourly.groupBy(
                    F.pmod(F.dayofweek(F.to_date("date")) + 5, F.lit(7)).alias("weekday"), "hour"
                )
                .agg(F.sum("trips").alias("trips"))
                .orderBy("weekday", "hour")
                .collect()
            ):
                heatmap.append({**row.asDict(), "mean_speed_mph": None, "mean_total_amount": None})
        fields = [
            {
                "name": name,
                "label": FIELD_LABELS[name],
                "available_trips": int(totals.get("observed_" + name, 0)),
                "coverage_pct": (totals.get("observed_" + name, 0) / trips * 100) if trips else 0,
                "note": "Valeurs source non nulles et convertibles sur les courses retenues. Les colonnes absentes selon l'année restent indisponibles. Les moyennes monétaires excluent les montants négatifs ou supérieurs à 10 000 $.",
            }
            for name in SOURCE_COLUMNS
        ]
        dates_start = [row["_start"] for row in origin_rows if row["_start"]]
        dates_end = [row["_end"] for row in origin_rows if row["_end"]]
        coverage = {
            "start": min(dates_start) if dates_start else None,
            "end": max(dates_end) if dates_end else None,
            "months": len(self.months),
            "total_months": 117,
        }
        result = build_exploration(
            summary,
            sorted(flows, key=lambda row: -row["trips"]),
            sorted(segments, key=lambda row: (row["dimension"], -row["trips"])),
            heatmap,
            monthly,
            fields,
            coverage,
        )
        correlation = summary.get("distance_price_correlation")
        if correlation is not None:
            result["cards"].append(
                {
                    "id": "distance-price",
                    "title": "Distance et montant : quelle association ?",
                    "value": correlation,
                    "unit": "r",
                    "detail": "Corrélation linéaire calculée sur les paires distance–montant valides. Une association ne démontre pas de causalité.",
                    "tone": "neutral",
                    "sample_size": int(totals.get("total_amount_n", 0)),
                }
            )
        if heatmap:
            busiest = max(heatmap, key=lambda row: row["trips"])
            day = ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche")[
                busiest["weekday"]
            ]
            result["cards"].append(
                {
                    "id": "busy-slot",
                    "title": f"Le plus de départs : {day} {busiest['hour']} h",
                    "value": busiest["trips"],
                    "unit": "courses",
                    "detail": "Cumul des départs sur les jours sélectionnés ; le nombre de jours de chaque semaine peut différer.",
                    "tone": "neutral",
                    "sample_size": trips,
                }
            )
        if len(self.months) < 117:
            result["status"] = "building"
        result["progress"] = self.progress()
        result["methodology"] = (
            "Moyennes et flux exhaustifs calculés à partir de sommes et dénominateurs observés. Les pourboires en espèces ne sont pas enregistrés. Les montants sont nominaux, sans correction de l'inflation. La grille horaire utilise les volumes exacts du traitement historique."
        )
        permanent = len(self.months) == 117 and start is None and end is None and zone is None
        self.cache.client.set(key, json.dumps(result, allow_nan=False), ex=None if permanent else 300)
        return result
