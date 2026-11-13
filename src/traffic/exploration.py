import csv
import math
from collections import defaultdict
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
from statistics import median
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
AIRPORT_ZONES = {1, 132, 138}
PAYMENTS = {
    0: "Flex Fare",
    1: "Carte",
    2: "Espèces",
    3: "Sans paiement",
    4: "Litige",
    5: "Inconnu",
    6: "Annulation",
}
RATES = {
    1: "Standard",
    2: "JFK",
    3: "Newark",
    4: "Nassau / Westchester",
    5: "Négocié",
    6: "Collectif",
    99: "Inconnu",
}
FIELD_LABELS = {
    "pickup_at": "Date et heure de départ",
    "observed_at": "Date et heure d'arrivée",
    "pickup_zone": "Zone de départ",
    "dropoff_zone": "Zone d'arrivée",
    "distance_miles": "Distance",
    "vendor_id": "Fournisseur",
    "passenger_count": "Passagers",
    "rate_code_id": "Code tarifaire",
    "store_and_fwd_flag": "Enregistrement différé",
    "payment_type": "Mode de paiement",
    "fare_amount": "Tarif au compteur",
    "extra": "Suppléments",
    "mta_tax": "Taxe MTA",
    "tip_amount": "Pourboire enregistré",
    "tolls_amount": "Péages",
    "improvement_surcharge": "Contribution amélioration",
    "total_amount": "Montant facturé",
    "congestion_surcharge": "Supplément congestion",
    "airport_fee": "Frais aéroport",
    "cbd_congestion_fee": "Péage de congestion CBD",
    "request_source": "Source de demande",
}
MONEY_FIELDS = (
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
)
OPTIONAL_EVENT_FIELDS = {
    "vendor_id": "int",
    "passenger_count": "int",
    "rate_code_id": "int",
    "store_and_fwd_flag": "string",
    "payment_type": "int",
    **dict.fromkeys(MONEY_FIELDS, "double"),
    "request_source": "string",
}
CHARGES = (
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
)


def number(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError):
        return None


def ratio(numerator, denominator):
    return numerator / denominator if denominator else None


def money(value):
    result = number(value)
    return result if result is not None and 0 <= result <= 10000 else None


@lru_cache(maxsize=4)
def zone_reference(directory):
    with (Path(directory) / "taxi_zone_lookup.csv").open(
        encoding="utf-8-sig", newline=""
    ) as stream:
        return {int(row["LocationID"]): row for row in csv.DictReader(stream)}


class Totals:
    def __init__(self):
        self.trips = 0
        self.sums = defaultdict(float)
        self.counts = defaultdict(int)

    def add(self, event):
        self.trips += 1
        for field in ("distance_miles", "duration_minutes", "speed_mph"):
            value = number(event.get(field))
            if value is not None:
                self.sums[field] += value
                self.counts[field] += 1
        for field in MONEY_FIELDS:
            value = money(event.get(field))
            if value is not None:
                self.sums[field] += value
                self.counts[field] += 1
        passengers = number(event.get("passenger_count"))
        if passengers is not None and 1 <= passengers <= 9:
            self.sums["passengers"] += passengers
            self.counts["passengers"] += 1
            self.counts["solo"] += passengers == 1
        payment = number(event.get("payment_type"))
        if payment in PAYMENTS:
            self.counts["payment"] += 1
            self.counts["card"] += payment == 1
            self.counts["cash"] += payment == 2
        fare, tip = money(event.get("fare_amount")), money(event.get("tip_amount"))
        if payment == 1 and fare is not None and fare > 0 and tip is not None:
            self.sums["card_fare"] += fare
            self.sums["card_tip"] += tip
            self.counts["card_tip"] += 1
        total = money(event.get("total_amount"))
        duration = number(event.get("duration_minutes"))
        if total is not None and duration is not None and duration > 0:
            self.sums["financial_duration"] += duration
            self.sums["duration_amount"] += total
        speed = number(event.get("speed_mph"))
        if speed is not None:
            self.counts["slow"] += speed < 10
            if speed < 10 and duration is not None:
                self.sums["slow_duration"] += duration
        airport = (
            event.get("pickup_zone") in AIRPORT_ZONES or event.get("dropoff_zone") in AIRPORT_ZONES
        )
        self.counts["airport"] += airport
        if total is not None:
            self.sums["airport_amount" if airport else "city_amount"] += total
            self.counts["airport_amount" if airport else "city_amount"] += 1
        tolls = money(event.get("tolls_amount"))
        if tolls is not None:
            self.counts["toll"] += tolls > 0
        stored = event.get("store_and_fwd_flag")
        if stored in {"Y", "N"}:
            self.counts["store"] += 1
            self.counts["stored"] += stored == "Y"
        local = event.get("_local")
        if local:
            self.counts["weekend"] += local.weekday() >= 5
            self.counts["night"] += local.hour >= 22 or local.hour < 6

    def metrics(self):
        return {
            "trips": self.trips,
            "mean_total_amount": ratio(self.sums["total_amount"], self.counts["total_amount"]),
            "mean_duration_minutes": ratio(
                self.sums["duration_minutes"], self.counts["duration_minutes"]
            ),
            "mean_speed_mph": ratio(self.sums["speed_mph"], self.counts["speed_mph"]),
            "e_tip_rate": ratio(self.sums["card_tip"], self.sums["card_fare"]),
        }

    def summary(self):
        return {
            **self.metrics(),
            "total_amount": self.sums["total_amount"] if self.counts["total_amount"] else None,
            "mean_fare_amount": ratio(self.sums["fare_amount"], self.counts["fare_amount"]),
            "mean_distance_miles": ratio(
                self.sums["distance_miles"], self.counts["distance_miles"]
            ),
            "mean_passengers": ratio(self.sums["passengers"], self.counts["passengers"]),
            "financial_trips": self.counts["total_amount"],
            "card_tip_trips": self.counts["card_tip"],
            "payment_trips": self.counts["payment"],
            "passenger_trips": self.counts["passengers"],
            "card_share": ratio(self.counts["card"], self.counts["payment"]),
            "cash_share": ratio(self.counts["cash"], self.counts["payment"]),
            "solo_share": ratio(self.counts["solo"], self.counts["passengers"]),
            "slow_share": ratio(self.counts["slow"], self.trips),
            "slow_duration_share": ratio(self.sums["slow_duration"], self.sums["duration_minutes"]),
            "toll_share": ratio(self.counts["toll"], self.counts["tolls_amount"]),
            "airport_share": ratio(self.counts["airport"], self.trips),
            "weekend_share": ratio(self.counts["weekend"], self.trips),
            "night_share": ratio(self.counts["night"], self.trips),
            "stored_share": ratio(self.counts["stored"], self.counts["store"]),
            "amount_per_minute": ratio(
                self.sums["duration_amount"], self.sums["financial_duration"]
            ),
            "mean_airport_amount": ratio(
                self.sums["airport_amount"], self.counts["airport_amount"]
            ),
            "mean_city_amount": ratio(self.sums["city_amount"], self.counts["city_amount"]),
        }


def build_exploration(summary, flows, segments, heatmap, monthly, fields, coverage):
    cards = []

    def card(identifier, title, value, unit, detail, sample_size=None, tone="neutral"):
        if value is not None:
            cards.append(
                {
                    "id": identifier,
                    "title": title,
                    "value": value,
                    "unit": unit,
                    "detail": detail,
                    "tone": tone,
                    "sample_size": sample_size,
                }
            )

    trips = summary.get("trips", 0)
    card(
        "charged",
        "Le panier moyen d'une course",
        summary.get("mean_total_amount"),
        "$",
        "Montant facturé observé, taxes et pourboires enregistrés inclus. Ce n'est pas un bénéfice.",
        summary.get("financial_trips"),
    )
    tip_rate = summary.get("e_tip_rate")
    card(
        "card-tips",
        "Ce que les paiements carte révèlent",
        tip_rate * 100 if tip_rate is not None else None,
        "%",
        "Pourboires enregistrés / tarifs des seules courses carte éligibles. Les pourboires en espèces ne sont pas observés.",
        summary.get("card_tip_trips"),
    )
    slow_time = summary.get("slow_duration_share")
    slow_share = summary.get("slow_share")
    detail = "Part de la durée cumulée dans les courses sous 16 km/h."
    if slow_share is not None:
        detail += f" Elles représentent {slow_share:.1%} des courses ; ce contraste décrit les courses, sans localiser un bouchon."
    card(
        "slow-time",
        "Le poids des courses lentes",
        slow_time * 100 if slow_time is not None else None,
        "%",
        detail,
        trips,
        "warning",
    )
    card(
        "cost-time",
        "Le coût rapporté au temps passé",
        summary.get("amount_per_minute"),
        "$/min",
        "Somme des montants observés divisée par leur durée cumulée. Ce ratio ne mesure pas le revenu d'un chauffeur.",
        summary.get("financial_trips"),
    )
    solo = summary.get("solo_share")
    card(
        "solo",
        "Les trajets en solo",
        solo * 100 if solo is not None else None,
        "%",
        "Parmi les courses renseignant de 1 à 9 passagers ; zéro et valeurs absentes sont exclus.",
        summary.get("passenger_trips"),
    )
    candidates = [flow for flow in flows if flow["origin"] != flow["destination"]]
    if candidates:
        corridor = max(candidates, key=lambda item: item["trips"])
        share = ratio(corridor["trips"], trips)
        card(
            "corridor",
            f"{corridor['origin']} → {corridor['destination']}",
            corridor["trips"],
            "courses",
            f"Premier flux entre boroughs de la sélection : {share:.1%} des courses."
            if share is not None
            else "Premier flux entre boroughs de la sélection.",
            trips,
        )
    populated = [
        cell for cell in heatmap if cell["trips"] >= 30 and cell.get("mean_speed_mph") is not None
    ]
    if populated:
        slowest = min(populated, key=lambda cell: cell["mean_speed_mph"])
        weekday = ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche")[
            int(slowest["weekday"])
        ]
        card(
            "slow-slot",
            f"Le créneau le plus lent : {weekday} {slowest['hour']} h",
            slowest["mean_speed_mph"] * 1.609344,
            "km/h",
            "Moyenne de course parmi les créneaux comptant au moins 30 courses. Les itinéraires et distances peuvent différer.",
            slowest["trips"],
            "warning",
        )
    airport, city = summary.get("mean_airport_amount"), summary.get("mean_city_amount")
    if airport is not None and city:
        card(
            "airport",
            "Aéroports : quel écart de panier ?",
            (airport / city - 1) * 100,
            "%",
            "Écart descriptif du montant moyen des trajets touchant JFK, LaGuardia ou Newark par rapport aux autres. Les distances diffèrent.",
            trips,
        )
    return {
        "status": "ready" if trips else "empty",
        "coverage": coverage,
        "summary": summary,
        "cards": cards,
        "flows": flows,
        "segments": segments,
        "heatmap": heatmap,
        "monthly": monthly,
        "fields": fields,
    }


def events_exploration(events, reference_dir, clock, previous_events=None):
    reference = zone_reference(str(reference_dir))
    totals = Totals()
    flows, segments, heatmap, monthly = (defaultdict(Totals) for _ in range(4))
    available = defaultdict(int)
    cross = 0
    for original in events:
        event = dict(original)
        try:
            local = datetime.fromisoformat(event["pickup_at"]).astimezone(NY)
        except (ValueError, KeyError):
            local = datetime.fromisoformat(event["observed_at"]).astimezone(NY)
        event["_local"] = local
        totals.add(event)
        origin = reference.get(event["pickup_zone"], {}).get("Borough", "Inconnu")
        destination = reference.get(event["dropoff_zone"], {}).get("Borough", "Inconnu")
        cross += origin != destination
        flows[origin, destination].add(event)
        heatmap[local.weekday(), local.hour].add(event)
        monthly[local.strftime("%Y-%m")].add(event)
        passenger = number(event.get("passenger_count"))
        passenger_label = (
            "Non renseigné"
            if passenger is None or passenger < 1 or passenger > 9
            else "1 passager"
            if passenger == 1
            else "2 passagers"
            if passenger == 2
            else "3 à 9 passagers"
        )
        payment = number(event.get("payment_type"))
        rate = number(event.get("rate_code_id"))
        vendor = number(event.get("vendor_id"))
        cohorts = {
            "payment": PAYMENTS.get(payment, "Non renseigné"),
            "passengers": passenger_label,
            "rate": RATES.get(rate, "Non renseigné" if rate is None else f"Code {int(rate)}"),
            "vendor": f"Fournisseur {int(vendor)}" if vendor is not None else "Non renseigné",
            "store": {"Y": "Différé", "N": "Transmission normale"}.get(
                event.get("store_and_fwd_flag"), "Non renseigné"
            ),
            "airport": "Aéroports JFK / LGA / EWR"
            if event["pickup_zone"] in AIRPORT_ZONES or event["dropoff_zone"] in AIRPORT_ZONES
            else "Autres trajets",
            "request": str(event["request_source"])
            if event.get("request_source") is not None
            else "Non renseigné",
        }
        for dimension, label in cohorts.items():
            segments[dimension, label].add(event)
        for field in FIELD_LABELS:
            available[field] += event.get(field) is not None
    summary = totals.summary()
    summary["cross_borough_share"] = ratio(cross, totals.trips)
    if previous_events:
        prior = Totals()
        for event in previous_events:
            prior.add(event)
        earlier = prior.summary()
        full_comparison = (
            min(datetime.fromisoformat(event["observed_at"]) for event in previous_events)
            <= datetime.fromisoformat(clock) - timedelta(minutes=29)
            and totals.trips >= 30
            and prior.trips >= 30
        )
        summary["trip_change_share"] = (
            ratio(totals.trips - prior.trips, prior.trips) if full_comparison else None
        )
        current_mean, old_mean = summary["mean_total_amount"], earlier["mean_total_amount"]
        summary["amount_change_share"] = (
            current_mean / old_mean - 1
            if full_comparison
            and totals.counts["total_amount"] >= 30
            and prior.counts["total_amount"] >= 30
            and current_mean is not None
            and old_mean
            else None
        )
    flow_rows = [
        {"origin": origin, "destination": destination, **value.metrics()}
        for (origin, destination), value in flows.items()
    ]
    segment_rows = [
        {"dimension": dimension, "label": label, **value.metrics()}
        for (dimension, label), value in segments.items()
    ]
    for field in CHARGES:
        count = totals.counts[field]
        if count:
            segment_rows.append(
                {
                    "dimension": "charge",
                    "label": FIELD_LABELS[field],
                    "trips": count,
                    "mean_total_amount": totals.sums[field] / count,
                    "mean_speed_mph": None,
                    "mean_duration_minutes": None,
                    "e_tip_rate": None,
                }
            )
    heatmap_rows = [
        {"weekday": weekday, "hour": hour, **value.metrics()}
        for (weekday, hour), value in heatmap.items()
    ]
    month_rows = [{"month": month, **value.metrics()} for month, value in sorted(monthly.items())]
    fields = [
        {
            "name": field,
            "label": label,
            "available_trips": available[field],
            "coverage_pct": (available[field] / totals.trips * 100) if totals.trips else 0,
            "note": (
                "Pourboires enregistrés dans le système. Les pourboires en espèces ne sont pas mesurés ; le taux d'insight utilise seulement les paiements carte."
                if field == "tip_amount"
                else "Zéro ne renseigne pas l'occupation ; la moyenne utilise seulement de 1 à 6 passagers."
                if field == "passenger_count"
                else "Valeurs source non nulles. Une colonne absente selon l'année reste indisponible ; les moyennes monétaires excluent les montants négatifs ou supérieurs à 10 000 $."
            ),
        }
        for field, label in FIELD_LABELS.items()
    ]
    timestamps = [event["observed_at"] for event in events]
    coverage = {
        "start": min(timestamps) if timestamps else clock,
        "end": clock,
        "months": len(month_rows),
        "total_months": 117,
    }
    return build_exploration(
        summary,
        sorted(flow_rows, key=lambda item: -item["trips"]),
        sorted(segment_rows, key=lambda item: (item["dimension"], -item["trips"])),
        sorted(heatmap_rows, key=lambda item: (item["weekday"], item["hour"])),
        month_rows,
        fields,
        coverage,
    )


def recent_snapshot(events, reference_dir):
    if not events:
        return None
    clock = max(event["observed_at"] for event in events)
    moment = datetime.fromisoformat(clock)
    cutoff = moment - timedelta(minutes=15)
    previous_cutoff = moment - timedelta(minutes=30)
    current, previous = [], []
    for event in events:
        observed = datetime.fromisoformat(event["observed_at"])
        if cutoff < observed <= moment:
            current.append(event)
        elif previous_cutoff < observed <= cutoff:
            previous.append(event)
    totals = Totals()
    zones, prior_zones, minutes = (defaultdict(Totals) for _ in range(3))
    for event in current:
        totals.add(event)
        zones[event["pickup_zone"]].add(event)
        minutes[event["observed_at"][:16]].add(event)
    for event in previous:
        prior_zones[event["pickup_zone"]].add(event)
    zone_rows = []
    for identifier, value in zones.items():
        metrics = value.metrics()
        prior = prior_zones.get(identifier)
        delta = (
            metrics["mean_speed_mph"] - prior.metrics()["mean_speed_mph"]
            if prior and value.trips >= 5 and prior.trips >= 5
            else None
        )
        row = {"location_id": identifier, **metrics, "delta_speed_mph": delta}
        for horizon in (15, 30):
            row[f"estimate_{horizon}min_mph"] = (
                min(80.0, max(0.0, metrics["mean_speed_mph"] + delta * 0.5 * horizon / 15))
                if delta is not None
                else None
            )
        zone_rows.append(row)
    speeds = [float(event["speed_mph"]) for event in current]
    return {
        "summary": {
            "trips": totals.trips,
            "median_speed_mph": median(speeds) if speeds else None,
            "mean_duration_minutes": totals.metrics()["mean_duration_minutes"],
        },
        "zones": sorted(zone_rows, key=lambda row: (-row["trips"], row["location_id"])),
        "series": [
            {
                "minute": minute,
                "trips": value.trips,
                "mean_speed_mph": value.metrics()["mean_speed_mph"],
            }
            for minute, value in sorted(minutes.items())
        ],
        "alerts": [
            {
                "location_id": row["location_id"],
                "message": "Vitesse moyenne en baisse de plus de 3 mph sur deux fenêtres de 15 minutes.",
                "delta_speed_mph": row["delta_speed_mph"],
            }
            for row in zone_rows
            if row["delta_speed_mph"] is not None and row["delta_speed_mph"] < -3
        ],
        "event_clock": clock,
        "exploration": events_exploration(current, reference_dir, clock, previous),
    }
