import hashlib
import json
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from statistics import median
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
DISTANCE_BANDS = ((0, 2), (2, 5), (5, 10), (10, float("inf")))
HOLIDAY_SOURCE = "https://www.opm.gov/policy-data-oversight/pay-leave/federal-holidays/"


def mobility_version(settings):
    paths = [
        settings.warehouse_dir / "gold-manifest.json",
        settings.warehouse_dir / "mobility" / "status.json",
        settings.warehouse_dir / "mobility" / "rollups.json",
        settings.reference_dir / "zone-population-2020.json",
    ]
    signatures = [
        (str(path), path.stat().st_mtime_ns, path.stat().st_size) for path in paths if path.exists()
    ]
    return hashlib.sha256(json.dumps(signatures).encode()).hexdigest()


def mobility_cache_key(resource, version, params):
    normalized = {key: value for key, value in params.items() if value is not None}
    if resource in {"busyness", "busyness-snapshot"}:
        normalized["source"] = "raw-yellow-local-v2"
    if "as_of" in normalized:
        normalized["as_of"] = local_time(normalized["as_of"]).date().isoformat()
    digest = hashlib.sha256(
        json.dumps([resource, version, normalized], sort_keys=True).encode()
    ).hexdigest()
    return "flow:mobility:v4:" + digest


def local_time(value):
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)).astimezone(NY)


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    index = int(position)
    return ordered[index] + (ordered[min(index + 1, len(ordered) - 1)] - ordered[index]) * (
        position - index
    )


def dense_flows(records):
    counts = [0] * (263 * 263)
    for origin, destination, trips in records:
        if 1 <= origin <= 263 and 1 <= destination <= 263:
            counts[(origin - 1) * 263 + destination - 1] += trips
    return counts


def recent_mobility(repository, origin, destination, band, window):
    run = repository.current()
    result = {
        "status": "ready",
        "run": run,
        "window_minutes": window,
        "counts": [],
        "total": 0,
        "observed": [],
    }
    if not run:
        return result
    clock = local_time(run["clock"]).astimezone(UTC)
    lower = clock - timedelta(minutes=window)
    events = [
        item
        for item in repository.recent_events(run["id"])
        if lower < local_time(item["observed_at"]).astimezone(UTC) <= clock
    ]
    result["counts"] = dense_flows(
        (int(item["pickup_zone"]), int(item["dropoff_zone"]), 1) for item in events
    )
    result["total"] = len(events)
    low, high = DISTANCE_BANDS[band]
    groups = defaultdict(list)
    for item in events:
        if (
            int(item["pickup_zone"]) == origin
            and int(item["dropoff_zone"]) == destination
            and low <= item["distance_miles"] < high
            and local_time(item["pickup_at"]).weekday() == clock.astimezone(NY).weekday()
        ):
            groups[local_time(item["pickup_at"]).hour].append(item["duration_minutes"])
    result["observed"] = [
        {"hour": hour, "trips": len(values), "median": median(values) if len(values) >= 5 else None}
        for hour, values in sorted(groups.items())
    ]
    return result


def holidays(year):
    def nth(month, weekday, number):
        first = date(year, month, 1)
        return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (number - 1))

    memorial = date(year, 6, 1) - timedelta(days=1)
    memorial -= timedelta(days=memorial.weekday())
    result = {}
    floating = (
        ("mlk", "Martin Luther King Jr. Day", nth(1, 0, 3)),
        ("presidents", "Washington’s Birthday", nth(2, 0, 3)),
        ("memorial", "Memorial Day", memorial),
        ("labor", "Labor Day", nth(9, 0, 1)),
        ("columbus", "Columbus Day", nth(10, 0, 2)),
        ("thanksgiving", "Thanksgiving", nth(11, 3, 4)),
    )
    for key, name, day in floating:
        result[day] = (key, name)
    for item_year in (year, year + 1):
        fixed = [
            ("newyear", "Nouvel An", 1, 1),
            ("independence", "Independence Day", 7, 4),
            ("veterans", "Veterans Day", 11, 11),
            ("christmas", "Noël", 12, 25),
        ]
        if item_year >= 2021:
            fixed.append(("juneteenth", "Juneteenth", 6, 19))
        for key, name, month, day in fixed:
            actual = date(item_year, month, day)
            if actual.year == year:
                result[actual] = (key, name)
            observed = actual + timedelta(
                days=-1 if actual.weekday() == 5 else 1 if actual.weekday() == 6 else 0
            )
            if observed != actual and observed.year == year:
                result[observed] = (key + "_observed", name + " · jour observé")
    return result


def activity_calendar(series, as_of):
    clock = local_time(as_of)
    cutoff = clock.date() - timedelta(days=2)
    values = {
        date.fromisoformat(item["date"]): item["trips"]
        for item in series
        if date.fromisoformat(item["date"]) <= cutoff
    }
    labels = {}
    for year in range(2017, clock.year + 2):
        labels.update(holidays(year))
    days = []
    for offset in range(1, 8):
        target = clock.date() + timedelta(days=offset)
        candidates = [
            (day, count)
            for day, count in sorted(values.items())
            if day.weekday() == target.weekday()
            and day not in labels
            and day >= cutoff - timedelta(days=90)
        ][-12:]
        baseline = median([count for _, count in candidates]) if len(candidates) >= 4 else None
        event = labels.get(target)
        analogues = []
        if event:
            for day, count in sorted(values.items()):
                if labels.get(day, (None,))[0] != event[0]:
                    continue
                controls = [
                    amount
                    for other, amount in values.items()
                    if other.weekday() == day.weekday()
                    and other not in labels
                    and abs((other - day).days) <= 35
                ]
                if len(controls) >= 3 and median(controls) > 0:
                    analogues.append({"date": day.isoformat(), "ratio": count / median(controls)})
        ratios = [item["ratio"] for item in analogues]
        sufficient = baseline is not None and (not event or len(ratios) >= 2)
        factor = median(ratios) if ratios and sufficient else 1
        distribution = (
            [baseline * value for value in ratios]
            if event and sufficient
            else [count for _, count in candidates]
        )
        days.append(
            {
                "date": target.isoformat(),
                "holiday": event[1] if event else None,
                "estimate": round(baseline * factor) if sufficient else None,
                "baseline": baseline,
                "factor": factor if sufficient else None,
                "q1": percentile(distribution, 0.25) if sufficient else None,
                "q3": percentile(distribution, 0.75) if sufficient else None,
                "sample_days": len(candidates),
                "holiday_editions": len(ratios),
                "analogues": analogues,
                "status": "ready" if sufficient else "insufficient_history",
            }
        )
    return {
        "as_of": clock.isoformat(),
        "known_through": max(values).isoformat() if values else None,
        "days": days,
        "holiday_source": HOLIDAY_SOURCE,
        "method": "Médiane des 12 derniers jours ordinaires de même semaine, sur 90 jours. Effet férié : ratio médian des éditions passées (au moins 2). Journées arrêtées à J−2.",
    }
