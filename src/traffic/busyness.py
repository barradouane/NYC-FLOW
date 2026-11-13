from datetime import UTC, datetime, timedelta

from traffic.mobility import NY, local_time


def live_busyness(repository, zone):
    run = repository.current()
    empty = {
        "status": "waiting",
        "zone": zone,
        "source": "replay",
        "run_status": None,
        "date": None,
        "clock": None,
        "window_start": None,
        "window_end": None,
        "minutes": [0] * 60,
    }
    if not run:
        return empty
    empty["run_status"] = run["status"]
    empty["replay_clock"] = run["clock"]
    empty["clock"] = run["clock"]
    empty["date"] = local_time(run["clock"]).date().isoformat()
    root = "flow:run:" + run["id"]
    clock = local_time(run["clock"]).astimezone(UTC)
    latest = repository.client.zrevrangebyscore(
        root + ":events", clock.timestamp(), "-inf", start=0, num=1, withscores=True
    )
    if not latest:
        return empty
    watermark = min(clock, datetime.fromtimestamp(latest[0][1], UTC))
    end = watermark.replace(second=0, microsecond=0)
    hour = end.astimezone(NY).replace(minute=0, second=0, microsecond=0).astimezone(UTC)
    retained = float(repository.client.get(root + ":history_since") or latest[0][1] - 1800)
    start = max(
        hour,
        local_time(run["start_at"]).astimezone(UTC),
        datetime.fromtimestamp(max(retained, latest[0][1] - 7200), UTC),
    )
    if start.second or start.microsecond:
        start = start.replace(second=0, microsecond=0) + timedelta(minutes=1)
    start = min(start, end)
    minutes = [0] * 60
    for event in repository.events_between(run["id"], start.timestamp(), end.timestamp()):
        if int(event["dropoff_zone"]) == zone:
            minutes[local_time(event["observed_at"]).minute] += 1
    return {
        **empty,
        "status": "ready",
        "date": end.astimezone(NY).date().isoformat(),
        "clock": end.astimezone(NY).isoformat(),
        "window_start": start.astimezone(NY).isoformat(),
        "window_end": end.astimezone(NY).isoformat(),
        "minutes": minutes,
    }
