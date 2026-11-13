import asyncio
import json
from contextlib import asynccontextmanager, suppress
from datetime import date, datetime
from typing import Literal
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from traffic.busyness import live_busyness
from traffic.cache import Cache, now_iso
from traffic.config import Settings
from traffic.history import HistoryRepository
from traffic.mobility import recent_mobility
from traffic.simulation import SimulationRepository

settings = Settings.from_env()
cache = Cache(settings)
history = HistoryRepository(settings)
simulation = SimulationRepository(settings)


async def heartbeat():
    while True:
        await asyncio.to_thread(cache.heartbeat, "api", "running", "API disponible")
        await asyncio.sleep(15)


@asynccontextmanager
async def lifespan(_):
    cache.initialize()
    task = asyncio.create_task(heartbeat())
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


app = FastAPI(title="Flow NYC — historique et simulation taxi", version="2.0.0", lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1000)


def mobility_result(resource, **params):
    try:
        return history.mobility(resource, **params)
    except RuntimeError as error:
        raise HTTPException(503, str(error)) from error


@app.get("/api/mobility/history")
def mobility_history(
    start: date = date(2017, 1, 1),
    end: date = date(2026, 9, 30),
    zone: int | None = Query(None, ge=1, le=263),
):
    if start > end:
        raise HTTPException(422, "La date de début doit précéder la date de fin.")
    return mobility_result("history", start=start.isoformat(), end=end.isoformat(), zone=zone)


@app.get("/api/mobility/flows")
def mobility_flows(start: date = date(2017, 1, 1), end: date = date(2026, 9, 30)):
    if start > end:
        raise HTTPException(422, "La date de début doit précéder la date de fin.")
    return mobility_result("flows", start=start.isoformat(), end=end.isoformat())


@app.get("/api/mobility/recent")
def mobility_recent(
    origin: int = Query(161, ge=1, le=263),
    destination: int = Query(236, ge=1, le=263),
    band: int = Query(1, ge=0, le=3),
    window: int = Query(15, ge=1, le=30),
):
    return recent_mobility(simulation, origin, destination, band, window)


@app.get("/api/mobility/busyness/live")
def busyness_live(zone: int = Query(161, ge=1, le=263)):
    return live_busyness(simulation, zone)


@app.get("/api/mobility/busyness/profile")
def busyness_profile(day: date, zone: int = Query(161, ge=1, le=263)):
    return mobility_result("busyness", zone=zone, day=day.isoformat())


@app.get("/api/mobility/busyness/snapshot")
def busyness_snapshot(at: datetime, zone: int = Query(161, ge=1, le=263)):
    clock = utc_time(at)
    if not utc_time(datetime(2017, 1, 1)) <= clock < utc_time(datetime(2026, 10, 1)):
        raise HTTPException(422, "Choisir un instant entre janvier 2017 et septembre 2026.")
    return mobility_result("busyness-snapshot", zone=zone, at=clock.isoformat())


@app.get("/api/mobility/profile")
def mobility_profile(
    origin: int = Query(..., ge=1, le=263),
    destination: int = Query(..., ge=1, le=263),
    band: int = Query(..., ge=0, le=3),
):
    run = simulation.current()
    if not run:
        raise HTTPException(409, "Créez une simulation pour choisir la date de référence.")
    return mobility_result(
        "profile", origin=origin, destination=destination, band=band, as_of=run["clock"]
    )


@app.get("/api/mobility/calendar")
def mobility_calendar(zone: int | None = Query(None, ge=1, le=263)):
    run = simulation.current()
    if not run:
        raise HTTPException(409, "Créez une simulation pour choisir la date de référence.")
    return mobility_result("calendar", as_of=run["clock"], zone=zone)


class SimulationRequest(BaseModel):
    start: datetime
    end: datetime
    speed: float = Field(default=60, ge=1, le=3600)


class ControlRequest(BaseModel):
    action: Literal["pause", "resume", "stop", "speed"]
    speed: float | None = Field(default=None, ge=1, le=3600)


def utc_time(value):
    aware = value if value.tzinfo else value.replace(tzinfo=ZoneInfo("America/New_York"))
    return aware.astimezone(ZoneInfo("UTC"))


@app.get("/api/health")
def health():
    cache.initialize()
    return {"status": "ok", "time": now_iso()}


@app.get("/api/historical")
def historical(
    start: date | None = None, end: date | None = None, zone: int | None = Query(None, ge=1, le=263)
):
    if start and end and start > end:
        raise HTTPException(422, "La date de début doit précéder la date de fin.")
    return history.snapshot(
        start.isoformat() if start else None, end.isoformat() if end else None, zone
    )


@app.get("/api/historical/availability")
def availability():
    return history.availability()


@app.get("/api/insights/historical")
def historical_insights(
    start: date | None = None, end: date | None = None, zone: int | None = Query(None, ge=1, le=263)
):
    if start and end and start > end:
        raise HTTPException(422, "La date de début doit précéder la date de fin.")
    return history.insights(
        start.isoformat() if start else None, end.isoformat() if end else None, zone
    )


@app.get("/api/zones")
def zones():
    return history.zones()


@app.get("/api/simulation")
def snapshot(zone: int | None = Query(None, ge=1, le=263)):
    return simulation.snapshot(zone)


@app.post("/api/simulation/start", status_code=201)
def start_simulation(body: SimulationRequest):
    start, end = utc_time(body.start), utc_time(body.end)
    lower = utc_time(datetime(2017, 1, 1))
    upper = utc_time(datetime(2026, 10, 1))
    if not lower <= start < end <= upper:
        raise HTTPException(
            422,
            "Choisir une période entre janvier 2017 et septembre 2026, avec une fin postérieure au début.",
        )
    try:
        return simulation.create(start.isoformat(), end.isoformat(), body.speed)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error


@app.post("/api/simulation/control")
def control(body: ControlRequest):
    if body.action == "speed" and body.speed is None:
        raise HTTPException(422, "La nouvelle vitesse est requise.")
    try:
        return simulation.control(body.action, body.speed)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error


@app.get("/api/system")
def system():
    keys = list(cache.client.scan_iter("flow:service:*"))
    rows = [json.loads(value) for value in (cache.client.mget(keys) if keys else []) if value]
    return {
        "cache": {"status": "ok"},
        "services": rows,
        "hdfs": {"url": "http://127.0.0.1:9870"},
        "spark": {"url": "http://127.0.0.1:4040"},
    }


@app.get("/api/events")
async def events(request: Request):
    async def stream():
        while not await request.is_disconnected():
            snapshot = await asyncio.to_thread(simulation.snapshot)
            yield f"event: simulation\ndata: {json.dumps(snapshot)}\n\n"
            await asyncio.sleep(3)

    return StreamingResponse(stream(), media_type="text/event-stream")


dashboard = settings.project_root / "dashboard" / "dist"
if (dashboard / "assets").is_dir():
    app.mount("/assets", StaticFiles(directory=dashboard / "assets"), name="assets")


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(dashboard / "index.html", headers={"Cache-Control": "no-cache"})
