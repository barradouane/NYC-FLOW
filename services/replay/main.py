import json
import logging
import subprocess
import time
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from kafka import KafkaProducer

from traffic.config import Settings
from traffic.simulation import SimulationRepository, timestamp

NY = ZoneInfo("America/New_York")
logger = logging.getLogger(__name__)


def prepare(repository, run, settings):
    start = timestamp(run["chunk_end"] or run["start_at"])
    local = start.astimezone(NY)
    tomorrow = (local + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    end = min(tomorrow.astimezone(ZoneInfo("UTC")), timestamp(run["end_at"]))
    repository.update(
        run["id"],
        status="preparing",
        chunk_start=start.isoformat(),
        chunk_end=end.isoformat(),
        chunk_file=None,
        chunk_sent=0,
    )
    directory = settings.runtime_dir / "replay" / run["id"]
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "preparation.log").open("a", encoding="utf-8") as log:
        process = subprocess.Popen(
            [
                "powershell.exe",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(settings.project_root / "scripts" / "prepare-replay.ps1"),
                "-RunId",
                run["id"],
            ],
            cwd=settings.project_root,
            stdout=log,
            stderr=log,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        while process.poll() is None:
            current = repository.get(run["id"])
            if current["status"] == "stopped":
                subprocess.run(
                    ["taskkill.exe", "/PID", str(process.pid), "/T", "/F"],
                    check=False,
                    capture_output=True,
                )
                return
            time.sleep(0.5)
        if process.returncode:
            raise RuntimeError(
                f"Préparation Spark échouée. Journal : {directory / 'preparation.log'}"
            )


def publish(repository, run, producer, settings):
    anchor = timestamp(run["clock"])
    began = time.monotonic()
    speed = run["speed"]
    with Path(run["chunk_file"]).open(encoding="utf-8") as stream:
        for _ in range(run["chunk_sent"]):
            next(stream, None)
        pending = next(stream, None)
        while pending is not None:
            current = repository.get(run["id"])
            if current["status"] == "stopped":
                return
            if current["status"] == "paused":
                time.sleep(0.2)
                anchor, began = timestamp(current["clock"]), time.monotonic()
                continue
            if current["speed"] != speed:
                speed = current["speed"]
                anchor, began = timestamp(current["clock"]), time.monotonic()
            target = anchor + timedelta(seconds=(time.monotonic() - began) * speed)
            event = json.loads(pending)
            if timestamp(event["observed_at"]) > target:
                time.sleep(
                    min(0.1, (timestamp(event["observed_at"]) - target).total_seconds() / speed)
                )
                continue
            batch = []
            while pending is not None and len(batch) < 250:
                event = json.loads(pending)
                if timestamp(event["observed_at"]) > target:
                    break
                batch.append(event)
                pending = next(stream, None)
            futures = [
                producer.send(settings.kafka_topic, key=event["run_id"].encode(), value=event)
                for event in batch
            ]
            for future in futures:
                future.get(timeout=30)
            if batch:
                repository.update(
                    run["id"],
                    clock=batch[-1]["observed_at"],
                    produced=current["produced"] + len(batch),
                    chunk_sent=current["chunk_sent"] + len(batch),
                )
                repository.heartbeat(
                    "replay", "running", f"{current['produced'] + len(batch)} courses publiées"
                )
            time.sleep(0.25)
    current = repository.get(run["id"])
    if current["status"] == "stopped":
        return
    finished = timestamp(current["chunk_end"]) >= timestamp(current["end_at"])
    repository.update(
        run["id"],
        status="completed" if finished else "queued",
        clock=current["chunk_end"],
        chunk_file=None,
    )


def main():
    settings = Settings.from_env()
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    repository = SimulationRepository(settings)
    repository.initialize()
    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        value_serializer=lambda value: json.dumps(value).encode(),
        acks="all",
        retries=10,
    )
    try:
        while True:
            run = repository.current()
            try:
                if run and run["status"] in {"queued", "preparing"}:
                    if run["status"] == "preparing":
                        repository.update(run["id"], chunk_end=run["chunk_start"])
                        run = repository.get(run["id"])
                    prepare(repository, run, settings)
                elif run and run["status"] in {"running", "paused"} and run["chunk_file"]:
                    publish(repository, run, producer, settings)
                else:
                    repository.heartbeat("replay", "idle", "Prêt pour une simulation")
                    time.sleep(1)
            except Exception as error:
                logger.exception("Simulation failed")
                if run:
                    repository.update(run["id"], status="error", error=str(error)[:1000])
                repository.heartbeat("replay", "error", str(error))
                time.sleep(2)
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
