import json
from datetime import datetime
from uuid import uuid4

from traffic.cache import Cache, now_iso


def timestamp(value):
    return datetime.fromisoformat(value)


INGEST = """
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
local events=cjson.decode(ARGV[1])
local added=0
for _,event in ipairs(events) do
  local root='flow:run:'..event.run_id
  if redis.call('SET',root..':seen:'..event.event_id,'1','NX','EX',900) then
    redis.call('HINCRBY',root,'processed',1)
    redis.call('HINCRBYFLOAT',root,'actual_distance',event.distance_miles)
    redis.call('HINCRBYFLOAT',root,'actual_duration',event.duration_minutes)
    redis.call('HSET',root..':bodies',event.event_id,cjson.encode(event))
    redis.call('ZADD',root..':events',event.event_timestamp,event.event_id)
    redis.call('SET',root..':history_since',tostring(event.event_timestamp-1800),'NX','EX',259200)
    local oldest=redis.call('ZRANGEBYSCORE',root..':events','-inf',event.event_timestamp-7200)
    if #oldest>0 then
      for _,id in ipairs(oldest) do redis.call('HDEL',root..':bodies',id) end
      redis.call('ZREMRANGEBYSCORE',root..':events','-inf',event.event_timestamp-7200)
    end
    added=added+1
  end
end
redis.call('SET',KEYS[1],'1')
return added
"""


class SimulationRepository(Cache):
    def current(self):
        run_id = self.client.get("flow:simulation:current")
        return self.get(run_id) if run_id else None

    def get(self, run_id):
        values = self.client.hgetall("flow:run:" + run_id)
        return {key: json.loads(value) for key, value in values.items()} if values else None

    def create(self, start, end, speed):
        with self.client.lock("flow:simulation:create-lock", timeout=5, blocking_timeout=2):
            previous = self.current()
            if previous and previous["status"] in {"queued", "preparing", "running", "paused"}:
                raise ValueError("Arrêtez la simulation en cours avant d'en créer une autre.")
            if (
                previous
                and previous["status"] == "completed"
                and (
                    previous["processed"] != previous["prepared"]
                    or previous.get("archived", 0) != previous["prepared"]
                )
            ):
                raise ValueError(
                    "Le traitement et l'archivage de la simulation se terminent encore."
                )
            if previous:
                for suffix in (":events", ":bodies", ":insights", ":windows", ":history_since"):
                    self.client.expire("flow:run:" + previous["id"] + suffix, 3600)
            run_id = uuid4().hex
            self.update(
                run_id,
                id=run_id,
                status="queued",
                start_at=start,
                end_at=end,
                clock=start,
                speed=speed,
                produced=0,
                processed=0,
                prepared=0,
                archived=0,
                actual_distance=0.0,
                actual_duration=0.0,
                expected_distance=0.0,
                expected_duration=0.0,
                chunk_start=None,
                chunk_end=None,
                chunk_sent=0,
                chunk_file=None,
                error=None,
                created_at=now_iso(),
            )
            self.client.set("flow:simulation:current", run_id)
            return self.get(run_id)

    def update(self, run_id, **values):
        values["updated_at"] = now_iso()
        self.client.hset(
            "flow:run:" + run_id, mapping={key: json.dumps(value) for key, value in values.items()}
        )

    def control(self, action, speed=None):
        run = self.current()
        if not run:
            raise ValueError("Aucune simulation n'a été créée.")
        transitions = {
            "pause": ({"running"}, "paused"),
            "resume": ({"paused"}, "running"),
            "stop": ({"queued", "preparing", "running", "paused"}, "stopped"),
        }
        if action == "speed":
            if run["status"] not in {"running", "paused"}:
                raise ValueError("La vitesse se change pendant un rejeu actif.")
            self.update(run["id"], speed=speed)
        elif action in transitions:
            accepted, status = transitions[action]
            if run["status"] not in accepted:
                raise ValueError("Action impossible dans l'état " + run["status"])
            self.update(run["id"], status=status)
        else:
            raise ValueError("Action inconnue.")
        return self.current()

    def ingest(self, events, token):
        for event in events:
            event["event_timestamp"] = timestamp(event["observed_at"]).timestamp()
        return self.client.eval(INGEST, 1, "flow:stream:committed:" + token, json.dumps(events))

    def recent_events(self, run_id):
        latest = self.client.zrevrange("flow:run:" + run_id + ":events", 0, 0, withscores=True)
        if not latest:
            return []
        return self.events_between(run_id, latest[0][1] - 1800, latest[0][1] + 0.001)

    def events_between(self, run_id, start, end):
        root = "flow:run:" + run_id
        identifiers = self.client.zrangebyscore(root + ":events", start, "(" + str(end))
        values = self.client.hmget(root + ":bodies", identifiers) if identifiers else []
        return [json.loads(value) for value in values if value]

    def snapshot(self, zone=None):
        run = self.current()
        empty = {
            "run": run,
            "summary": None,
            "zones": [],
            "series": [],
            "routes": [],
            "alerts": [],
            "verification": None,
            "technical_windows": [],
            "exploration": None,
        }
        if not run:
            return empty
        result = json.loads(self.client.get("flow:run:" + run["id"] + ":insights") or "{}")
        result = {**empty, **result, "run": run}
        if zone:
            result["zones"] = [item for item in result["zones"] if item["location_id"] == zone]
        equal = run["prepared"] == run["produced"] == run["processed"]
        distance = run.get("actual_distance", 0) - run["expected_distance"]
        duration = run.get("actual_duration", 0) - run["expected_duration"]
        archive_distance = run.get("archive_distance", 0) - run["expected_distance"]
        archive_duration = run.get("archive_duration", 0) - run["expected_duration"]
        verified = (
            run["status"] == "completed"
            and equal
            and abs(distance) < max(0.001, run["expected_distance"] * 1e-8)
            and abs(duration) < max(0.001, run["expected_duration"] * 1e-8)
            and run.get("archived", 0) == run["prepared"]
            and abs(archive_distance) < max(0.001, run["expected_distance"] * 1e-8)
            and abs(archive_duration) < max(0.001, run["expected_duration"] * 1e-8)
        )
        result["verification"] = {
            "prepared": run["prepared"],
            "published": run["produced"],
            "processed": run["processed"],
            "archived": run.get("archived", 0),
            "lag_events": max(0, run["produced"] - run["processed"]),
            "status": "passed" if verified else "pending",
            "distance_difference": round(distance, 6),
            "duration_difference": round(duration, 6),
            "archive_distance_difference": round(archive_distance, 6),
            "archive_duration_difference": round(archive_duration, 6),
        }
        windows = self.client.lrange("flow:run:" + run["id"] + ":windows", 0, 10)
        result["technical_windows"] = [json.loads(value) for value in windows]
        return result
