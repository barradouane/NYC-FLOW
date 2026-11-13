import csv
import hashlib
import json
from functools import lru_cache
from pathlib import Path

import httpx

from traffic.cache import Cache
from traffic.mobility import mobility_cache_key, mobility_version


@lru_cache(maxsize=4)
def reference_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


class HistoryRepository(Cache):
    def mobility(self, resource, **params):
        key = mobility_cache_key(resource, mobility_version(self.settings), params)
        stored = self.client.get(key)
        if stored:
            return json.loads(stored)
        if resource == "history" and params.get("zone"):
            base_key = mobility_cache_key(
                "history",
                mobility_version(self.settings),
                {"start": params["start"], "end": params["end"]},
            )
            cells_key = mobility_cache_key(
                "zone-heatmaps",
                mobility_version(self.settings),
                {"start": params["start"], "end": params["end"]},
            )
            base = self.client.get(base_key)
            cells = self.client.hget(cells_key, str(params["zone"]))
            if base and cells:
                result = json.loads(base)
                result.update(
                    zone=params["zone"],
                    trips=result["zones"][params["zone"] - 1]["trips"],
                    heatmap=json.loads(cells),
                )
                self.client.set(key, json.dumps(result), ex=86400)
                return result
        try:
            response = httpx.get(
                self.settings.analytics_url + "/mobility/" + resource,
                params={key: value for key, value in params.items() if value is not None},
                timeout=180,
            )
            response.raise_for_status()
            result = response.json()
            if result.get("status") not in {"warming", "building"}:
                self.client.set(key, json.dumps(result), ex=86400)
            return result
        except httpx.HTTPError as error:
            raise RuntimeError(
                "Le service Spark est indisponible ou termine son calcul. Réessayez dans quelques instants."
            ) from error

    def availability(self):
        result = json.loads(
            self.client.get("flow:history:availability")
            or '{"coverage":null,"months":[],"processed_files":0,"total_files":117,"import":null}'
        )
        progress = self.settings.warehouse_dir / "import-status.json"
        if progress.exists():
            result["import"] = json.loads(progress.read_text(encoding="utf-8"))
        return result

    def zones(self):
        with (self.settings.reference_dir / "taxi_zone_lookup.csv").open(
            encoding="utf-8-sig", newline=""
        ) as stream:
            zones = [
                {
                    "location_id": int(row["LocationID"]),
                    "zone": row["Zone"],
                    "borough": row["Borough"],
                }
                for row in csv.DictReader(stream)
                if 1 <= int(row["LocationID"]) <= 263
            ]
        return {
            "zones": zones,
            "geojson": reference_json(str(self.settings.reference_dir / "taxi_zones.geojson")),
        }

    def snapshot(self, start=None, end=None, zone=None):
        availability = self.availability()
        key = (
            "flow:history:query:"
            + hashlib.sha256(
                json.dumps([availability.get("generation", 0), start, end, zone]).encode()
            ).hexdigest()
        )
        cached = self.client.get(key)
        if cached:
            return json.loads(cached)
        params = {
            key: value
            for key, value in {"start": start, "end": end, "zone": zone}.items()
            if value is not None
        }
        try:
            response = httpx.get(
                self.settings.analytics_url + "/historical", params=params, timeout=60
            )
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError:
            return {
                "status": "warming",
                "availability": availability,
                "daily": [],
                "hourly": [],
                "zones": [],
                "routes": [],
                "quality": {},
                "coverage": None,
                "aggregation_note": "Spark charge les agrégats HDFS et prépare son cache. Actualisation automatique en cours.",
            }

    def insights(self, start=None, end=None, zone=None):
        params = {
            key: value
            for key, value in {"start": start, "end": end, "zone": zone}.items()
            if value is not None
        }
        availability = json.loads(self.client.get("flow:insights:availability") or "{}")
        if availability.get("generation"):
            key = (
                "flow:insights:query:"
                + hashlib.sha256(
                    json.dumps([availability["generation"], start, end, zone]).encode()
                ).hexdigest()
            )
            cached = self.client.get(key)
            if cached:
                result = json.loads(cached)
                progress = self.settings.warehouse_dir / "insights" / "status.json"
                if progress.exists():
                    result["progress"] = json.loads(progress.read_text(encoding="utf-8"))
                return result
        try:
            response = httpx.get(
                self.settings.analytics_url + "/insights/historical", params=params, timeout=90
            )
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError:
            path = self.settings.warehouse_dir / "insights" / "status.json"
            progress = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
            return {
                "status": "building",
                "coverage": {
                    "start": None,
                    "end": None,
                    "months": len(availability.get("months", [])),
                    "total_months": 117,
                },
                "summary": {},
                "cards": [],
                "flows": [],
                "segments": [],
                "heatmap": [],
                "monthly": [],
                "fields": [],
                "progress": progress,
            }
