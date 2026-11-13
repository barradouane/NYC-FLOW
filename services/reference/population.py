import json
from datetime import UTC, datetime

import httpx

from traffic.config import Settings

SOURCE = "https://tigerweb.geo.census.gov/arcgis/rest/services/Census2020/tigerWMS_Census2020/MapServer/10"


def inside_ring(point, ring):
    x, y = point
    inside = False
    previous = ring[-1]
    for current in ring:
        ax, ay = previous[:2]
        bx, by = current[:2]
        if (ay > y) != (by > y) and x < (bx - ax) * (y - ay) / (by - ay) + ax:
            inside = not inside
        previous = current
    return inside


def inside_polygon(point, polygon):
    return inside_ring(point, polygon[0]) and not any(
        inside_ring(point, ring) for ring in polygon[1:]
    )


def main():
    directory = Settings.from_env().reference_dir
    raw_path = directory / "census-2020-blocks.json"
    if raw_path.exists():
        blocks = json.loads(raw_path.read_text(encoding="utf-8"))
    else:
        blocks = []
        with httpx.Client(timeout=180, trust_env=False) as client:
            for county in ("005", "047", "061", "081", "085"):
                response = client.get(
                    SOURCE + "/query",
                    params={
                        "f": "json",
                        "where": f"STATE='36' AND COUNTY='{county}'",
                        "outFields": "GEOID,POP100,INTPTLON,INTPTLAT",
                        "returnGeometry": "false",
                        "resultRecordCount": 100000,
                        "orderByFields": "GEOID",
                    },
                )
                response.raise_for_status()
                payload = response.json()
                if "error" in payload or payload.get("exceededTransferLimit"):
                    raise ValueError(
                        f"Incomplete Census response: {county}: {payload.get('error')}"
                    )
                records = [item["attributes"] for item in payload["features"]]
                if not records:
                    raise ValueError(f"Empty Census response: {county}")
                blocks.extend(records)
                print(f"Census {county}: {len(records)} blocks", flush=True)
        raw_path.write_text(json.dumps(blocks), encoding="utf-8")
    features = json.loads((directory / "taxi_zones.geojson").read_text())["features"]
    polygons = []
    for feature in features:
        zone = int(feature["properties"]["LocationID"])
        geometry = feature["geometry"]
        for polygon in (
            geometry["coordinates"]
            if geometry["type"] == "MultiPolygon"
            else [geometry["coordinates"]]
        ):
            xs, ys = zip(*(point[:2] for point in polygon[0]))
            polygons.append((zone, (min(xs), min(ys), max(xs), max(ys)), polygon))
    population = {str(zone): 0 for zone in range(2, 264)}
    population["1"] = None
    unmatched = 0
    assigned_blocks = 0
    for block in blocks:
        count = int(block["POP100"])
        if not count:
            continue
        point = float(block["INTPTLON"]), float(block["INTPTLAT"])
        for zone, (xmin, ymin, xmax, ymax), polygon in polygons:
            if (
                xmin <= point[0] <= xmax
                and ymin <= point[1] <= ymax
                and inside_polygon(point, polygon)
            ):
                population[str(zone)] = (population.get(str(zone)) or 0) + count
                assigned_blocks += 1
                break
        else:
            unmatched += count
    total = sum(int(block["POP100"]) for block in blocks)
    if len({block["GEOID"] for block in blocks}) != len(blocks):
        raise ValueError("Duplicate Census blocks")
    if sum(value or 0 for value in population.values()) + unmatched != total:
        raise ValueError("Population reconciliation failed")
    result = {
        "year": 2020,
        "source": SOURCE,
        "source_name": "U.S. Census, recensement 2020",
        "method": "Somme des populations des blocs dont le point intérieur appartient à la zone TLC.",
        "estimate": True,
        "nyc_population": total,
        "unmatched_population": unmatched,
        "blocks": len(blocks),
        "assigned_populated_blocks": assigned_blocks,
        "zones": population,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    (directory / "zone-population-2020.json").write_text(
        json.dumps(result, ensure_ascii=False), encoding="utf-8"
    )
    print(json.dumps({key: value for key, value in result.items() if key != "zones"}), flush=True)


if __name__ == "__main__":
    main()
