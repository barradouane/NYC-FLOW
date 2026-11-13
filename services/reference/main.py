import csv
import io
import json
import logging
import zipfile
from pathlib import Path

import httpx
import shapefile

from services.reference.projection import LambertConformalConic

ROOT = Path(__file__).resolve().parents[2]
logger = logging.getLogger(__name__)
SOURCES = {
    "taxi_zone_lookup.csv": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
    "taxi_zones.zip": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip",
}


def main() -> None:
    target = ROOT / "data" / "reference"
    target.mkdir(parents=True, exist_ok=True)
    with httpx.Client(timeout=90, follow_redirects=True) as client:
        for name, url in SOURCES.items():
            response = client.get(url)
            response.raise_for_status()
            if name.endswith(".csv"):
                rows = list(csv.DictReader(io.StringIO(response.text)))
                if len(rows) < 260 or "LocationID" not in rows[0]:
                    raise ValueError("Invalid official taxi zone lookup")
            else:
                with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                    names = {
                        Path(name).suffix: name
                        for name in archive.namelist()
                        if name.endswith((".shp", ".shx", ".dbf", ".prj"))
                    }
                    projection = archive.read(names[".prj"]).decode("utf-8")
                    transform = LambertConformalConic(projection)
                    reader = shapefile.Reader(
                        shp=io.BytesIO(archive.read(names[".shp"])),
                        shx=io.BytesIO(archive.read(names[".shx"])),
                        dbf=io.BytesIO(archive.read(names[".dbf"])),
                    )

                    def reproject(value, transform=transform):
                        if isinstance(value[0], (int, float)):
                            return list(transform.transform(value[0], value[1]))
                        return [reproject(part) for part in value]

                    features = []
                    for record in reader.iterShapeRecords():
                        geometry = record.shape.__geo_interface__
                        geometry["coordinates"] = reproject(geometry["coordinates"])
                        features.append(
                            {
                                "type": "Feature",
                                "properties": record.record.as_dict(),
                                "geometry": geometry,
                            }
                        )
                    if len(features) < 260:
                        raise ValueError("Invalid official taxi zone geometry")
                    coordinates = [
                        point
                        for feature in features
                        for polygon in (
                            feature["geometry"]["coordinates"]
                            if feature["geometry"]["type"] == "MultiPolygon"
                            else [feature["geometry"]["coordinates"]]
                        )
                        for ring in polygon
                        for point in ring
                    ]
                    if not all(
                        -74.4 < point[0] < -73.6 and 40.4 < point[1] < 41.1 for point in coordinates
                    ):
                        raise ValueError("Taxi zone coordinates lie outside the NYC extent")
                    geojson = {
                        "type": "FeatureCollection",
                        "features": features,
                        "metadata": {
                            "source": SOURCES["taxi_zones.zip"],
                            "coordinate_method": "Inverse ellipsoidal Lambert projection; NAD83 geographic coordinates used as WGS84 for neighborhood-scale maps.",
                            "accuracy": "Cartographic display only; no sub-meter datum transformation applied.",
                        },
                    }
                    destination = target / "taxi_zones.geojson"
                    temporary = destination.with_suffix(".tmp")
                    temporary.write_text(json.dumps(geojson), encoding="utf-8")
                    temporary.replace(destination)
            temporary = target / f"{name}.tmp"
            temporary.write_bytes(response.content)
            temporary.replace(target / name)
            logger.info("Downloaded %s (%s bytes)", name, len(response.content))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    main()
