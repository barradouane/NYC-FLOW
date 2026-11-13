import json
import logging
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

import httpx

from traffic.config import Settings

logger = logging.getLogger(__name__)


def main():
    settings = Settings.from_env()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    root = settings.project_root / "NYC-YELLOW-TAXI-DATA"
    files = sorted(root.rglob("*.parquet"))
    endpoint = "http://127.0.0.1:9870/webhdfs/v1/nyc-traffic/raw/yellow"

    def upload(source):
        relative = source.relative_to(root).as_posix()
        url = endpoint + "/" + relative
        with httpx.Client(timeout=httpx.Timeout(180, connect=5), follow_redirects=False) as client:
            status = client.get(url, params={"op": "GETFILESTATUS"})
            if (
                status.status_code == 200
                and status.json()["FileStatus"]["length"] == source.stat().st_size
            ):
                return {"file": relative, "bytes": source.stat().st_size}
            directory = client.put(
                endpoint + "/" + source.parent.name, params={"op": "MKDIRS", "user.name": "amine"}
            )
            directory.raise_for_status()
            response = client.put(
                url, params={"op": "CREATE", "overwrite": "true", "user.name": "amine"}
            )
            if response.status_code != 307:
                response.raise_for_status()
                raise RuntimeError("Missing HDFS DataNode redirect")
            location = response.headers["location"]
            if urlparse(location).hostname not in {"127.0.0.1", "localhost"}:
                raise ValueError("Unexpected HDFS destination")

            def chunks():
                with source.open("rb") as stream:
                    while chunk := stream.read(1024 * 1024):
                        yield chunk

            result = client.put(
                location, content=chunks(), headers={"Content-Type": "application/octet-stream"}
            )
            result.raise_for_status()
            check = client.get(url, params={"op": "GETFILESTATUS"})
            check.raise_for_status()
            if check.json()["FileStatus"]["length"] != source.stat().st_size:
                raise ValueError("HDFS file size mismatch")
        logger.info("HDFS raw: %s", relative)
        return {"file": relative, "bytes": source.stat().st_size}

    with ThreadPoolExecutor(max_workers=2) as pool:
        manifest = list(pool.map(upload, files))
    destination = settings.warehouse_dir / "raw-manifest.json"
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(
            {
                "status": "complete",
                "files": manifest,
                "file_count": len(manifest),
                "total_bytes": sum(row["bytes"] for row in manifest),
                "hdfs_root": settings.hdfs_url + "/nyc-traffic/raw/yellow",
            }
        ),
        encoding="utf-8",
    )
    temporary.replace(destination)
    logger.info("All %s source files verified in HDFS", len(manifest))


if __name__ == "__main__":
    main()
