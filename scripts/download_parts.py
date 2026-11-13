"""Download an official archive using validated HTTP byte ranges."""

import argparse
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("url")
p.add_argument("target", type=Path)
p.add_argument("size", type=int)
args = p.parse_args()
chunks = args.target.with_name(args.target.name + ".parts")
chunks.mkdir(parents=True, exist_ok=True)
chunk_size = 4 * 1024 * 1024
count = (args.size + chunk_size - 1) // chunk_size


def download(i):
    start = i * chunk_size
    end = min(args.size, start + chunk_size) - 1
    output = chunks / f"{i:04d}"
    if output.exists() and output.stat().st_size == end - start + 1:
        return i
    for attempt in range(4):
        try:
            request = urllib.request.Request(args.url, headers={"Range": f"bytes={start}-{end}"})
            with urllib.request.urlopen(request, timeout=45) as response:
                if response.status != 206:
                    raise RuntimeError(f"Server ignored range: {i}")
                data = response.read(end - start + 2)
            if len(data) != end - start + 1:
                raise RuntimeError(f"Invalid range length: {i}")
            partial = output.with_suffix(".partial")
            partial.write_bytes(data)
            partial.replace(output)
            break
        except Exception:
            if attempt == 3:
                raise
            time.sleep(2)
    return i


with ThreadPoolExecutor(max_workers=16) as pool:
    for done, future in enumerate(as_completed(pool.submit(download, i) for i in range(count)), 1):
        future.result()
        if done % 10 == 0 or done == count:
            print(f"{args.target.name}: {done}/{count} parts", flush=True)
with args.target.open("wb") as out:
    for i in range(count):
        with (chunks / f"{i:04d}").open("rb") as part:
            while data := part.read(1024 * 1024):
                out.write(data)
print(f"Assembled {args.target} ({args.target.stat().st_size} bytes)", flush=True)
