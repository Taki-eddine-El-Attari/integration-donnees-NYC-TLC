"""Download the TLC source files into data/raw and check them against sources.lock.json.

First run: records size, SHA-256, rows and columns of each file in the lock.
Next runs: any difference with the lock stops the script with a clear message.
"""

import hashlib
import json
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
LOCK = ROOT / "sources.lock.json"
BASE = "https://d37ci6vzurychx.cloudfront.net"
FILES = [
    "trip-data/yellow_tripdata_2022-03.parquet",
    "trip-data/yellow_tripdata_2025-03.parquet",
    "trip-data/fhvhv_tripdata_2022-03.parquet",
    "trip-data/fhvhv_tripdata_2025-03.parquet",
    "misc/taxi_zone_lookup.csv",
]


class SourceError(RuntimeError):
    pass


def fetch(path: str) -> Path:
    """Download one file through a .part file, so an interrupted run never leaves a truncated source."""
    target = RAW / Path(path).name
    if target.exists():
        return target
    url, part = f"{BASE}/{path}", target.with_suffix(target.suffix + ".part")
    try:
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=60) as response, part.open("wb") as out:
            expected = int(response.headers["Content-Length"])
            while chunk := response.read(1 << 20):
                out.write(chunk)
    except urllib.error.HTTPError as e:
        raise SourceError(f"{url}: HTTP {e.code}. The URL may have changed, see the TLC trip record page.") from e
    except OSError as e:
        raise SourceError(f"{url}: network error ({e}). Run the script again.") from e
    if part.stat().st_size != expected:
        raise SourceError(f"{url}: {part.stat().st_size} bytes received, {expected} expected. Run the script again.")
    part.replace(target)
    return target


def describe(file: Path) -> dict:
    with file.open("rb") as f:
        sha = hashlib.file_digest(f, "sha256").hexdigest()
    try:
        rel = duckdb.connect().from_query(f"SELECT * FROM '{file.as_posix()}'")
        rows, columns = rel.count("*").fetchall()[0][0], dict(zip(rel.columns, map(str, rel.types)))
    except duckdb.Error as e:
        raise SourceError(f"{file.name}: unreadable, the format may have changed ({e})") from e
    return {"bytes": file.stat().st_size, "sha256": sha, "rows": rows, "columns": columns}


def process(path: str) -> tuple[str, dict]:
    return path, describe(fetch(path))


def main() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    lock = json.loads(LOCK.read_text("utf-8")) if LOCK.exists() else {}
    with ThreadPoolExecutor(len(FILES)) as pool:
        found = dict(pool.map(process, FILES))
    for path, info in found.items():
        known = lock.setdefault(path, {"url": f"{BASE}/{path}", "downloaded": date.today().isoformat(), **info})
        changed = [k for k in info if known[k] != info[k]]
        if changed:
            raise SourceError(f"{path}: {', '.join(changed)} differ from sources.lock.json. The source was "
                              "republished or the local file is damaged: delete it and run again.")
        print(f"OK {path}: {info['rows']:,} rows, {len(info['columns'])} columns, {info['bytes'] / 2**20:.1f} MiB")
    LOCK.write_text(json.dumps(lock, indent=2) + "\n", "utf-8")


if __name__ == "__main__":
    try:
        main()
    except SourceError as e:
        sys.exit(f"DOWNLOAD FAILED\n{e}")
