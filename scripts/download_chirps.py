"""Download CHIRPS v2.0 monthly rainfall for Africa (GeoTIFF, mm/month).

Usage:  python scripts/download_chirps.py [first_year] [last_year]
Also fetches Nov-Dec of the year before first_year.
Files land in data/chirps/ as chirps-v2.0.YYYY.MM.tif (unzipped).
Already-downloaded months are skipped, so the script can be re-run safely.
The CHIRPS server is slow per connection, so several files download at once.
"""
import gzip
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BASE = "https://data.chc.ucsb.edu/products/CHIRPS/v2.0/africa_monthly/tifs"
OUT = Path(__file__).resolve().parents[1] / "data" / "chirps"


def fetch(name):
    target = OUT / name
    if target.exists():
        return None
    with urllib.request.urlopen(f"{BASE}/{name}.gz", timeout=120) as resp:
        data = gzip.decompress(resp.read())
    part = target.with_suffix(".part")
    part.write_bytes(data)
    part.replace(target)        # only complete files ever get the .tif name
    return name


def main(first=2015, last=2025, workers=8):
    OUT.mkdir(parents=True, exist_ok=True)
    # also Nov-Dec of the year before, so January has a full 3-month rain total
    months = [(first - 1, 11), (first - 1, 12)] + [(y, m) for y in range(first, last + 1) for m in range(1, 13)]
    names = [f"chirps-v2.0.{y}.{m:02d}.tif" for y, m in months]
    with ThreadPoolExecutor(workers) as pool:
        for done in pool.map(fetch, names):
            if done:
                print("saved", done, flush=True)


if __name__ == "__main__":
    main(*map(int, sys.argv[1:3]))
