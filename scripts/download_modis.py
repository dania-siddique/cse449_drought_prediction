"""Download MODIS MOD13A3 v061 (monthly NDVI, 1 km) for one tile.

Needs a free NASA Earthdata account. Log in once with
    python -c "import earthaccess; earthaccess.login(strategy='interactive', persist=True)"
which stores the login in your home folder (.netrc / _netrc); this script reuses it.

Usage:  python scripts/download_modis.py [first_year] [last_year] [tile]
Files land in data/modis/. Existing files are skipped; a stalled connection
times out and is retried, so the script can simply be re-run.
"""
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import earthaccess

OUT = Path(__file__).resolve().parents[1] / "data" / "modis"


def fetch(session, url, tries=5):
    target = OUT / url.rsplit("/", 1)[-1]
    if target.exists():
        return None
    part = target.with_suffix(".part")
    for attempt in range(1, tries + 1):
        try:
            with session.get(url, stream=True, timeout=(30, 60)) as r:
                r.raise_for_status()
                with open(part, "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
            part.replace(target)
            return target.name
        except Exception as err:          # network hiccup: wait and retry
            print(f"retry {attempt}/{tries} {target.name}: {err}", flush=True)
            time.sleep(5 * attempt)
    raise RuntimeError(f"giving up on {target.name}")


def main(first=2015, last=2025, tile="h20v10", workers=4):
    earthaccess.login(strategy="netrc")
    granules = earthaccess.search_data(
        short_name="MOD13A3",
        version="061",
        temporal=(f"{first}-01-01", f"{last}-12-31"),
        granule_name=f"*.{tile}.*",
    )
    urls = [u for g in granules for u in g.data_links() if u.endswith(".hdf")]
    print(f"{len(urls)} files for {tile}, {first}-{last}", flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    session = earthaccess.get_requests_https_session()
    with ThreadPoolExecutor(workers) as pool:
        for name in pool.map(lambda u: fetch(session, u), urls):
            if name:
                print("saved", name, flush=True)


if __name__ == "__main__":
    args = sys.argv[1:]
    main(*(list(map(int, args[:2])) + args[2:3]))
