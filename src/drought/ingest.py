"""Turn raw satellite files into Parquet tables Spark can read.

Each function handles ONE file, so Spark can spread the files over its
workers (see pipeline.ingest_all). Output tables:

  modis/<file>.parquet   yyyymm, cell, ndvi (raw int16), reliability   (one row per 1 km pixel)
  chirps/<file>.parquet  yyyymm, cell, rain_mm                          (one row per 0.05 deg cell)
"""
import datetime as dt
import re
from functools import lru_cache
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .grid import tile_cells

NDVI_SDS = "1 km monthly NDVI"
RELIABILITY_SDS = "1 km monthly pixel reliability"
NDVI_FILL = -3000
CHIRPS_NODATA = -9999.0


def modis_info(path):
    """(yyyymm, h, v) from a name like MOD13A3.A2015001.h20v10.061.xxx.hdf"""
    m = re.search(r"\.A(\d{4})(\d{3})\.h(\d\d)v(\d\d)\.", Path(path).name)
    year, doy, h, v = map(int, m.groups())
    date = dt.date(year, 1, 1) + dt.timedelta(days=doy - 1)
    return date.year * 100 + date.month, h, v


def chirps_yyyymm(path):
    """yyyymm from a name like chirps-v2.0.2015.01.tif"""
    year, month = re.search(r"(\d{4})\.(\d{2})\.tif", Path(path).name).groups()
    return int(year) * 100 + int(month)


@lru_cache(maxsize=4)
def _cells(h, v):
    return tile_cells(h, v).ravel()


def read_modis(path):
    """NDVI (raw int16, scale 0.0001) and pixel reliability arrays of one HDF file."""
    from pyhdf.SD import SD, SDC   # imported here so the rest works without pyhdf

    sd = SD(str(path), SDC.READ)
    try:
        ndvi = sd.select(NDVI_SDS).get()
        rel = sd.select(RELIABILITY_SDS).get()
    finally:
        sd.end()
    return ndvi, rel


def modis_table(path):
    """One row per valid pixel: month, CHIRPS cell, NDVI, reliability."""
    yyyymm, h, v = modis_info(path)
    ndvi, rel = read_modis(path)
    ndvi, rel = ndvi.ravel(), rel.ravel()
    keep = ndvi != NDVI_FILL
    return pa.table({
        "yyyymm": pa.array(np.full(keep.sum(), yyyymm, np.int32)),
        "cell": pa.array(_cells(h, v)[keep]),
        "ndvi": pa.array(ndvi[keep].astype(np.int16)),
        "reliability": pa.array(rel[keep].astype(np.int8)),
    })


def chirps_table(path, cells):
    """Rainfall (mm/month) for the given CHIRPS cells of one GeoTIFF."""
    import tifffile

    rain = tifffile.imread(path).ravel()          # values are already in mm
    cells = np.asarray(cells, dtype=np.int32)
    values = rain[cells]
    keep = values != CHIRPS_NODATA
    return pa.table({
        "yyyymm": pa.array(np.full(keep.sum(), chirps_yyyymm(path), np.int32)),
        "cell": pa.array(cells[keep]),
        "rain_mm": pa.array(values[keep].astype(np.float32)),
    })


def write(table, out_dir, name):
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    target = out / (Path(name).stem + ".parquet")
    pq.write_table(table, target)
    return str(target), table.num_rows


def tile_cell_ids(h, v):
    """Every CHIRPS cell touched by a MODIS tile (used to cut CHIRPS to the tile)."""
    return np.unique(_cells(h, v))

