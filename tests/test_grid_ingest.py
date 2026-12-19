from pathlib import Path

import numpy as np
import pytest
import tifffile

from drought import grid, ingest

REAL_HDF = next(iter(sorted((Path(__file__).resolve().parents[1] / "data" / "modis").glob("MOD13A3.A2024183.h20v10.*.hdf"))), None)


def test_tile_h20v10_matches_nasa_bounding_box():
    # NASA metadata for h20v10: lat -10..-20, lon 20.31..31.93
    lat, lon = grid.modis_pixel_latlon(20, 10)
    assert lat.max() == pytest.approx(-10, abs=0.01)
    assert lat.min() == pytest.approx(-20, abs=0.01)
    assert lon.min() == pytest.approx(20.31, abs=0.02)
    assert lon.max() == pytest.approx(31.93, abs=0.02)


def test_cell_round_trip_and_lusaka_is_in_tile():
    cell = grid.chirps_cell(-15.42, 28.28)              # Lusaka
    lat, lon = grid.cell_center(cell)
    assert abs(lat + 15.42) <= 0.025 and abs(lon - 28.28) <= 0.025
    assert cell in set(ingest.tile_cell_ids(20, 10))


def test_every_cell_gets_about_30_pixels():
    counts = np.bincount(grid.tile_cells(20, 10).ravel() - ingest.tile_cell_ids(20, 10).min())
    counts = counts[counts > 0]
    assert 25 <= np.median(counts) <= 35                # 5.5 km cell / 1 km pixels


def test_dates_from_file_names():
    assert ingest.modis_info("MOD13A3.A2015001.h20v10.061.x.hdf") == (201501, 20, 10)
    assert ingest.modis_info("MOD13A3.A2024183.h20v10.061.x.hdf") == (202407, 20, 10)  # leap year
    assert ingest.chirps_yyyymm("chirps-v2.0.2025.12.tif") == 202512


def test_chirps_values_are_kept_in_mm_and_nodata_dropped(tmp_path):
    raster = np.zeros((grid.CHIRPS_ROWS, grid.CHIRPS_COLS), np.float32)
    raster.flat[[10, 20, 30]] = [123.5, ingest.CHIRPS_NODATA, 0.0]
    path = tmp_path / "chirps-v2.0.2024.02.tif"
    tifffile.imwrite(path, raster)
    t = ingest.chirps_table(path, [10, 20, 30]).to_pydict()
    assert t == {"yyyymm": [202402, 202402], "cell": [10, 30], "rain_mm": [123.5, 0.0]}


@pytest.mark.skipif(REAL_HDF is None, reason="run scripts/download_modis.py first")
def test_real_modis_file():
    t = ingest.modis_table(REAL_HDF).to_pandas()
    assert set(t.yyyymm) == {202407}
    assert 1_000_000 < len(t) <= 1200 * 1200
    assert t.ndvi.between(-2000, 10000).all()          # valid NDVI range, raw scale
    assert set(t.reliability) <= {0, 1, 2, 3}
