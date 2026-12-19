"""Put MODIS pixels and CHIRPS cells on one common grid.

MODIS tiles use a sinusoidal projection (metres); CHIRPS uses plain lat/lon.
Every 1 km MODIS pixel is mapped to the 0.05 degree CHIRPS cell it falls in,
so NDVI and rainfall are always compared over exactly the same ground.
"""
import numpy as np

# MODIS sinusoidal grid (MODIS Land tile grid definition)
EARTH_RADIUS = 6371007.181          # metres, sphere used by MODIS
TILE_SIZE = 1111950.5197665554      # metres per 10-degree tile
X_MIN = -20015109.355798            # left edge of tile h00
Y_MAX = 10007554.677899             # top edge of tile v00
PIXELS_1KM = 1200                   # pixels per tile side at 1 km

# CHIRPS Africa grid (from the GeoTIFF tags)
CHIRPS_WEST, CHIRPS_NORTH, CHIRPS_RES = -20.0, 40.0, 0.05
CHIRPS_COLS, CHIRPS_ROWS = 1500, 1600


def modis_pixel_latlon(h, v, n=PIXELS_1KM):
    """Latitude and longitude (degrees) of every pixel centre in tile hXXvYY."""
    size = TILE_SIZE / n
    idx = np.arange(n) + 0.5
    x = X_MIN + h * TILE_SIZE + idx * size             # one value per column
    y = Y_MAX - v * TILE_SIZE - idx * size             # one value per row
    lat = np.degrees(y / EARTH_RADIUS)
    lon = np.degrees(x[None, :] / (EARTH_RADIUS * np.cos(np.radians(lat))[:, None]))
    return np.broadcast_to(lat[:, None], lon.shape), lon


def chirps_cell(lat, lon):
    """CHIRPS cell id (row * 1500 + col) for the given coordinates."""
    row = np.floor((CHIRPS_NORTH - np.asarray(lat)) / CHIRPS_RES).astype(np.int64)
    col = np.floor((np.asarray(lon) - CHIRPS_WEST) / CHIRPS_RES).astype(np.int64)
    return (row * CHIRPS_COLS + col).astype(np.int32)


def cell_center(cell):
    """Inverse of chirps_cell: centre lat/lon of a cell id."""
    row, col = np.divmod(np.asarray(cell), CHIRPS_COLS)
    lat = CHIRPS_NORTH - (row + 0.5) * CHIRPS_RES
    lon = CHIRPS_WEST + (col + 0.5) * CHIRPS_RES
    return lat, lon


def tile_cells(h, v):
    """CHIRPS cell id for every pixel of a MODIS tile, shape (1200, 1200)."""
    return chirps_cell(*modis_pixel_latlon(h, v))
