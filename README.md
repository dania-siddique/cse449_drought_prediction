# Drought Prediction from Satellite Data with PySpark

Course project for CSE449 (Distributed, Parallel and High-Performance Computing).

The project combines two satellite products to flag drought periods over Africa, using Apache Spark for the large rainfall rasters:

- **Rainfall:** CHIRPS 2.0, Africa 3-monthly totals, 0.05° grid (10 GeoTIFFs, May 2024 – Apr 2025)
- **Vegetation:** MODIS MOD13A3 v061, monthly NDVI at 1 km (9 HDF4 tiles, Jul 2024 – Mar 2025)

## Pipeline

1. **TIFF → CSV:** each CHIRPS raster is read with `tifffile`, no-data pixels are dropped, and the values are written to CSV.
2. **Spark statistics:** all CSVs (about 12.4 million rows) are loaded into one Spark DataFrame. The notebook then computes `describe()`, an approximate median (`percentile_approx`) and the mode (`groupBy` + `count`).
3. **Rainfall per period:** Spark pulls the period out of each filename (`input_file_name` + `regexp_extract`) and averages rainfall per 3-month window.
4. **NDVI:** GDAL reads the NDVI subdataset from each HDF file, masks the fill value (-3000), applies the 0.0001 scale and averages each tile.
5. **Drought flag:** NDVI and rainfall are merged on date. A month is flagged as drought when `NDVI < 0.35` and rainfall is below 50 mm. A severity score combines how far each value falls below its threshold.

## Repository layout

```
notebook/drought_pipeline.ipynb    Colab notebook (Tasks 2–4), outputs included
report/drought_prediction_report.docx
```

## Running it

The notebook was written for Google Colab.

1. Download the data (it isn't in the repo because it's about 280 MB):
   - CHIRPS: <https://data.chc.ucsb.edu/products/CHIRPS-2.0/africa_3-monthly/tifs/>. Get `data.2024.050607.tiff` through `data.2025.020304.tiff`.
   - MOD13A3 v061: <https://lpdaac.usgs.gov/products/mod13a3v061/> (a free NASA Earthdata login is needed). Get tiles h20v10, h21v10 and h20v11 for Jul 2024 – Mar 2025.
2. Put them in Google Drive at `MyDrive/chirp_tiff/` and `MyDrive/ndvi_hdf/`.
3. Mount Drive first: run the `drive.mount` cell before the TIFF conversion cell. Then run the rest from top to bottom.

## Tools

Python, PySpark 3.5, GDAL, tifffile, pandas, matplotlib, Google Colab.
