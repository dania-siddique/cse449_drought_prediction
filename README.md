# Drought Detection from Satellite Data with PySpark

Course project for CSE449 (Distributed, Parallel and High-Performance Computing).

This project combines 11 years of satellite vegetation and rainfall data over Zambia. It uses Apache Spark to process about **190 million pixel records** and shows where and when drought hit.

![VCI map, March 2023 vs March 2024](figures/vci_map.png)

## Data

| | Product | Resolution | Coverage |
|---|---|---|---|
| Vegetation | MODIS **MOD13A3** v061, monthly NDVI | 1 km | tile h20v10: 10–20°S, 20.3–31.9°E (most of Zambia) |
| Rainfall | **CHIRPS** v2.0, Africa monthly | 0.05° (≈5.5 km) | cut to the same tile |

The period is Jan 2015 – Dec 2025: 132 months of each. That's 2.7 GB of HDF4 and 1.3 GB of GeoTIFF.

## Method

1. **Ingest (Spark, one task per file).** HDF4 and GeoTIFF files can't be read by Spark directly, so each Spark task opens one file with Python (`pyhdf`, `tifffile`) and writes it to Parquet. MODIS pixels flagged as cloudy or snowy are removed later using the product's pixel-reliability layer.
2. **Same ground for both datasets.** Each 1 km MODIS pixel is converted from the sinusoidal projection to lat/lon and assigned to the 0.05° CHIRPS cell it falls in. Spark then averages about 30 pixels per cell (`groupBy`). The result is 41,562 cells × 132 months.
3. **3-month rainfall.** A Spark window function sums each cell's rain over the current and previous 2 months.
4. **Compare each place with its own history.** For every cell and calendar month (for example, all Marches from 2015 to 2025):
   - **VCI** (Vegetation Condition Index) = 100 × (NDVI − min) / (max − min). VCI < 35 means vegetation stress.
   - **SPA3** = (3-month rain − mean) / std. SPA3 < −1 means a rainfall deficit.
   - **Drought** means both are true at once.
5. **Summaries.** The pipeline produces the share of the region in drought each month, a rainy-season ranking and the lag between rain and vegetation.

Running everything on 12 local cores takes about 4 minutes for ingestion and about 30 s for the analysis.

## Results

![Drought timeline](figures/drought_timeline.png)

**Rainy seasons (Dec–Apr), ranked by the dataset:**

| Season | Region in drought | Mean VCI | Mean SPA3 |
|---|---|---|---|
| **2023/24** | **31.1%** | 38.3 | −0.78 |
| 2018/19 | 16.7% | 39.8 | −0.50 |
| 2015/16 | 6.6% | 50.7 | −0.15 |
| 2022/23 | 6.4% | 54.0 | −0.28 |
| 2019/20 | 5.0% | 49.9 | −0.01 |
| 2024/25 | 3.9% | 54.0 | −0.20 |
| 2021/22 | 3.2% | 61.1 | 0.08 |
| 2020/21 | 1.7% | 63.4 | 0.53 |
| 2017/18 | 1.6% | 59.6 | 0.60 |
| 2016/17 | 0.6% | 68.1 | 1.00 |

- **The method finds the real droughts without being told about them.** 2023/24 is the worst season by far, reaching 63% of the region in March 2024. Zambia declared a national drought disaster in February 2024. 2018/19 and 2015/16, both known southern-African drought years, come next.
- **Vegetation reacts to rain about 1 month later.** The correlation between the NDVI anomaly and the rainfall anomaly peaks at a 1-month lag (r = 0.31) and fades after that (0.25, 0.21).
- **Comparing with the local normal makes the difference.** The prototype's fixed rule (NDVI < 0.35 and rain < 50 mm) mostly follows the seasons: applied cell by cell, it marks about 50% of the region each September, when the land is naturally dry. The anomaly-based indices separate an unusual year from a usual season. They mark 63% of the region in March 2024, compared with 1% for the fixed rule.

![Fixed rule vs anomaly-based drought](figures/old_vs_new.png)

## How the project grew

The project started as a course prototype (May 2025, in this repo's git history). It built the core pipeline: CHIRPS rainfall and MODIS NDVI loaded with PySpark, merged by month, and checked against a drought rule. This version builds on that foundation:

- **Longer record:** from 9 months to 11 years (2015–2025), so each place can be compared with its own normal for that time of year.
- **One consistent region:** every month uses the same MODIS tile, so changes over time come from the land itself rather than from a change of area.
- **Pixel-level matching:** each 1 km NDVI pixel is paired with the rainfall cell it falls in, so vegetation and rain describe exactly the same ground. Rainfall is read directly in mm, as CHIRPS publishes it.
- **Standard drought indices:** the first fixed threshold is replaced with VCI and a rainfall anomaly, the approach used in the drought-monitoring paper reviewed for the course.
- **More Spark:** parallel file ingestion and about 190 million pixel rows, compared with about 12 million in the prototype.

## Run it

You need Python 3.11+ and Java 17 (for Spark). Set `JAVA_HOME` to the Java folder.

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements.txt        # .venv/bin/pip on Linux/macOS

python scripts/download_chirps.py 2015 2025          # ~1.3 GB, no account needed
# MODIS needs a free NASA Earthdata account (https://urs.earthdata.nasa.gov); log in once:
python -c "import earthaccess; earthaccess.login(strategy='interactive', persist=True)"
python scripts/download_modis.py 2015 2025 h20v10    # ~2.7 GB

jupyter nbconvert --to notebook --execute --inplace notebook/drought_pipeline.ipynb
python -m pytest                                     # 12 tests
```

On Windows, Spark reads Parquet from a list of file paths, not a folder (see `read_parquet_dir`), so no `winutils.exe` is needed. A different MODIS tile works the same way: change the tile in both scripts and in the notebook.

## Repository layout

```
scripts/      download_chirps.py, download_modis.py
src/drought/  grid.py (MODIS ↔ CHIRPS grid), ingest.py (file → Parquet), pipeline.py (Spark steps), spark.py
notebook/     drought_pipeline.ipynb (executed, with all figures)
figures/      PNG outputs
results/      monthly_summary.csv, rainy_seasons.csv, lag_correlation.csv
tests/        grid, file parsing and each Spark step on small synthetic data
```

## Background

The VCI-based approach follows the paper reviewed for the course, [*Using Satellite Images for Drought Monitoring: A Knowledge Discovery Approach*](https://www.researchgate.net/publication/260248307_Using_Satellite_Images_for_Drought_Monitoring_A_Knowledge_Discovery_Approach). That paper also measures how far NDVI deviates from its long-term normal, and uses VCI, rather than relying on a fixed value.

- Kogan, F. N. (1995). Application of vegetation index and brightness temperature for drought detection. *Advances in Space Research* 15(11).
- Funk, C. et al. (2015). The climate hazards infrared precipitation with stations (CHIRPS). *Scientific Data* 2, 150066.
- Didan, K. (2021). MODIS/Terra Vegetation Indices Monthly L3 Global 1km SIN Grid V061. NASA LP DAAC.
