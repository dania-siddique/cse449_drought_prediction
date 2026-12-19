"""Spark pipeline: pixels -> cell-months -> drought indices -> regional summary.

Drought is judged against each place's own history for that calendar month,
not against a fixed number, because a dry-season low NDVI is normal there:

  VCI  (Vegetation Condition Index, Kogan 1995)
       = 100 * (NDVI - min) / (max - min), min/max over all years for that cell
       and calendar month. VCI < 35 -> vegetation stress.
  SPA3 (Standardised Precipitation Anomaly, 3-month)
       = (rain over the last 3 months - mean) / std, same cell and calendar
       month. SPA3 < -1 -> rainfall deficit.
  Drought = both at once.
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

GOOD_RELIABILITY = (0, 1)    # MOD13A3 pixel reliability: 0 good, 1 marginal
MIN_PIXELS = 10              # need >= 10 good 1 km pixels in a ~5.5 km cell
VCI_DROUGHT = 35.0
SPA_DEFICIT = -1.0


# ---------------------------------------------------------------- ingestion
def ingest_all(spark: SparkSession, modis_files, chirps_files, out_dir, h, v):
    """Convert all raw files to Parquet, one Spark task per file.

    The raw formats (HDF4, GeoTIFF) can't be read by Spark directly, so each
    task runs the Python reader for one file and writes its own Parquet file.
    """
    from . import ingest

    cells = ingest.tile_cell_ids(h, v).tolist()
    sc = spark.sparkContext
    cells_bc = sc.broadcast(cells)
    modis_out, chirps_out = f"{out_dir}/modis", f"{out_dir}/chirps"

    def do_modis(path):
        return ingest.write(ingest.modis_table(path), modis_out, path)

    def do_chirps(path):
        return ingest.write(ingest.chirps_table(path, cells_bc.value), chirps_out, path)

    m = sc.parallelize(modis_files, max(1, len(modis_files))).map(do_modis).collect()
    c = sc.parallelize(chirps_files, max(1, len(chirps_files))).map(do_chirps).collect()
    return sum(n for _, n in m), sum(n for _, n in c)


def read_parquet_dir(spark: SparkSession, folder) -> DataFrame:
    """Read every Parquet file in a folder.

    The files are passed one by one instead of the folder itself: listing a
    folder makes Hadoop call a native Windows helper (winutils/hadoop.dll) that
    a plain pip install doesn't have. On Linux/Colab both ways work.
    """
    from pathlib import Path
    files = sorted(str(p) for p in Path(folder).glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"no parquet files in {folder}")
    return spark.read.parquet(*files)


# ------------------------------------------------------------ cell-months
def cell_ndvi(pixels: DataFrame) -> DataFrame:
    """Average the good 1 km pixels inside each CHIRPS cell, per month."""
    return (pixels
            .where(F.col("reliability").isin(*GOOD_RELIABILITY))
            .groupBy("yyyymm", "cell")
            .agg((F.avg("ndvi") * 1e-4).alias("ndvi"), F.count("*").alias("n_pixels"))
            .where(F.col("n_pixels") >= MIN_PIXELS))


def _month_index(col="yyyymm"):
    return (F.floor(F.col(col) / 100) * 12 + F.col(col) % 100 - 1).cast("int")


def rain_3month(rain: DataFrame) -> DataFrame:
    """Rain summed over this month and the 2 before it (null if any is missing)."""
    w = Window.partitionBy("cell").orderBy("m").rangeBetween(-2, 0)
    return (rain.withColumn("m", _month_index())
            .withColumn("rain3_mm", F.sum("rain_mm").over(w))
            .withColumn("n3", F.count("rain_mm").over(w))
            .withColumn("rain3_mm", F.when(F.col("n3") == 3, F.col("rain3_mm")))
            .drop("n3", "m"))


def drought_indices(ndvi: DataFrame, rain3: DataFrame) -> DataFrame:
    """Join NDVI and rain per cell-month and add VCI, NDVI z-score, SPA3, flags."""
    df = (ndvi.join(rain3, ["yyyymm", "cell"], "inner")
          .withColumn("cal_month", (F.col("yyyymm") % 100).cast("int")))
    clim = Window.partitionBy("cell", "cal_month")
    df = (df
          .withColumn("ndvi_min", F.min("ndvi").over(clim))
          .withColumn("ndvi_max", F.max("ndvi").over(clim))
          .withColumn("ndvi_mean", F.avg("ndvi").over(clim))
          .withColumn("ndvi_std", F.stddev("ndvi").over(clim))
          .withColumn("rain3_mean", F.avg("rain3_mm").over(clim))
          .withColumn("rain3_std", F.stddev("rain3_mm").over(clim)))
    span = F.col("ndvi_max") - F.col("ndvi_min")
    df = (df
          .withColumn("vci", F.when(span > 0, 100 * (F.col("ndvi") - F.col("ndvi_min")) / span))
          .withColumn("ndvi_z", F.when(F.col("ndvi_std") > 0,
                                       (F.col("ndvi") - F.col("ndvi_mean")) / F.col("ndvi_std")))
          # a dry-season month with ~0 rain every year has no meaningful anomaly
          .withColumn("spa3", F.when((F.col("rain3_std") > 1.0),
                                     (F.col("rain3_mm") - F.col("rain3_mean")) / F.col("rain3_std")))
          .withColumn("veg_stress", F.col("vci") < VCI_DROUGHT)
          .withColumn("rain_deficit", F.col("spa3") < SPA_DEFICIT)
          .withColumn("drought", F.col("veg_stress") & F.col("rain_deficit")))
    return df.drop("ndvi_min", "ndvi_max", "ndvi_mean", "ndvi_std", "rain3_mean", "rain3_std")


# ---------------------------------------------------------------- summaries
def _share(flag):
    return F.avg(F.col(flag).cast("double"))


def region_monthly(idx: DataFrame) -> DataFrame:
    """One row per month: regional means and the share of cells in each state."""
    return (idx.groupBy("yyyymm")
            .agg(F.count("*").alias("cells"),
                 F.avg("ndvi").alias("ndvi"),
                 F.avg("rain_mm").alias("rain_mm"),
                 F.avg("vci").alias("vci"),
                 F.avg("spa3").alias("spa3"),
                 _share("veg_stress").alias("share_veg_stress"),
                 _share("rain_deficit").alias("share_rain_deficit"),
                 _share("drought").alias("share_drought"))
            .orderBy("yyyymm"))


def lag_correlation(idx: DataFrame, max_lag=3) -> DataFrame:
    """Correlation between NDVI anomaly and rainfall anomaly k months earlier."""
    w = Window.partitionBy("cell").orderBy("m")
    df = idx.withColumn("m", _month_index())
    rows = []
    for k in range(max_lag + 1):
        lagged = df.withColumn("spa3_lag", F.lag("spa3", k).over(w) if k else F.col("spa3"))
        # lag() counts rows; make sure those rows really are k months apart
        if k:
            lagged = lagged.withColumn("gap", F.col("m") - F.lag("m", k).over(w)).where(F.col("gap") == k)
        r = lagged.where(F.col("ndvi_z").isNotNull() & F.col("spa3_lag").isNotNull()) \
                  .agg(F.corr("ndvi_z", "spa3_lag").alias("r"), F.count("*").alias("n")).first()
        rows.append((k, float(r["r"]), int(r["n"])))
    return idx.sparkSession.createDataFrame(rows, "lag_months int, r double, n long")
