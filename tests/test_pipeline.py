import pytest

from drought import pipeline as P


@pytest.fixture(scope="session")
def spark():
    from drought.spark import get_spark
    s = get_spark("tests", memory="1g")
    yield s
    s.stop()


def test_cell_ndvi_drops_cloudy_pixels_and_thin_cells(spark):
    rows = [(202401, 1, 5000, 0)] * 10 + [(202401, 1, -1000, 3)] * 5   # 5 cloudy pixels
    rows += [(202401, 2, 7000, 0)] * 3                                  # too few pixels
    df = spark.createDataFrame(rows, "yyyymm int, cell int, ndvi short, reliability byte")
    out = P.cell_ndvi(df).collect()
    assert len(out) == 1 and out[0].cell == 1
    assert out[0].ndvi == pytest.approx(0.5) and out[0].n_pixels == 10


def test_rain_3month_crosses_year_and_needs_three_months(spark):
    rows = [(202411, 1, 10.0), (202412, 1, 20.0), (202501, 1, 30.0), (202502, 1, 40.0)]
    df = spark.createDataFrame(rows, "yyyymm int, cell int, rain_mm float")
    got = {r.yyyymm: r.rain3_mm for r in P.rain_3month(df).collect()}
    assert got == {202411: None, 202412: None, 202501: 60.0, 202502: 90.0}


def test_rain_3month_gap_gives_null(spark):
    rows = [(202401, 1, 10.0), (202403, 1, 30.0), (202404, 1, 40.0)]    # Feb missing
    df = spark.createDataFrame(rows, "yyyymm int, cell int, rain_mm float")
    got = {r.yyyymm: r.rain3_mm for r in P.rain_3month(df).collect()}
    assert got[202403] is None and got[202404] is None


def _indices(spark, ndvi_by_year, rain3_by_year):
    ndvi = spark.createDataFrame([(y * 100 + 2, 1, v) for y, v in ndvi_by_year.items()],
                                 "yyyymm int, cell int, ndvi double")
    rain = spark.createDataFrame([(y * 100 + 2, 1, 50.0, r) for y, r in rain3_by_year.items()],
                                 "yyyymm int, cell int, rain_mm double, rain3_mm double")
    return {r.yyyymm // 100: r for r in P.drought_indices(ndvi, rain).collect()}


def test_vci_spa_and_drought_flag(spark):
    years = range(2015, 2025)
    ndvi = {y: 0.6 for y in years} | {2016: 0.3, 2020: 0.8}
    rain = {y: 600.0 for y in years} | {2016: 200.0, 2020: 900.0}
    out = _indices(spark, ndvi, rain)
    assert out[2016].vci == pytest.approx(0) and out[2020].vci == pytest.approx(100)
    assert out[2016].spa3 < -1 and out[2016].drought
    assert not out[2020].drought and not out[2018].drought


def test_no_rain_anomaly_in_a_month_that_is_always_dry(spark):
    years = range(2015, 2025)
    out = _indices(spark, {y: 0.3 + y % 3 / 10 for y in years}, {y: 0.0 for y in years})
    assert all(r.spa3 is None for r in out.values())
    assert not any(r.drought for r in out.values())   # never flagged without a real deficit


def test_lag_correlation_finds_the_lag(spark):
    import math
    rows = []
    for cell in range(3):
        for t in range(48):
            y, m = divmod(t, 12)
            spa = math.sin(t * 1.3 + cell)
            ndvi_z = math.sin((t - 1) * 1.3 + cell)             # follows rain 1 month later
            rows.append(((2015 + y) * 100 + m + 1, cell, spa, ndvi_z))
    df = spark.createDataFrame(rows, "yyyymm int, cell int, spa3 double, ndvi_z double")
    r = {row.lag_months: row.r for row in P.lag_correlation(df, 2).collect()}
    assert r[1] == pytest.approx(1.0) and r[1] > abs(r[0]) and r[1] > abs(r[2])
