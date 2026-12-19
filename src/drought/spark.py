"""Start a local Spark session that can import this package on its workers."""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

SRC = str(Path(__file__).resolve().parents[1])


def get_spark(app="drought", memory="6g"):
    # workers are separate Python processes: point them at the same interpreter
    # and let them find the `drought` package
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ["PYTHONPATH"] = os.pathsep.join(
        p for p in [SRC, os.environ.get("PYTHONPATH", "")] if p)
    return (SparkSession.builder
            .master("local[*]")
            .appName(app)
            .config("spark.driver.memory", memory)
            .config("spark.sql.shuffle.partitions", "48")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())
