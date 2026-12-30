import sys
from pathlib import Path

import pytest

for pasta in ("pipelines", "simulador", "batch"):
    sys.path.insert(0, str(Path(__file__).parents[1] / pasta))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession  # só os testes de pipeline precisam de Spark e Java

    s = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()
