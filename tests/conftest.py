import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark():
    from src.spark_utils import get_spark
    s = get_spark("portfolio-tests")
    yield s
    s.stop()
