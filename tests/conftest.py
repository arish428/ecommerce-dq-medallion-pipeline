import os
import time

import pytest

# Python datetimes in tests are naive; keep the driver and Spark both on UTC so
# results don't depend on the machine's local timezone.
os.environ["TZ"] = "UTC"
time.tzset()

from medallion.spark import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = get_spark("medallion-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
