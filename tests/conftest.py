import pytest

from aml.common.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    s = get_spark("aml-tests")
    yield s
    s.stop()
