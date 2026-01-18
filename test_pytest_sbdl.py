import pytest
from utils.Utils import *
from utils.logger import *

@pytest.fixture(scope="session")
def spark():
    return get_spark_session("LOCAL")

def test_spark_session(spark):
   assert spark.version >= "4.1.0"



