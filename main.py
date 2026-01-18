import sys
from utils.Utils import get_spark_session
from utils.logger import *
if __name__ == "__main__":

    if len(sys.argv) < 2:
        print("Arguments are missing")
        sys.exit(-1)

    env = sys.argv[1]
    load_date = sys.argv[2]


    spark = get_spark_session(env)
    logger = logger(spark)

    logger.info("Finished creating spark session")

