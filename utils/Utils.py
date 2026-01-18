from pyspark.sql import SparkSession

def get_spark_session(env : str):
    if env == 'local':
        spark = (SparkSession.builder
                 .config('spark.driver.extraJavaOptions',
                         '-Dlog4j.configuration=file:log4j.properties')
                 .master("local[2]")
                 .appName("Utils")
                 .enableHiveSupport()
                 .getOrCreate()
                 )
    else:
        spark = (SparkSession.builder
                 .enableHiveSupport()
                 .getOrCreate()
                 )
    return spark