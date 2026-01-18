from pyspark.sql.types import StructType, StringType, DateType, StructField, TimestampType, IntegerType
from utils import ConfigLoader
from utils.ConfigLoader import get_config


def get_account_schema():
    schema = StructType([
        StructField("load_date", DateType(), True),
        StructField("active_ind", IntegerType(), True),
        StructField("account_id", StringType(), True),
        StructField("source_sys", StringType(), True),
        StructField("account_start_date", TimestampType(), True),
        StructField("legal_title_1", StringType(), True),
        StructField("legal_title_2", StringType(), True),
        StructField("tax_id_type", StringType(), True),
        StructField("tax_id", StringType(), True),
        StructField("branch_code", StringType(), True),
        StructField("country", StringType(), True)
    ])
    return schema


def get_party_schema():
    schema = StructType([
        StructField("load_date", DateType(), True),
        StructField("account_id", StringType(), True),
        StructField("party_id", StringType(), True),
        StructField("relation_type", StringType(), True),
        StructField("relation_start_date", TimestampType(), True)
    ])
    return schema

def get_address_schema():

    schema = StructType([
        StructField("load_date", DateType(), True),
        StructField("party_id", StringType(), True),
        StructField("address_line_1", StringType(), True),
        StructField("address_line_2", StringType(), True),
        StructField("city", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("country_of_address", StringType(), True),
        StructField("address_start_date", DateType(), True)
    ])
    return schema

def read_accounts(spark, env):
    runtime_filter = ConfigLoader.get_data_filter(env, "accounts.filter")
    conf =  ConfigLoader.get_config(env)

    if conf['enable_hive'] == 'true':
        return spark.sql("SELECT * FROM " +  conf['hive_db'] + ".accounts").where(runtime_filter)
    else:
        return (spark.read
                .format("csv")
                .option("header", "true")
                .schema(get_account_schema())
                .load("test_data/accounts.csv")
                .filter(runtime_filter)
                )

def read_parties(spark, env):
    runtime_filter = ConfigLoader.get_data_filter(env, "parties.filter")
    conf = ConfigLoader.get_config(env)

    if conf['enable_hive'] == 'true':
        return spark.sql("SELECT * FROM " + conf['hive_db'] + ".parties").where(runtime_filter)

    else:
        return (spark.read
                .format("csv")
                .option("header", "true")
                .schema(get_party_schema())
                .load("test_data/parties.csv")
                .filter(runtime_filter)
                )

def read_address(spark, env):
    runtime_filter = ConfigLoader.get_data_filter(env, "address.filter")
    conf = ConfigLoader.get_config(env)

    if conf['enable_hive'] == 'true':
        return spark.sql("SELECT * FROM " + conf['hive_db'] + ".address").where(runtime_filter)
    else:
        return (
            spark.read
            .format("csv")
            .option("header", "true")
            .schema(get_address_schema())
            .load("test_data/address.csv")
            .filter(runtime_filter)
        )

