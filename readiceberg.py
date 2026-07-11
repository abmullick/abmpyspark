from common_env_parameter import *
from sparksession import create_spark_session


def read_from_iceberg(spark, config: dict, table_name: str):
  """Read data from an Apache Iceberg table into a PySpark DataFrame.

  This function constructs the full identifier for the Iceberg table using the
  provided configuration dictionary, reads the data and returns a DataFrame.

  Args:
    spark (SparkSession): The active SparkSession.
    config (dict): Configuration with keys 'iceberg_catalog', 'iceberg_schema',
             and 'db_table'.
  """

  iceberg_table_path = f"{config['iceberg_catalog']}.{config['iceberg_schema']}.{table_name}"
  df = spark.read.format("iceberg").load(iceberg_table_path)
  return df

