from pyspark.sql import SparkSession as ss, DataFrame
from pyspark.sql import functions as F
import os   

HOME_DIR = os.path.expanduser("~")
PROJECT_ROOT = os.path.join(HOME_DIR, "projects")
JAR_PATH = os.path.join(PROJECT_ROOT, "setup/jars/")



def write_to_iceberg(spark: ss, df: DataFrame, config: dict):
    """
    Writes a PySpark DataFrame to an Apache Iceberg table.

    This function takes a DataFrame and saves it as an Iceberg table. The table's
    identifier is constructed using details from the provided configuration dictionary.
    The write operation is performed in 'overwrite' mode, which will replace the
    table and its data if it already exists.

    Args:
        spark (SparkSession): The active SparkSession. While not directly used in
                              the function body, it's passed for context and consistency.
        df (DataFrame): The PySpark DataFrame to be written to Iceberg.
        config (dict): A configuration dictionary containing the necessary details
                       for the Iceberg table, including:
                       - 'iceberg_catalog': The name of the Iceberg catalog.
                       - 'iceberg_schema': The schema (database) within the catalog.
                       - 'db_table': The name of the target table.
    """
    iceberg_table_path = f"{config['iceberg_catalog']}.{config['iceberg_schema']}.{config['db_table']}"
    (df.write.format("iceberg")
       .mode("overwrite")
       .saveAsTable(iceberg_table_path))