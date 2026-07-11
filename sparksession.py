#Author: Abhisek Basu Mullick

import os
import sys
from pyspark.sql import SparkSession as ss
from common_env_parameter import SPARK_WAREHOUSE_DIR, SPARK_EVENT_LOG_DIR

def create_spark_session(config : dict) -> ss:
    """
    Creates and configures a SparkSession with support for PostgreSQL and Apache Iceberg.

    This function builds a SparkSession tailored for a data pipeline that interacts
    with both a PostgreSQL database and an Apache Iceberg data warehouse. It dynamically
    configures the Iceberg catalog based on the provided configuration dictionary.

    Key Configurations:
    - Includes JARs for PostgreSQL and Iceberg.
    - Enables Iceberg's Spark SQL extensions.
    - Sets up a Hadoop-based Iceberg catalog for local file system storage.
    - Configures performance optimizations like adaptive query execution.
    - Sets up standard directories for the Spark warehouse and event logs.

    Args:
        config (dict): A dictionary containing configuration parameters.
            Expected keys:
            - 'iceberg_catalog' (str): The name to be used for the Iceberg catalog.
            - 'postgres_jar_path' (str): The file path to the PostgreSQL JDBC driver JAR.
            - 'iceberg_jar_path' (str): The file path to the Iceberg Spark runtime JAR.

    Returns:
        ss: A fully configured SparkSession instance ready for use.
    """
    # Dynamically build the list of JARs to include
    jar_paths = []
    if 'postgres_jar_path' in config:
        jar_paths.append(config['postgres_jar_path'])
    if 'iceberg_jar_path' in config:
        jar_paths.append(config['iceberg_jar_path'])

    # Create a spark session for Iceberg and PostgreSQL
    builder = (ss.builder.appName(config.get("app_name", "PySparkApp"))
                 .config("spark.jars", ",".join(jar_paths))
                 # Iceberg Extensions
                 .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                 )

    # Dynamically configure all catalogs passed in the config
    catalog_names = config["iceberg_catalog"]
    if isinstance(catalog_names, str):
        catalog_names = [catalog_names]

    for catalog_name in catalog_names:
        builder = builder.config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog") \
                         .config(f"spark.sql.catalog.{catalog_name}.type", "hadoop") \
                         .config(f"spark.sql.catalog.{catalog_name}.warehouse", SPARK_WAREHOUSE_DIR)

    # Add remaining configurations
    spark = (builder
              .config("spark.shuffle.partitions", "16")
              .config("spark.sql.adaptive.enabled", "true")
              .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
              .config("spark.sql.warehouse.dir", SPARK_WAREHOUSE_DIR)
              .config("spark.eventLog.enabled", "true")
              .config("spark.eventLog.dir", SPARK_EVENT_LOG_DIR)
              ).getOrCreate()
    
    return spark
