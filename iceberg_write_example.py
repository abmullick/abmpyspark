from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os
import shutil
import glob
import inspect
from typing import Dict, Any
from pyspark.sql import DataFrame

# --- Configuration Block ---
HOME_DIR = os.path.expanduser("~")
PROJECT_ROOT = os.path.join(HOME_DIR, "projects")

CONFIG = {
    "app_name": "IcebergDeclarativePipeline",
    "jars_dir": os.path.join(PROJECT_ROOT, "setup/jars"),
    "jar_patterns": ["iceberg-spark-runtime-*.jar"],
    "warehouse_dir": os.path.join(HOME_DIR, "data/iceberg-warehouse"),
    "catalog_name": "local_iceberg",
    "database_name": "default",
    "table_name": "sales_report"
}

def _find_jar_files(config: Dict[str, Any]) -> str:
    """Finds JAR files and returns a comma-separated path string."""
    found_jars = []
    for pattern in config["jar_patterns"]:
        result = glob.glob(os.path.join(config["jars_dir"], pattern))
        if not result:
            raise FileNotFoundError(f"Could not find JAR for pattern: {pattern}")
        found_jars.append(result[0])
        print(f"Found JAR: {os.path.basename(result[0])}")
    return ",".join(found_jars)

def create_spark_session(config: Dict[str, Any]) -> SparkSession:
    """Initializes and returns a SparkSession configured for Iceberg."""
    if os.path.exists(config["warehouse_dir"]):
        print(f"Removing existing warehouse: {config['warehouse_dir']}")
        shutil.rmtree(config["warehouse_dir"])

    print("Creating Spark session with Iceberg support...")
    return SparkSession.builder \
        .appName(config["app_name"]) \
        .config("spark.jars", _find_jar_files(config)) \
        .config(f"spark.sql.catalog.{config['catalog_name']}", "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{config['catalog_name']}.type", "hadoop") \
        .config(f"spark.sql.catalog.{config['catalog_name']}.warehouse", config["warehouse_dir"]) \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .getOrCreate()

def create_source_data(spark: SparkSession) -> DataFrame:
    """Creates and returns a sample DataFrame of sales data."""
    print("\n>>> Step 1: Creating source DataFrame")
    data = [
        (1, "2024-01-15", "Laptop", "Electronics", 1, 1200.00),
        (2, "2024-01-15", "Mouse", "Electronics", 2, 25.50),
        (3, "2024-01-16", "Desk Chair", "Furniture", 1, 150.00),
        (4, "2024-01-16", "Laptop", "Electronics", 1, 1250.00),
    ]
    columns = ["sale_id", "sale_date", "product", "category", "quantity", "price"]
    df = spark.createDataFrame(data, columns)
    df.show()
    return df

def write_to_iceberg(df: DataFrame, config: Dict[str, Any]):
    """Writes the source DataFrame to a partitioned Iceberg table."""
    print("\n>>> Step 2: Writing DataFrame to Iceberg")
    table_identifier = f"{config['catalog_name']}.{config['database_name']}.{config['table_name']}"
    print(f"Writing data to Iceberg table: {table_identifier}")
    df.writeTo(table_identifier).partitionedBy("category").createOrReplace()
    print("Write complete.")

def verify_iceberg_table(spark: SparkSession, config: Dict[str, Any]):
    """Reads the data back from the Iceberg table to verify the write operation."""
    print("\n>>> Step 3: Verifying data from Iceberg table")
    table_identifier = f"{config['catalog_name']}.{config['database_name']}.{config['table_name']}"
    iceberg_df = spark.table(table_identifier)
    iceberg_df.show()
    print(f"Iceberg files are located in: {config['warehouse_dir']}")

def main():
    """Main ETL pipeline execution function."""
    spark = create_spark_session(CONFIG)
    try:
        # 1. Create source data
        sales_df = create_source_data(spark)
        # 2. Write data to Iceberg
        write_to_iceberg(sales_df, CONFIG)
        # 3. Verify the write operation
        verify_iceberg_table(spark, CONFIG)
        print("\n--- Pipeline execution complete. ---")
    except Exception as e:
        print(f"\n--- Pipeline failed ---")
        print(f"An error occurred: {e}")
        raise
    finally:
        print("\nStopping Spark session.")
        spark.stop()

if __name__ == "__main__":
    main()