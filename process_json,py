from pyspark.sql import SparkSession as ss
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
import json
import os

def process_users_data(spark, schema_path, data_path):
    """
    Loads user data with a predefined schema, applies transformations, and shows the result.

    :param spark: The active SparkSession.
    :param schema_path: Path to the JSON file defining the data schema.
    :param data_path: Path to the JSON data file.
    """
    # 1. Load the metadata structure from the JSON file
    print(f"Loading schema from: {schema_path}")
    with open(schema_path, "r") as f:
        schema_dict = json.load(f)
        users_schema = StructType.fromJson(schema_dict)

    print("Schema loaded successfully. Verifying structure:")
    print(users_schema)

    # 2. Read the JSON file using the explicit schema
    print(f"Loading data from: {data_path}")
    df = spark.read \
        .format("json") \
        .schema(users_schema) \
        .load(data_path)

    # 3. Apply Transformations: withColumns and filter
    processed_df = df \
        .withColumn("processed_timestamp", F.current_timestamp()) \
        .withColumn("is_active_user", F.col("id").isNotNull()) \
        .filter((F.col("id") < 5) & (F.col("address.city") == "Gwenborough"))

    print("\nData successfully read and transformed!")

    # Show results
    processed_df.printSchema()
    processed_df.show(5, truncate=False)


if __name__ == "__main__":
    # --- Configuration Block ---
    # Parameterize paths for better maintainability and portability.
    HOME_DIR = os.path.expanduser("~")
    PROJECT_ROOT = os.path.join(HOME_DIR, "projects/pysparkp")

    SCHEMA_PATH = os.path.join(PROJECT_ROOT, "metadata/users_schema.json")
    DATA_PATH = os.path.join(PROJECT_ROOT, "data/users_data.json")
    WAREHOUSE_DIR = os.path.join(HOME_DIR, "data/spark-warehouse")

    # --- Spark Initialization ---
    spark = ss.builder.appName("JSONParsing") \
        .config("spark.sql.warehouse.dir", WAREHOUSE_DIR) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "4") \
        .config("spark.sql.adaptive.coalescePartitions.shufflePartitions", "10") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1000000") \
        .config("spark.sql.shuffle.partitions", "10") \
        .config("spark.sql.files.maxPartitionBytes", "800000") \
        .getOrCreate()

    # --- Execution ---
    try:
        process_users_data(spark, SCHEMA_PATH, DATA_PATH)
    finally:
        print("\nStopping Spark session.")
        spark.stop()
