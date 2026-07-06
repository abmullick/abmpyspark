from pyspark.sql import SparkSession as ss
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql import DataFrame
from pyspark import pipelines as dp
import os

# --- Configuration Block ---
# Centralizing paths and configurations makes the script easier to manage.
HOME_DIR = os.path.expanduser("~")
PROJECT_ROOT = os.path.join(HOME_DIR, "projects")

CONFIG = {
    "app_name": "WindowFunctionAnalysis",
    "warehouse_dir": os.path.join(HOME_DIR, "data/spark-warehouse"),
    "postgres_jar_path": os.path.join(PROJECT_ROOT, "setup/jars/postgresql-42.7.2.jar"),
    "creds_file": os.path.join(PROJECT_ROOT, "setup/creds"),
    "db_url": "jdbc:postgresql://localhost:5432/postgres",
    "db_user": "postgres",
    "db_table": "sales",
    "db_driver": "org.postgresql.Driver"
}

def get_db_password(creds_file_path: str) -> str:
    """
    Reads database password from a credentials file.
    For production, consider using environment variables or a secrets manager.
    """
    with open(creds_file_path, "r") as f:
        # Assumes format "user:password"
        return f.read().strip().split(":")[1]

def create_spark_session(config: dict) -> ss:
    """Initializes and returns a SparkSession with optimized configurations."""
    return ss.builder.appName(config["app_name"]) \
        .config("spark.sql.warehouse.dir", config["warehouse_dir"]) \
        .config("spark.jars", config["postgres_jar_path"]) \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .getOrCreate()

def read_sales_data(spark: ss, config: dict, password: str) -> DataFrame:
    """Reads data from the sales table in PostgreSQL."""
    print(f"Loading data from table: {config['db_table']}")
    return spark.read.format("jdbc") \
        .option("url", config["db_url"]) \
        .option("user", config["db_user"]) \
        .option("password", password) \
        .option("driver", config["db_driver"]) \
        .option("dbtable", config["db_table"]) \
        .load()

def apply_window_functions(df: DataFrame) -> DataFrame:
    """Applies various window functions to the sales DataFrame."""
    print("Applying window functions...")
    # This window spec partitions by date and orders by product name.
    # The frame `rowsBetween` is crucial for cumulative calculations. It defines the window
    # for each row as "all rows from the start of the partition up to the current row".
    window_spec = Window.partitionBy("sale_date").orderBy("product_name") \
                        .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    # A simpler spec for ranking and lag/lead if a cumulative frame isn't needed.
    # For lag/lead, the default frame works correctly without `rowsBetween`.
    ranking_window_spec = Window.partitionBy("sale_date").orderBy("product_name")

    return df.withColumn("rank", F.rank().over(ranking_window_spec)) \
             .withColumn("dense_rank", F.dense_rank().over(ranking_window_spec)) \
             .withColumn("row_number", F.row_number().over(ranking_window_spec)) \
             .withColumn("lag_amount", F.lag("unit_price").over(ranking_window_spec)) \
             .withColumn("lead_amount", F.lead("unit_price").over(ranking_window_spec)) \
             .withColumn("cumulative_sum", F.sum("unit_price").over(window_spec)) \
             .withColumn("cumulative_max", F.max("unit_price").over(window_spec)) \
             .withColumn("cumulative_min", F.min("unit_price").over(window_spec)) \
             .withColumn("cumulative_avg", F.avg("unit_price").over(window_spec)) \
             .withColumn("cumulative_count", F.count("unit_price").over(window_spec))

def main():
    """Main execution function."""
    password = get_db_password(CONFIG["creds_file"])
    spark = create_spark_session(CONFIG)
    
    try:
        # 1. Load data
        sales_df = read_sales_data(spark, CONFIG, password)
        print("Initial data sample:")
        sales_df.show(5, truncate=False)

        # 2. Apply transformations
        window_df = apply_window_functions(sales_df)

        # 3. Show results
        print("\nData with window function results:")
        # .show() prints to the console directly, no need to wrap it in print()
        window_df.show(20, truncate=False)
        
        print("\nAnalysis complete.")
    finally:
        print("Stopping Spark session.")
        spark.stop()

if __name__ == "__main__":
    main()