from pyspark.sql import SparkSession as ss
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
import os

# --- Configuration Block ---
HOME_DIR = os.path.expanduser("~")
PROJECT_ROOT = os.path.join(HOME_DIR, "projects")

CONFIG = {
    "app_name": "SalesUnloadPipeline",
    "postgres_jar_path": os.path.join(PROJECT_ROOT, "setup/jars/postgresql-42.7.2.jar"),
    "creds_file": os.path.join(PROJECT_ROOT, "setup/creds"),
    "db_url": "jdbc:postgresql://localhost:5432/postgres",
    "db_user": "postgres",
    "db_driver": "org.postgresql.Driver",
    "db_source_table": "sales",
    "db_category_table": "category",
    "db_target_table": "sales_category",
    "partition_column": "sale_id",
    "num_partitions": "4",
    "warehouse_dir": os.path.join(HOME_DIR, "data/spark-warehouse"),
    "event_log_dir": os.path.join(HOME_DIR, "data/spark-events"),
    "csv_output_path": os.path.join(HOME_DIR, "data/pyspark/sales.csv")
}


def create_spark_session(config: dict) -> ss:
    """Initializes and returns a SparkSession with optimized configurations."""
    return ss.builder \
        .appName(config["app_name"]) \
        .config("spark.jars", config["postgres_jar_path"]) \
        .config("spark.sql.warehouse.dir", config["warehouse_dir"]) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.eventLog.enabled", "true") \
        .config("spark.eventLog.dir", config["event_log_dir"]) \
        .config("spark.ui.enabled", "true") \
        .getOrCreate()

def get_db_password(creds_file_path: str) -> str:
    """Reads database password from a credentials file."""
    with open(creds_file_path, "rb") as f:
        return f.read().strip().split(b":")[1].decode('utf-8')

def get_jdbc_bounds(spark: ss, config: dict, password: str) -> tuple:
    """Fetches the min and max IDs from the source table for partitioning."""
    bounds_query = f"(select min({config['partition_column']}) as min_id, max({config['partition_column']}) as max_id from {config['db_source_table']}) as bounds"
    bounds_df = spark.read.format("jdbc") \
        .option("url", config["db_url"]) \
        .option("dbtable", bounds_query) \
        .option("user", config["db_user"]) \
        .option("password", password) \
        .option("driver", config["db_driver"]) \
        .load()
    row = bounds_df.collect()[0]
    print(f"Source table bounds: min_id={row['min_id']}, max_id={row['max_id']}")
    return row["min_id"], row["max_id"]

def read_sales_data(spark: ss, config: dict, password: str, lower_bound: int, upper_bound: int):
    """Reads the main sales table from PostgreSQL in parallel."""
    return spark.read.format("jdbc") \
        .option("url", config["db_url"]) \
        .option("dbtable", config["db_source_table"]) \
        .option("user", config["db_user"]) \
        .option("password", password) \
        .option("driver", config["db_driver"]) \
        .option("partitionColumn", config["partition_column"]) \
        .option("lowerBound", lower_bound) \
        .option("upperBound", upper_bound) \
        .option("numPartitions", config["num_partitions"]) \
        .load()

def transform_sales_data(df: DataFrame) -> DataFrame:
    """Applies business logic transformations to the sales data."""
    return df.withColumn("quantity",
                         F.when(F.col("quantity") > 0, F.col("quantity") - 1)
                          .otherwise(F.col("quantity"))) \
             .withColumn("unit_price",
                         F.when(F.col("customer_region") == "West", F.col("unit_price") * 1.01)
                          .otherwise(F.col("unit_price"))) \
             .filter(F.col("customer_region").isin(["West", "North"]))

def join_with_category_data(spark: ss, df: DataFrame, config: dict, password: str) -> DataFrame:
    """Joins the transformed sales data with the category dimension table."""
    category_df = spark.read.format("jdbc") \
        .option("url", config["db_url"]) \
        .option("dbtable", config["db_category_table"]) \
        .option("user", config["db_user"]) \
        .option("password", password) \
        .option("driver", config["db_driver"]) \
        .load()

    # Repartition before join can be beneficial. Here we repartition by the join key.
    repartitioned_df = df.repartition(int(config["num_partitions"]), "category")

    return repartitioned_df.join(F.broadcast(category_df), repartitioned_df.category == category_df.category_name, "left") \
        .select(repartitioned_df["*"], category_df["description"])

def ensure_target_table_exists(spark: ss, config: dict, password: str):
    """Executes a DDL statement to create the target table if it doesn't exist."""
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {config['db_target_table']} (
        sale_id INTEGER, sale_date DATE, product_name TEXT, category TEXT,
        quantity INTEGER, unit_price DOUBLE PRECISION, total_amount NUMERIC(12,2),
        customer_region TEXT, description TEXT
    )"""
    # A simple way to execute DDL without a full connection class
    # For complex scenarios, a dedicated connection manager is better.
    try:
        jvm_conn = spark._sc._jvm.java.sql.DriverManager.getConnection(config["db_url"], config["db_user"], password)
        stmt = jvm_conn.createStatement()
        stmt.execute(create_table_sql)
        stmt.close()
        jvm_conn.close()
        print(f"Table '{config['db_target_table']}' is ready.")
    except Exception as e:
        print(f"An error occurred during DDL execution: {e}")
        raise

def write_data(df: DataFrame, config: dict, password: str):
    """Writes the final DataFrame to both PostgreSQL and a CSV file."""
    print(f"Writing data to PostgreSQL table: {config['db_target_table']}")
    df.write.format("jdbc") \
        .option("url", config["db_url"]) \
        .option("dbtable", config["db_target_table"]) \
        .option("user", config["db_user"]) \
        .option("password", password) \
        .option("driver", config["db_driver"]) \
        .mode("overwrite") \
        .save()

    print(f"Writing data to CSV at: {config['csv_output_path']}")
    df.write.mode("overwrite") \
        .option("header", "true") \
        .csv(config["csv_output_path"])

def main():
    """Main execution function to run the ETL pipeline."""
    spark = create_spark_session(CONFIG)
    password = get_db_password(CONFIG["creds_file"])

    try:
        # 1. Extract
        lower_bound, upper_bound = get_jdbc_bounds(spark, CONFIG, password)
        sales_df = read_sales_data(spark, CONFIG, password, lower_bound, upper_bound)

        # 2. Transform
        transformed_df = transform_sales_data(sales_df)
        final_df = join_with_category_data(spark, transformed_df, CONFIG, password)

        # 3. Load
        ensure_target_table_exists(spark, CONFIG, password)
        write_data(final_df, CONFIG, password)

        # Verification and Debugging
        print("\n--- Final Data Sample ---")
        final_df.show(5, truncate=False)
        print("\n--- Final Schema ---")
        final_df.printSchema()
        print("\n--- Physical Plan ---")
        final_df.explain(True)

        print("\nPipeline execution complete.")
        print(f"Spark UI available at: {spark.sparkContext.uiWebUrl}")
        
    finally:
        # Keep the session alive for UI inspection if needed, then stop.
        # input("Press Enter to stop the Spark session...")
        print("Stopping Spark session.")
        spark.stop()

if __name__ == "__main__":
    main()