# Custom function to create session with PorstgreSQL and Iceberg jars
from sparksession import create_spark_session 
# Custom function to unload data from PostgreSQL in paralle mode using a partition column
from unloadpgsql import unload_postgres_table
# Custom function to write data to Iceberg format
from loadiceberg import write_to_iceberg
from pyspark.sql import functions as F
from common_env_parameter import (
    POSTGRES_JAR_PATH, ICEBERG_JAR_PATH, CREDS_FILE, DB_URL, DB_USER, DB_DRIVER,
    DEFAULT_ICEBERG_CATALOG, DEFAULT_ICEBERG_SCHEMA
)

CONFIG = {
    "app_name": "IcebergPipeline",
    "postgres_jar_path": POSTGRES_JAR_PATH,
    "iceberg_jar_path": ICEBERG_JAR_PATH,
    "creds_file": CREDS_FILE,
    "db_url": DB_URL,
    "db_user": DB_USER,
    "db_table": "sales",
    "db_driver": DB_DRIVER,
    "partition_column": "sale_id",
    "iceberg_catalog": DEFAULT_ICEBERG_CATALOG,
    "iceberg_schema": DEFAULT_ICEBERG_SCHEMA
}

CONFIG_PRODUCT = {
    **CONFIG, # Inherit base config
    "db_table": "product",
    "partition_column": "product_id",
}

CONFIG_CATEGORY = {
    **CONFIG, # Inherit base config
    "db_table": "category",
    "partition_column": "",
}   

def main():
    # Create Spark session
    # Pass all catalogs to the session so it's aware of them
    spark_session_config = {
        "postgres_jar_path": POSTGRES_JAR_PATH,
        "iceberg_jar_path": ICEBERG_JAR_PATH,
        "iceberg_catalog": [DEFAULT_ICEBERG_CATALOG, "oracle_ledger"] # Example of including all
    }
    spark = create_spark_session(spark_session_config)

    # Unload data from PostgreSQL
    num_partitions = 4  # Adjust based on your data size and cluster resources

    # download Sales table from PostgreSQL and write to Iceberg
    df = unload_postgres_table(spark, CONFIG, num_partitions)

    # Write to Iceberg
    write_to_iceberg(spark, df, CONFIG)

    # download Product table from PostgreSQL and write to Iceberg
    df_prd = unload_postgres_table(spark, CONFIG_PRODUCT, 0)

    # Write to Iceberg
    write_to_iceberg(spark, df_prd, CONFIG_PRODUCT)

    # download Category table from PostgreSQL and write to Iceberg

    df_cat = unload_postgres_table(spark, CONFIG_CATEGORY, 0)

    # Write to Iceberg

    write_to_iceberg(spark, df_cat, CONFIG_CATEGORY)



    # 1. Verify the table exists within your common_catalog framework
    spark.sql(f"SHOW TABLES IN {CONFIG['iceberg_catalog']}.{CONFIG['iceberg_schema']}").show()

    # 2. Read the data into a DataFrame
    df = spark.read.format("iceberg").load(f"{CONFIG['iceberg_catalog']}.{CONFIG['iceberg_schema']}.{CONFIG['db_table']}")

    # 3. Print out a quick row count and preview your dataset
    print(f"Total rows successfully loaded into Iceberg: {df.count()}")
    df.show(5)

    # Stop Spark session
    spark.stop()    

if __name__ == "__main__":
    main()
