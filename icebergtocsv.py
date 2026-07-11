from sparksession import create_spark_session
from readiceberg import read_from_iceberg
from common_env_parameter import *

CONFIG = {
    "app_name": "SalesProductCategoryDownload",
    "iceberg_jar_path": ICEBERG_JAR_PATH,
    "creds_file": CREDS_FILE,
    "iceberg_catalog": DEFAULT_ICEBERG_CATALOG,
    "iceberg_schema": DEFAULT_ICEBERG_SCHEMA
}

spark = create_spark_session(CONFIG)

def download_sales_product_category_tables():

  

    # Read tables from Iceberg
    sales_df = read_from_iceberg(spark, CONFIG, "sales")
    product_df = read_from_iceberg(spark, CONFIG, "product")
    category_df = read_from_iceberg(spark, CONFIG, "category")

    return sales_df, product_df, category_df

def main():
    sales_df, product_df, category_df = download_sales_product_category_tables()

    sales_df.write.format("csv") \
        .option("header", "true") \
        .mode("overwrite") \
        .save(os.path.join(USER_DATA_DIR, "csv/sales"))
    
    product_df.write.format("csv") \
        .option("header", "true") \
        .mode("overwrite") \
        .save(os.path.join(USER_DATA_DIR, "csv/product"))
    
    category_df.write.format("csv") \
        .option("header", "true") \
        .mode("overwrite") \
        .save(os.path.join(USER_DATA_DIR, "csv/category"))
    
if __name__ == "__main__":
    main()      
    
    # Stop the Spark session when the script is done
    spark.stop()
    print("Spark session stopped.")