import json
import requests as req
from pyspark.sql import SparkSession as ss
import os

class JSONDownloader:
    def __init__(self, url):
        self.url = url

    def __enter__(self):
        self.res = req.get(self.url)
        if self.res.status_code == 200:
            self.json_txt = self.res.json()
            return self.json_txt  
        else:
            return None    
    def __exit__(self, exc_type, exc_val, exc_tb):
        if hasattr(self, 'res'):
            self.res.close()

def download_and_process_json(spark, url, data_path, schema_path):
    """
    Downloads JSON from a URL, infers its schema using Spark, and saves both.

    :param spark: The active SparkSession.
    :param url: The URL to download JSON data from.
    :param data_path: The local path to save the JSON data.
    :param schema_path: The local path to save the inferred schema.
    """
    print(f"Downloading data from {url}...")
    with JSONDownloader(url) as json_data:
        if json_data is None:
            print("Failed to download JSON data. Exiting.")
            return

    # 1. Convert downloaded data to a JSON string
    json_string = json.dumps(json_data)

    # 2. Create an RDD and then a DataFrame to infer the schema
    rdd = spark.sparkContext.parallelize([json_string])
    temp_df = spark.read.json(rdd)

    print("\nSchema successfully derived!")
    temp_df.printSchema()

    # 3. Save the data and the schema to the specified paths
    schema_json = temp_df.schema.json()

    with open(data_path, "w") as f:
        f.write(json_string)
    print(f"\nJSON data successfully saved to: {data_path}")

    with open(schema_path, "w") as f:
        f.write(schema_json)
    print(f"JSON schema successfully saved to: {schema_path}")

if __name__ == "__main__":
    # --- Configuration Block ---
    API_URL = "https://jsonplaceholder.typicode.com/users"
    PROJECT_ROOT = os.path.join(os.path.expanduser("~"), "projects/pysparkp")
    DATA_OUTPUT_PATH = os.path.join(PROJECT_ROOT, "data/users_data.json")
    SCHEMA_OUTPUT_PATH = os.path.join(PROJECT_ROOT, "metadata/users_schema.json")

    # --- Spark Initialization & Execution ---
    spark = ss.builder.appName("JSONDownloader").getOrCreate()
    try:
        download_and_process_json(spark, API_URL, DATA_OUTPUT_PATH, SCHEMA_OUTPUT_PATH)
    finally:
        print("\nStopping Spark session.")
        spark.stop()
