import json
import requests as req
from pyspark.sql import SparkSession as ss
from pyspark.sql.types import StructType

class JSONDownloader:
    """Handles the network layer and context management for API calls."""
    def __init__(self, url):
        self.url = url

    def __enter__(self):
        self.res = req.get(self.url, stream=True)
        if self.res.status_code == 200:
            return self.res.json()
        return None

    def __exit__(self, exc_type, exc_val, exc_tb):
        if hasattr(self, 'res'):
            self.res.close()

class SparkSchemaEngineer:
    """Handles Spark-specific transformations, schema inference, and file I/O."""
    def __init__(self, spark_session):
        self.spark = spark_session

    def derive_schema(self, json_data):
        """Converts local python object to a Spark DataFrame to extract StructType."""
        json_string = json.dumps(json_data)
        rdd = self.spark.sparkContext.parallelize([json_string])
        df = self.spark.read.json(rdd)
        return df.schema, df

    def save_json_locally(self, json_data, file_path, indent=4):
        """Writes clean JSON to the local filesystem."""
        try:
            with open(file_path, "w") as f:
                json.dump(json_data, f, indent=indent)
            print(f"File successfully saved to: {file_path}")
        except Exception as e:
            print(f"Error saving file: {e}")

# --- Execution Block ---
if __name__ == "__main__":
    # Initialize Core Services
    spark = ss.builder.appName("JSONParsing_Refactored").getOrCreate()
    engineer = SparkSchemaEngineer(spark)
    
    API_URL = "https://jsonplaceholder.typicode.com/users"
    LOCAL_PATH = "/home/abmul/projects/pysparkp/data/users.json"

    with JSONDownloader(API_URL) as data:
        if data is None:
            print("Extraction failed. Check network or URL.")
        else:
            # 1. Derive Schema
            inferred_schema, temp_df = engineer.derive_schema(data)
            
            print("--- Derived StructType Schema ---")
            temp_df.printSchema()

            # 2. Persist Data
            engineer.save_json_locally(data, LOCAL_PATH)

            # Note: inferred_schema is now a native StructType object 
            # ready for use in any Spark transformation.