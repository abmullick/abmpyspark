from pyspark.sql import SparkSession
from pyspark.sql.types import StructType
import json
import os

def infer_and_save_schema(spark: SparkSession, input_path: str, file_format: str):
    """
    Infers the schema of a data file and saves it in a 'schema' subdirectory.

    Args:
        spark (SparkSession): The active SparkSession.
        input_path (str): The path to the input data file.
        file_format (str): The type of the file ('csv' or 'json').
    """
    # 1. Determine the output path for the schema file
    input_dir = os.path.dirname(input_path)
    input_filename = os.path.basename(input_path)
    schema_filename = f"{os.path.splitext(input_filename)[0]}.json"
    schema_output_dir = os.path.join(input_dir, "schema")
    schema_output_path = os.path.join(schema_output_dir, schema_filename)

    print(f"Attempting to infer schema from: {input_path}...")
    print(f"Schema will be saved to: {schema_output_path}")

    # 2. Set reader options based on the provided file format
    reader = spark.read.option("inferSchema", "true")
    normalized_format = file_format.lower()

    if normalized_format == 'csv':
        reader = reader.option("header", "true")
        print("Detected CSV format.")
    elif normalized_format == 'json':
        reader = reader.option("multiLine", "true")
        print("Detected JSON format.")
    else:
        print(f"Error: Unsupported file format '{normalized_format}'. Only 'csv' and 'json' are supported.")
        return
    
    try:
        # 3. Read the data and get the schema
        df = reader.format(normalized_format).load(input_path)
        schema_json = df.schema.json()
        
        # 4. Save the schema to the specified file with nice formatting.
        os.makedirs(schema_output_dir, exist_ok=True)
        with open(schema_output_path, "w") as f:
            json.dump(json.loads(schema_json), f, indent=4)

        print(f"Schema successfully saved to: {schema_output_path}")

    except Exception as e:
        print(f"An error occurred during schema inference for {input_path}: {e}")

if __name__ == '__main__':
    spark = SparkSession.builder.appName("GenericSchemaInference").getOrCreate()

    # --- Example 1: Infer schema from a CSV file. Schema will be saved in /home/abmul/data/pyspark/schema/sales.json ---
    infer_and_save_schema(spark, "/home/abmul/data/pyspark/sales.csv", "csv")

    # --- Example 2: Infer schema from a JSON file. Schema will be saved in /home/abmul/projects/pysparkp/data/schema/users_data.json ---
    infer_and_save_schema(spark, "/home/abmul/projects/pysparkp/data/users_data.json", "json")

    spark.stop()
