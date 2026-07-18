# Author: Abhisek Basu Mullick
from pyspark.sql import SparkSession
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

    normalized_format = file_format.lower()
    
    try:
        # 2. Read the data and get the schema in a single step
        if normalized_format == 'csv':
            print("Detected CSV format.")
            df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)
        elif normalized_format == 'json':
            print("Detected JSON format.")
            df = spark.read.option("multiLine", "true").option("inferSchema", "true").json(input_path)
        else:
            print(f"Error: Unsupported file format '{normalized_format}'. Only 'csv' and 'json' are supported.")
            return

        # Get the schema as a JSON string from the DataFrame
        schema_json_string = df.schema.json()
        # Parse the string into a Python dictionary to prepare for pretty-printing
        schema_dict = json.loads(schema_json_string)
        
        # 3. Save the schema to the specified file with nice formatting.
        os.makedirs(schema_output_dir, exist_ok=True)
        with open(schema_output_path, "w") as f:
            json.dump(schema_dict, f, indent=4)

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
