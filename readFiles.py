from pyspark.sql import SparkSession
from pyspark.sql.types import StructType
from pyspark.sql import DataFrame
from typing import Optional
import json


def read_file(spark: SparkSession, input_path: str, schema_path: str, file_format: str) -> Optional[DataFrame]:
    """
    Reads a data file using a predefined schema and returns a DataFrame.

    Args:
        spark (SparkSession): The active SparkSession.
        input_path (str): The path to the input data file.
        schema_path (str): The path to the JSON file containing the schema.
        file_format (str): The type of the file ('csv' or 'json').

    Returns:
        Optional[DataFrame]: The DataFrame containing the data from the file,
                             or None if an error occurs.
    """
    try:
        # 1. Load schema from the JSON file
        print(f"Loading schema from: {schema_path}")
        with open(schema_path, "r") as f:
            schema_dict = json.load(f)
        schema = StructType.fromJson(schema_dict)

        # 2. Read data using the loaded schema
        normalized_format = file_format.lower()
        if normalized_format == 'csv':
            print(f"Reading CSV file from: {input_path}")
            df = spark.read.schema(schema).option("header", "true").csv(input_path)
        elif normalized_format == 'json':
            print(f"Reading JSON file from: {input_path}")
            # For JSON, if it's an array of objects, multiLine is needed.
            df = spark.read.schema(schema).option("multiLine", "true").json(input_path)
        else:
            raise ValueError(f"Unsupported file format '{normalized_format}'. Only 'csv' and 'json' are supported.")

        print(f"Successfully read data from: {input_path}")
        return df

    except Exception as e:
        print(f"An error occurred while reading the file {input_path}: {e}")
        return None
