from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

ss = SparkSession.builder.appName("Process JSON with Schema File").getOrCreate()

HOME_DIR = os.path.expanduser("~")
PROJECT_DIR = os.path.join(HOME_DIR, "projects/pysparkp")
JSON_FILE = os.path.join(PROJECT_DIR, "data/users_data.json")
JSON_SCHEMA_FILE = os.path.join(PROJECT_DIR, "metadata/users_schema.json")

# The most efficient way to infer a schema from a multi-line JSON file
# is to use the built-in JSON reader with the 'multiLine' option.
# This avoids reading the entire file into a single string in memory.
print(f"Inferring schema from {JSON_FILE}...")
df = ss.read.option("multiLine", "true").json(JSON_FILE)

# Get the schema from the DataFrame in JSON format
schema_as_json_string = df.schema.json()

os.makedirs(os.path.dirname(JSON_SCHEMA_FILE), exist_ok=True)
with open(JSON_SCHEMA_FILE, "w") as f:
    f.write(schema_as_json_string)
    
print(f"Schema successfully saved to: {JSON_SCHEMA_FILE}")
df.printSchema()
