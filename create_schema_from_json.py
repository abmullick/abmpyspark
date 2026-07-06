from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

ss = SparkSession.builder.appName("Process JSON with Schema File").getOrCreate()

HOME_DIR = os.path.expanduser("~")
PROJECT_DIR = os.path.join(HOME_DIR, "projects/pysparkp")
JSON_FILE = os.path.join(PROJECT_DIR, "data/users_data.json")
JSON_SCHEMA_FILE = os.path.join(PROJECT_DIR, "metadata/users_schema.json")

json_raw = ss.read.format("text").load(JSON_FILE, wholetext=True)
#json_raw = ss.read.(JSON_FILE, wholetext=True)

json_raw_string = json_raw.collect()[0][0]

json_schema = ss.range(1).select(F.schema_of_json(json_raw_string)).collect()[0][0]

with open(JSON_SCHEMA_FILE, "w") as f:
    f.write(json_schema)
    
print(f"Inferred JSON Schema: {json_schema}")


