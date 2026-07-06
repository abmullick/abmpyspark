from pyspark.sql import SparkSession
import os

ss = SparkSession.builder.appName("Generate JSON Schema").getOrCreate()

# Paths
HOME_DIR = os.path.expanduser("~")
PROJECT_DIR = os.path.join(HOME_DIR, "projects/pysparkp")
JSON_FILE = os.path.join(PROJECT_DIR, "data/users_data.json")
JSON_SCHEMA_FILE = os.path.join(PROJECT_DIR, "metadata/users_schema.json")

# 1. Infer the schema by reading the JSON file directly
# Spark will scan the data to determine types
df = ss.read.option("multiLine", "true").json(JSON_FILE)

# 2. Get the schema in the "JSON format" (verbose/enterprise style)
schema_json = df.schema.json()

# 3. Write to your metadata file
os.makedirs(os.path.dirname(JSON_SCHEMA_FILE), exist_ok=True)
with open(JSON_SCHEMA_FILE, "w") as f:
    f.write(schema_json)
    
print(f"Schema saved to: {JSON_SCHEMA_FILE}")