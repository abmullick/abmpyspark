import json
import os
from pyspark.sql.types import ArrayType, StructType
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ss = SparkSession.builder.appName("Read JSON Using Schema").getOrCreate()

# Paths
HOME_DIR = os.path.expanduser("~")
PROJECT_DIR = os.path.join(HOME_DIR, "projects/pysparkp")
JSON_FILE = os.path.join(PROJECT_DIR, "data/users_data.json")
JSON_SCHEMA_FILE = os.path.join(PROJECT_DIR, "metadata/users_schema.json")

# Read the file you just created
with open(JSON_SCHEMA_FILE, "r") as f:
    schema_dict = json.load(f)

# Reconstruct the object
base_schema = StructType.fromJson(schema_dict)

# 3. IMPORTANT: Wrap the StructType in an ArrayType!
# This tells Spark to expect a list of objects: [...]
array_schema = ArrayType(base_schema)

# 4. Read the whole JSON file as a single text string
df_raw = ss.read.format("text").load(JSON_FILE, wholetext=True)

# 5. Parse the string into an Array column using from_json
df_parsed = df_raw.select(F.from_json(F.col("value"), array_schema).alias("json_array"))

# 6. EXPLODE the array! 
# This turns the single row containing a list into multiple individual rows
df_exploded = df_parsed.select(F.explode(F.col("json_array")).alias("user_data"))

# 7. Expand the 'user_data' struct into top-level columns
df_final = df_exploded.select("user_data.*")

df_final.printSchema()
df_final.show(truncate=False)
