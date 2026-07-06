from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os
import json


ss = SparkSession.builder.appName("Process JSON with Schema File").getOrCreate()

HOME_DIR = os.path.expanduser("~")
PROJECT_DIR = os.path.join(HOME_DIR, "projects/pysparkp")
JSON_FILE = os.path.join(PROJECT_DIR, "data/users_data.json")
JSON_SCHEMA_FILE = os.path.join(PROJECT_DIR, "metadata/users_schema.json")

#df_raw_json = ss.read.text(JSON_FILE, wholetext=True)
df_raw_json = ss.read.format("text").load(JSON_FILE, wholetext=True)

with open(JSON_SCHEMA_FILE, "r") as f:
    json_schema = f.read()

df_parsed_json = df_raw_json.select(F.from_json(F.col("value"), json_schema).alias("json_data")) 

#df_final = df_parsed_json.select("json_data.*")
df_exploded = df_parsed_json.select(F.explode("json_data").alias("json_data_exploded"))

df_final = (df_exploded.select(F.col("json_data_exploded.id").alias("id"),
                                F.col("json_data_exploded.name").alias("name"),
                                F.col("json_data_exploded.email").alias("email"),
                                F.col("json_data_exploded.username").alias("username"),
                                F.col("json_data_exploded.address.street").alias("street"),
                                F.col("json_data_exploded.address.city").alias("city"),
                                F.col("json_data_exploded.address.suite").alias("suite"),
                                F.col("json_data_exploded.address.zipcode").alias("zip"),
                                F.col("json_data_exploded.address.geo.lat").alias("lat"),
                                F.col("json_data_exploded.address.geo.lng").alias("lng"),
                                F.col("json_data_exploded.phone").alias("phone"),
                                F.col("json_data_exploded.website").alias("website"),
                                F.col("json_data_exploded.company.name").alias("company_name"),
                                F.col("json_data_exploded.company.catchPhrase").alias("company_catchPhrase"),
                                F.col("json_data_exploded.company.bs").alias("company_bs")))




print("Parsed JSON Data:")
df_final.show(truncate=False)       

with open(JSON_FILE, "r") as f:
    raw_json = f.read()
    dump = json.dumps(json.loads(raw_json), indent=4)
    print(f"Raw JSON String:\n{dump}")

