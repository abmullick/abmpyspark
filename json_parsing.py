import json
import os
import requests as req
import json
from pyspark.sql import SparkSession as ss
from pyspark.sql import functions as F
from user_schema import user_schema

spark = ss.builder.appName("JSONParsing").getOrCreate()

class JSONDownloader:
    def __init__(self, url):
        self.url = url

    def __enter__(self):
        self.res = req.get(self.url, stream=True)
        if self.res.status_code == 200:
                self.json_txt = self.res.json()
                return self.json_txt  
        else:
            return None    
    def __exit__(self, exc_type, exc_val, exc_tb):
        if hasattr(self, 'res'):
            self.res.close()

url = "https://jsonplaceholder.typicode.com/users"

with JSONDownloader(url) as json_data:
    if json_data is None:
        raise SystemExit("Failed to download JSON data")
    

# 2. CONVERT to string (This defines 'json_string')
    json_string = json.dumps(json_data)


# 2. Create an RDD from that string
    rdd = spark.sparkContext.parallelize([json_string])

# 3. Use the JSON reader. 
# It is designed to handle "corrupt" or inconsistent types by merging them
    temp_df = spark.read.json(rdd)

# 4. NOW you can get your StructType safely
    inferred_schema = temp_df.schema

    print("Schema successfully derived!")
    temp_df.printSchema()
    
    schema_json = temp_df.schema.json()

    with open("/home/abmul/projects/pysparkp/data/users_data.json", "w") as f:
        f.write(json_string)     # Save the original JSON data to a local file
    print("JSON data successfully saved to local file.")

    with open("/home/abmul/projects/pysparkp/metadata/users_schema.json", "w") as f:
        f.write(schema_json)    # Save the derived schema to a local file
    print("JSON data and schema successfully saved to local files.")



    


