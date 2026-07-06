import requests as req
import string
import random   
from pyspark.sql.functions import udf

from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from pyspark.sql import functions as F
from pyspark.sql import SparkSession as ss

ssession = ss.builder.appName("Small Test").getOrCreate()

data_schema = StructType([
    StructField("seq", IntegerType(), True),
    StructField("name", StringType(), True),    
    StructField("email", StringType(), True),
    StructField("username", StringType(), True),
    StructField("val", StringType(), True),
    StructField("cid", IntegerType(), True)
])

# Define the UDF to generate random alphanumeric strings
def generate_alpha_string(length=10):
    letters = string.ascii_letters.lower() # Includes both lower case
    return ''.join(random.choice(letters) for _ in range(length))

# Register the UDF
alpha_udf = udf(generate_alpha_string, StringType())


def create_data():

    df = (ssession.range(1000).withColumn("seq", F.col("id") + 1) 
                              .withColumn("name", F.uuid())
                              .withColumn("email", F.concat(alpha_udf(), F.lit("@google.com")))
                              .withColumn("username", alpha_udf())
                              .withColumn("val", F.rand()*10000)
                              .withColumn("cid", (F.rand()*900000 + 100000).cast(IntegerType())))
    
    return df

if __name__ == "__main__":
    df = create_data()
    df.show(10) 
    df.printSchema()    
    df.summary().show()
    df.describe().show()


