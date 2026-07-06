from pyspark import pipelines as dp
from pyspark.sql import SparkSession as ss
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import os       


from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark import pipelines as dp


catalog = spark.conf.get("CATALOG")
silver_schema = spark.conf.get("SILVER_SCHEMA")


@dp.temporary_view()
def gdp_base():
  return spark.read.table("gdp")

# Create a materialized view to calculate total GDP by year
@dp.table(name = f"{catalog}.{silver_schema}.gdp_by_year")
def load_gdp_by_year():
  return (
    spark.read.table("gdp_base")
    .groupBy(F.col("Year")).agg(F.sum(F.col("Value")).alias("Total_GDP"))
  )

# Create a materialized view to calculate average GDP by country and rank them
@dp.table(name = f"{catalog}.{silver_schema}.gdp_by_country")
def load_gdp_by_country():
  window_spec = Window.orderBy(F.col("Average_GDP").desc())
  return (
    spark.read.table("gdp_base")
    .groupBy(F.col("Country_Code")).agg(F.avg(F.col("Value")).alias("Average_GDP"), F.first(F.col("Country_Name")).alias("Country_Name"))
    .withColumn("rank", F.dense_rank().over(window_spec))
  )
