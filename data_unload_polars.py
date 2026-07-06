import sqlalchemy as sa
import polars as pl
import urllib.parse as urlparse

outurl="/home/abmul/data/polars/sales.csv"

pwd_file="/home/abmul/projects/setup/creds"
with open(pwd_file, "rb") as f:
    raw_pwd=f.read().strip().split(b":")[1]    
    pwd=urlparse.quote_plus(raw_pwd) 
    sql = "SELECT * FROM sales"

print (pwd)

connection_string="postgresql://postgres:" + pwd + "@localhost:5432/postgres"
engine = sa.create_engine(connection_string)
df = pl.read_database(sql, engine)


df_transformed = df.lazy().with_columns([(pl.col("quantity")-1).alias("quantity"),
                                         (pl.col("unit_price")*1.01).alias("unit_price")]) \
                                        .filter(pl.col("customer_region") \
                                        .is_in(["West", "North"])) \
                                        .collect()  

df_transformed.write_csv(outurl)

print(df_transformed.head(100))

