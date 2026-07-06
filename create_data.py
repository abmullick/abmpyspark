import polars as pl
import numpy as np
from datetime import datetime, timedelta
import sqlalchemy as sa
import urllib.parse as urlparse


# 1. Setup Connection (Using the correct 'postgresql' prefix)
# Replace 'your_password' with the password you set in WSL

pwd_file="/home/abmul/projects/setup/creds"
with open(pwd_file, "rb") as f:
    raw_pwd=f.read().strip().split(b":")[1]    
    pwd=urlparse.quote_plus(raw_pwd) 


connection_string = "postgresql://postgres:" + pwd + "@localhost:5432/postgres"
engine = sa.create_engine(connection_string)

def generate_data(n=50000):
    print(f"Generating {n} records...")
    
    # Pre-defined lists for randomization
    products = ['Laptop', 'Monitor', 'Desk Chair', 'Keyboard', 'Mouse', 'USB Hub', 'Webcam', 'Headphones']
    categories = ['Electronics', 'Furniture', 'Accessories', 'Electronics', 'Accessories', 'Accessories', 'Electronics', 'Electronics']
    regions = ['North', 'South', 'East', 'West', 'Central']
    
    # Map products to categories to keep data realistic
    prod_cat_map = dict(zip(products, categories))

    # Use NumPy for fast random generation
    data = {
        "product_name": np.random.choice(products, n),
        "quantity": np.random.randint(1, 11, n),
        "unit_price": np.round(np.random.uniform(500, 50000, n), 2),
        "customer_region": np.random.choice(regions, n),
        "sale_date": [datetime.now().date() - timedelta(days=np.random.randint(0, 365)) for _ in range(n)]
    }

    # Create Polars DataFrame
    df = pl.DataFrame(data)

    # 2. Perform calculations in Python (Data Engineering best practice)
    # Map categories based on product_name
    df = df.with_columns([
        pl.col("product_name").replace(prod_cat_map).alias("category"),
        (pl.col("quantity") * pl.col("unit_price")).alias("total_amount")
    ])

    return df

def load_to_postgres(df, table_name="sales"):
    print(f"Loading data into {table_name}...")
    try:
        # We use 'append' because sale_id is SERIAL (Postgres will handle it)
        # Polars write_database uses SQLAlchemy under the hood
        df.write_database(
            table_name=table_name,
            connection=engine,
            if_table_exists="append",
            engine="sqlalchemy"
        )
        print("Success! Data loaded.")
    except Exception as e:
        print(f"Error occurred: {e}")

if __name__ == "__main__":
    sales_df = generate_data(10000)
    load_to_postgres(sales_df)