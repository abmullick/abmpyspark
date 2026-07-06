import polars as pl
import sqlalchemy as sa
import urllib.parse as urlparse
import os

# --- 1. Configuration ---
# Define where the output file will be saved.
HOME_DIR = os.path.expanduser("~")
OUTPUT_CSV_PATH = os.path.join(HOME_DIR, "data/sales_unload.csv")

# Define the path to your database credentials file.
CREDS_FILE_PATH = os.path.join(HOME_DIR, "projects/setup/creds")

# Define the SQL query to select all data from the 'sales' table.
SQL_QUERY = "SELECT * FROM sales"

# --- 2. Get Database Password ---
# It's good practice to read credentials from a secure file, not hardcode them.
try:
    with open(CREDS_FILE_PATH, "rb") as f:
        # Assumes the file format is "user:password"
        raw_pwd = f.read().strip().split(b":")[1]
        # URL-encode the password to handle special characters
        password = urlparse.quote_plus(raw_pwd)
except FileNotFoundError:
    print(f"Error: Credentials file not found at {CREDS_FILE_PATH}")
    exit(1)
except IndexError:
    print(f"Error: Credentials file at {CREDS_FILE_PATH} is not in the expected 'user:password' format.")
    exit(1)

# --- 3. Connect and Read from PostgreSQL ---
# Construct the full connection string for SQLAlchemy.
connection_string = f"postgresql://postgres:{password}@localhost:5432/postgres"

print(f"Connecting to PostgreSQL and executing query...")
try:
    # Use Polars' `read_database` which is highly efficient.
    sales_df = pl.read_database(query=SQL_QUERY, connection=connection_string)
    print(f"Successfully read {len(sales_df)} rows from the 'sales' table.")

except Exception as e:
    print(f"An error occurred while reading from the database: {e}")
    exit(1)

# --- 4. Write to CSV File ---
# Ensure the output directory exists before writing.
os.makedirs(os.path.dirname(OUTPUT_CSV_PATH), exist_ok=True)

print(f"Writing data to CSV file: {OUTPUT_CSV_PATH}")
sales_df.write_csv(OUTPUT_CSV_PATH)
print("Unload complete!")