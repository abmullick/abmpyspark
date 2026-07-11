import os


# --- Core Paths ---
HOME_DIR = os.path.expanduser("~")
USER_MOUNT_DIR = "/mnt/c/Users/"
CURRENT_USER = os.path.basename(os.path.normpath(HOME_DIR))
CURRENT_USER_MOUNT_DIR = os.path.join(USER_MOUNT_DIR, CURRENT_USER)
USER_DATA_DIR = os.path.join(CURRENT_USER_MOUNT_DIR, "data")
PROJECT_ROOT = os.path.join(HOME_DIR, "projects")
JARS_DIR = os.path.join(PROJECT_ROOT, "setup/jars")
CREDS_FILE = os.path.join(PROJECT_ROOT, "setup/creds")

# --- Spark & Data Directories ---
SPARK_WAREHOUSE_DIR = os.path.join(HOME_DIR, "data/spark-warehouse")
SPARK_EVENT_LOG_DIR = os.path.join(HOME_DIR, "data/spark-events")

# --- JARs ---
POSTGRES_JAR_PATH = os.path.join(JARS_DIR, "postgresql-42.7.2.jar")
ICEBERG_JAR_PATH = os.path.join(JARS_DIR, "iceberg-spark-runtime-4.1_2.13-1.11.0.jar")

# --- Database Connection ---
DB_URL = "jdbc:postgresql://localhost:5432/postgres"
DB_USER = "postgres"
DB_DRIVER = "org.postgresql.Driver"

# --- Iceberg Catalogs ---
# These are the available catalogs for the query tool and other processes
AVAILABLE_CATALOGS = ["common_catalog", "oracle_ledger"]

# --- Default Iceberg Configuration ---
# Default catalog and schema for write operations
DEFAULT_ICEBERG_CATALOG = "common_catalog"
DEFAULT_ICEBERG_SCHEMA = "default"