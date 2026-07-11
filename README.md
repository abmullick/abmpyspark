# PySpark Exploration Project

This project is a comprehensive, hands-on exploration of PySpark's features and capabilities. It serves as a practical guide and a collection of examples for building robust data pipelines, interacting with various data sources, and leveraging different data processing techniques.

The core philosophy is to demonstrate real-world use cases, from data ingestion and transformation to storage in modern data lakehouse formats like Apache Iceberg.

## 🌟 Core Features

This project is designed to explore and demonstrate:

-   **Diverse Data Source Integration**:
    -   **Databases**: Parallel data unloading from PostgreSQL.
    -   **Data Lakehouse**: Reading from and writing to Apache Iceberg tables.
    -   **File Formats**: Handling `JSON` and `CSV` files for both input and output.
    -   **APIs**: Fetching data from REST APIs.

-   **Advanced PySpark Techniques**:
    -   **Performance Tuning**: Utilizing Adaptive Query Execution (AQE), dynamic partition pruning, and parallel JDBC reads.
    -   **Complex Transformations**: In-depth examples of Window Functions for analytics.
    -   **Schema Management**: Utilities to infer, save, and apply explicit schemas for `JSON` and `CSV` files, enhancing job reliability and performance.

-   **Modern Data Engineering Practices**:
    -   **Modular Code**: Reusable functions for creating Spark sessions (`sparksession.py`) and handling data I/O (`unloadpgsql.py`, `loadiceberg.py`).
    -   **Configuration as Code**: Centralized environment parameters in `common_env_parameter.py` for easy management.
    -   **Interactive Tooling**: A Flask-based web UI (`IcebergQuery.py`) for interactively querying Iceberg tables directly from a browser.

-   **Comparative Analysis**:
    -   Includes scripts that perform similar tasks using both **PySpark** and **Polars** (`data_unload_pyspark.py` vs. `data_unload_polars.py`), offering a practical comparison of different processing engines.

## 📂 Project Structure

```
pysparkp/
├── data/                     # Sample data files
├── metadata/                 # Stores inferred schemas
├── setup/
│   ├── creds                 # Database credentials file
│   └── jars/                 # JDBC and Iceberg JARs
├── common_env_parameter.py   # Central configuration for paths, JARs, etc.
├── sparksession.py           # Reusable SparkSession builder
├── create_data.py            # Script to generate and load sample data into PostgreSQL
├── postgres_to_iceberg.py    # Main ETL pipeline: PostgreSQL -> Iceberg
├── icebergtocsv.py           # ETL pipeline: Iceberg -> CSV
├── IcebergQuery.py           # Flask Web UI for querying Iceberg
├── schema_utils.py           # Utility to infer and save schemas from files
├── window_fn_analysis.py     # Demonstrates advanced window functions
├── unloadpgsql.py            # Module for parallel data unloading from PostgreSQL
├── loadiceberg.py            # Module for writing data to Iceberg
└── ...                       # Other utility and exploration scripts
```

## 🚀 Getting Started

Follow these steps to set up and run the project on your local machine.

### Prerequisites

-   Python 3.8+
-   Java 8 or 11
-   A running PostgreSQL instance
-   A tool like `git` to clone the repository

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd pysparkp
```

### 2. Install Dependencies

It is recommended to use a virtual environment.

```bash
python -m venv venv
source venv/bin/activate
pip install pyspark polars sqlalchemy psycopg2-binary flask requests
```

### 3. Configure the Environment

1.  **Place JARs**: Download the PostgreSQL JDBC driver and the Iceberg Spark Runtime JAR. Place them in the `setup/jars/` directory. The `common_env_parameter.py` file is already configured to look for them there.

2.  **Set Credentials**: Edit the `setup/creds` file with your PostgreSQL password in the format `user:password`. For example:
    ```
    PWD1:your_secret_password
    ```

3.  **Review Paths**: The paths in `common_env_parameter.py` are generated based on your home directory (`~`). Verify they are correct for your system.

### 4. Generate and Load Sample Data

Run the `create_data.py` script to populate your PostgreSQL database with sample `sales`, `product`, and `category` tables.

```bash
python create_data.py
```

### 5. Run the Main ETL Pipeline

Execute the `postgres_to_iceberg.py` script to transfer data from PostgreSQL into your local Iceberg warehouse.

```bash
python postgres_to_iceberg.py
```

This will create Iceberg tables in the location specified by `SPARK_WAREHOUSE_DIR` (default: `~/data/spark-warehouse`).

### 6. Explore with the Interactive Web UI

Launch the Flask-based query tool to explore your new Iceberg tables.

```bash
python IcebergQuery.py
```

Open your web browser and navigate to `http://127.0.0.1:5001`. You can now run SQL queries against your Iceberg catalog directly from the UI.

## 🛠️ Other Scripts to Explore

-   **`icebergtocsv.py`**: Exports the data from Iceberg tables back to CSV files.
-   **`schema_utils.py`**: Run this script to infer the schema of a sample CSV or JSON file and save it to a file.
-   **`window_fn_analysis.py`**: Executes a Spark job that demonstrates various window functions on the sales data.

---

This project is a living document and will be updated with more examples and features over time. Contributions and suggestions are welcome!