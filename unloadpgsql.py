from logging import config
from pyspark.sql import SparkSession as ss
from pyspark.sql import functions as F
from common_env_parameter import CREDS_FILE

def get_db_password() -> str:
    with open(CREDS_FILE, "r") as f:
        pwd = f.read().strip().split(":")[1]
    return pwd

def unload_postgres_table(spark: ss, config: dict, num_partitions: int):
    """
    Unloads data from a PostgreSQL table into a PySpark DataFrame.

    This function supports two modes of operation:
    1. Parallel Unload: If `num_partitions` is greater than 1 and a valid 
       `partition_column` (which must be a numeric, date, or timestamp type) 
       is provided in the config, the function will read the data in parallel. 
       It dynamically determines the minimum and maximum values of the partition 
       column to create balanced partitions for the Spark read.
    2. Sequential Unload: If `num_partitions` is 1 or no `partition_column` is 
       specified, the function performs a standard, single-worker JDBC read.

    Args:
        spark (SparkSession): The active SparkSession instance.
        config (dict): A configuration dictionary containing database details.
            Expected keys:
            - 'db_url': The JDBC URL for the PostgreSQL database.
            - 'db_user': The username for the database connection.
            - 'db_table': The name of the table to unload.
            - 'db_driver': The JDBC driver class name (e.g., 'org.postgresql.Driver').
            - 'partition_column' (optional): The column to use for partitioning the read.
        num_partitions (int): The target number of partitions for the DataFrame. 
                              If > 1, a parallel read is attempted.

    Returns:
        DataFrame: A PySpark DataFrame containing the data from the specified table.

    Raises:
        ValueError: If a parallel read is attempted on an empty table, as partition
                    bounds cannot be determined.
    """
    
    db_password = get_db_password()

    # Initialize variable to keep it in scope
    df_unloaded = None

    # Check both conditions for parallel execution
    if (num_partitions > 1) and (config.get('partition_column') and config['partition_column'].strip() != ""):
        
        # Read data from PostgreSQL in parallel

        # 1. Dynamically fetch the absolute min and max bounds for the partition column
        min_max_query = f"""SELECT 
            MIN({config['partition_column']}) AS min_id, 
            MAX({config['partition_column']}) AS max_id 
        FROM {config['db_table']}"""

        min_max_df = (spark.read.format("jdbc")
                      .option("url", config['db_url'])
                      .option("query", min_max_query)
                      .option("user", config['db_user'])
                      .option("password", db_password)
                      .option("driver", config['db_driver'])
                      .load())

        # 2. Extract values from the single-row DataFrame
        bounds_row = min_max_df.select("min_id", "max_id").collect()[0]
        min_val = bounds_row["min_id"]
        max_val = bounds_row["max_id"]

        # 3. Defensive Check: Handle empty tables gracefully
        if min_val is None or max_val is None:
            raise ValueError(f"Table {config['db_table']} is empty. Cannot determine partition bounds.")

        # 4. Trigger Parallel Unload
        df_unloaded = (spark.read.format("jdbc")
                                 .option("url", config['db_url'])
                                 .option("dbtable", config['db_table'])
                                 .option("user", config['db_user'])
                                 .option("password", db_password)
                                 .option("driver", config['db_driver'])
                                 .option("partitionColumn", config['partition_column'])
                                 .option("lowerBound", min_val)  # Spark natively handles numeric/date objects here
                                 .option("upperBound", max_val)
                                 .option("numPartitions", num_partitions)
                                 .load())
    else:
        # Fallback: Sequential single-worker read
        df_unloaded = (spark.read.format("jdbc")
                                 .option("url", config['db_url'])
                                 .option("dbtable", config['db_table'])
                                 .option("user", config['db_user'])
                                 .option("password", db_password)
                                 .option("driver", config['db_driver'])
                                 .load())
        

    return df_unloaded
