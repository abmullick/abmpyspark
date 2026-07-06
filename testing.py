import os
import csv

from pyspark.sql import SparkSession as ss
import requests as req
import json

if __name__ == "__main__":
    # --- Configuration Block ---
    HOME_DIR = os.path.expanduser("~")
    PROJECT_ROOT = os.path.join(HOME_DIR, "projects/pysparkp")
    DATA_DIR = os.path.join(PROJECT_ROOT, "data")
    WAREHOUSE_DIR = os.path.join(HOME_DIR, "data/spark-warehouse")
    
    WINDOWS_DATA_DIR = "/mnt/c/Users/abmul/data"
    EMPLOYEES_CSV_PATH = os.path.join(WINDOWS_DATA_DIR, "employees.csv")
    
    JSON_API_URL = "https://jsonplaceholder.typicode.com/users"
    CSV_API_URL = "https://people.sc.fsu.edu/~jburkardt/data/csv/addresses.csv"
    USERS_JSON_PATH = os.path.join(DATA_DIR, "users.json")

    # --- Spark Initialization ---
    session = ss.builder.appName("TestingApplication") \
                        .config("spark.sql.warehouse.dir", WAREHOUSE_DIR) \
                        .config("spark.sql.adaptive.enabled", "true") \
                        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
                        .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "4") \
                        .config("spark.sql.adaptive.coalescePartitions.shufflePartitions", "10") \
                        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1000000") \
                        .config("spark.sql.shuffle.partitions", "10").getOrCreate()

    x=10
    string_list=[f"This is the {i}th occurrence of Abhisek for {x}" for i in range(x)]

    #for i in range(8):
    #    list.append(f"Hello I am {i}")

    with open(EMPLOYEES_CSV_PATH, "r") as fl:
        data = fl.readlines()
        print(data[:2])  # Print the first 5 lines to verify file reading

    with open(EMPLOYEES_CSV_PATH, "r") as fl:
        print(fl.read())

    # Using the csv module securely handles edge cases like nested commas inside quotes
    with open(EMPLOYEES_CSV_PATH, "r", newline='') as fl:
        reader = csv.reader(fl)
        for row in reader:
            if len(row) > 1: # Safety check to avoid IndexError on empty or malformed rows
                print(row[1])

    with req.get(JSON_API_URL) as res:
        if res.status_code == 200:
            data=res.json()
            print(json.dumps(data, indent=4)) 

            #for item in data:
            #    print(item["name"]) 

    with req.get(CSV_API_URL,stream=True) as res:
        if res.status_code == 200:
            for line in res.iter_lines():
                print(line.decode('utf-8'))

    with req.get(CSV_API_URL) as res:
        if res.status_code == 200:
            with open(EMPLOYEES_CSV_PATH, "wb") as f:
                f.write(res.content)

    with req.get(CSV_API_URL) as res:
        if res.status_code == 200:
            txt=res.text
            print(txt) 


    with open(USERS_JSON_PATH, "r") as f:
        schema_dict = json.load(f) 
        print(schema_dict)  

        os.system(f"cd {DATA_DIR} && touch abhisek.txt && echo 'Hello Abhisek' > abhisek.txt")
