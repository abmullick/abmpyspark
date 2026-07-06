


with open("/mnt/c/Users/abmul/data/employees.csv", "r") as fl:
    data = fl.readlines()
    print(data[:2])  # Print the first 5 lines to verify file reading