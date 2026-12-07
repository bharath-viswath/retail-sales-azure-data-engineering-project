# Databricks notebook source
# DBTITLE 1,Install openpyxl
# needed by pandas to read the Customer .xlsx file
%pip install openpyxl
dbutils.library.restartPython()

# COMMAND ----------

# 1 Read the source files 
import pandas as pd, io

# 1. Connect to both storage accounts
for acct, key in [("stbharathlake01", "lake-key"), ("stbharathblob01", "blob-key")]:
    spark.conf.set(f"fs.azure.account.key.{acct}.dfs.core.windows.net",
                   dbutils.secrets.get("project-scope", key))
 
base = "abfss://data@stbharathblob01.dfs.core.windows.net"

# COMMAND ----------

# 2 Find the actual file paths (no typos possible)
tx_path   = [f.path for f in dbutils.fs.ls(f"{base}/transactions") if f.name.lower().endswith(".csv")][0]
cust_path = [f.path for f in dbutils.fs.ls(f"{base}/customer")     if f.name.lower().endswith(".xlsx")][0]
print(tx_path); print(cust_path)

# COMMAND ----------

# 2.2 Transactions: read the CSV
tx = (spark.read.option("header", True)
      .option("inferSchema", True)
      .csv(tx_path))
tx.printSchema()
print("transaction rows:", tx.count())

# COMMAND ----------

# 2.3 Customers: read the Excel through pandas
raw  = spark.read.format("binaryFile").load(cust_path).collect()[0]["content"]
cust = spark.createDataFrame(pd.read_excel(io.BytesIO(raw)).astype(str))
cust.printSchema()
print("customer rows:", cust.count())

# COMMAND ----------

# 2.4 Save a JSON copy of customers (the third format)
cust.coalesce(1).write.mode("overwrite").json(f"{base}/customer/json")
 