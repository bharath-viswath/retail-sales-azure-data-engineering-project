# Databricks notebook source
# DBTITLE 1,Ingest transactions and customers to Bronze Delta
# Load transactions (CSV, explicit schema) and customers (JSON) into Bronze Delta tables
# in the ADLS 'bronze' container, adding ingestion metadata columns, then verify counts and history
from pyspark.sql import functions as F
from pyspark.sql.types import *
 
# Connect to both storage accounts
for acct, key in [("stbharathlake01", "lake-key"), ("stbharathblob01", "blob-key")]:
    spark.conf.set(f"fs.azure.account.key.{acct}.dfs.core.windows.net",
                   dbutils.secrets.get("project-scope", key))
 
src   = "abfss://data@stbharathblob01.dfs.core.windows.net"
lake  = "abfss://bronze@stbharathlake01.dfs.core.windows.net"


# COMMAND ----------

# DBTITLE 1,Schema

# Explicit schema = schema enforcement
tx_schema = StructType([
    StructField("Invoice", StringType()),
    StructField("StockCode", StringType()),
    StructField("Description", StringType()),
    StructField("Quantity", IntegerType()),
    StructField("InvoiceDate", StringType()),
    StructField("Price", DoubleType()),
    StructField("CustomerID", IntegerType()),
    StructField("Country", StringType()),
])
 
tx_file = [f.path for f in dbutils.fs.ls(f"{src}/transactions") if f.name.endswith(".csv")][0]
 
tx = (spark.read.option("header", True).schema(tx_schema)
      .option("enforceSchema", True)    # apply our schema by column position; header names are ignored
      .csv(tx_file)
      .withColumn("_ingest_ts", F.current_timestamp())
      .withColumn("_source_file", F.lit(tx_file)))
 
cust = (spark.read.json(f"{src}/customer/json")
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(f"{src}/customer/json")))


# COMMAND ----------

# DBTITLE 1,Delta checks
#Write Bronze Delta tables
tx.write.format("delta").mode("overwrite").save(f"{lake}/transactions")
cust.write.format("delta").mode("overwrite").save(f"{lake}/customers")
 
# Verify
print(spark.read.format("delta").load(f"{lake}/transactions").count())
print(spark.read.format("delta").load(f"{lake}/customers").count())
display(spark.sql(f"DESCRIBE HISTORY delta.`{lake}/transactions`"))
 