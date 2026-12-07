# Databricks notebook source
# DBTITLE 1,Setup
# ===== cap_delta_demos: Delta time travel and restore on dim_product =====
spark.conf.set("fs.azure.account.key.stbharathlake01.dfs.core.windows.net",
               dbutils.secrets.get("project-scope", "lake-key"))
gold = "abfss://gold@stbharathlake01.dfs.core.windows.net"
p = f"delta.`{gold}/dim_product`"
display(spark.sql(f"DESCRIBE HISTORY {p}"))   # check: should already show versions 0 and 1

# COMMAND ----------

# DBTITLE 1,Bad Delete
# Simulate an accidental delete
spark.sql(f"DELETE FROM {p} WHERE StockCode LIKE '8%'")
display(spark.sql(f"DESCRIBE HISTORY {p}"))   # screenshot: DELETE appears as a new version

# COMMAND ----------

# DBTITLE 1,Compare Versions
print("v0 rows :", spark.read.option("versionAsOf", 0).format("delta").load(f"{gold}/dim_product").count())
print("now rows:", spark.read.format("delta").load(f"{gold}/dim_product").count())

# COMMAND ----------

# DBTITLE 1,Restore
# Restore to the version just before the DELETE (use the version number from Cell 1's history)
spark.sql(f"RESTORE TABLE {p} TO VERSION AS OF 1")
print("restored rows:", spark.read.format("delta").load(f"{gold}/dim_product").count())
display(spark.sql(f"DESCRIBE HISTORY {p}"))   # screenshot: RESTORE is the newest version
 

# COMMAND ----------

# DBTITLE 1,Verify Restore Worked
print("Current row count:",
      spark.read.format("delta")
      .load(f"{gold}/dim_product")
      .count())

display(
    spark.read.format("delta")
    .load(f"{gold}/dim_product")
    .limit(10)
)

# COMMAND ----------

# DBTITLE 1,Read Multiple Versions Side by Side
v0 = spark.read.option("versionAsOf",0).format("delta").load(f"{gold}/dim_product")
v1 = spark.read.option("versionAsOf",1).format("delta").load(f"{gold}/dim_product")
v2 = spark.read.option("versionAsOf",2).format("delta").load(f"{gold}/dim_product")

print("Version 0:", v0.count())
print("Version 1:", v1.count())
print("Version 2:", v2.count())

# COMMAND ----------

# DBTITLE 1,Demonstrate Timestamp Time Travel
history = spark.sql(f"DESCRIBE HISTORY {p}")

display(history.select("version","timestamp"))