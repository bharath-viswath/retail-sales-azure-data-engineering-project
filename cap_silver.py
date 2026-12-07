# Databricks notebook source
# DBTITLE 1,config
# ===== 02_silver: cleanse Bronze into Silver + data quality checks =====
# Input : bronze/transactions, bronze/customers
# Output: silver/transactions, silver/transactions_rejects,
#         silver/customers, silver/dq_report
from pyspark.sql import functions as F
 
# Connect to the lake (key comes from the secret scope)
spark.conf.set("fs.azure.account.key.stbharathlake01.dfs.core.windows.net",
               dbutils.secrets.get("project-scope", "lake-key"))
bronze = "abfss://bronze@stbharathlake01.dfs.core.windows.net"
silver = "abfss://silver@stbharathlake01.dfs.core.windows.net"
dq = []   # every data quality check appends one row here (check, table, metric, value, status)

# COMMAND ----------

# DBTITLE 1,Look at raw dates
# Confirm the InvoiceDate format before writing parsing patterns
tx_b = spark.read.format("delta").load(f"{bronze}/transactions")
display(tx_b.select("InvoiceDate").distinct().limit(5))

# COMMAND ----------

# DBTITLE 1,bronze profiling
# Baseline null counts per column, used to compare against Silver later
bronze_total = tx_b.count()
nulls = tx_b.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in tx_b.columns]).first().asDict()
print("bronze rows:", bronze_total)
for c, v in nulls.items():
    print(f"{c:15} nulls={v:8} ({100*v/bronze_total:.2f}%)")

# COMMAND ----------

# DBTITLE 1,Transform transaction
# try_ functions return null instead of failing (Spark 4 has ANSI mode on)
tx = (tx_b
  .withColumn("InvoiceTs", F.coalesce(
        F.expr("try_to_timestamp(InvoiceDate, 'M/d/yyyy H:mm')"),
        F.expr("try_to_timestamp(InvoiceDate, 'yyyy-MM-dd HH:mm:ss')"),
        F.expr("try_to_timestamp(InvoiceDate)")))
  # Invoices starting with 'C' are cancellations: flag, don't delete
  .withColumn("IsCancelled", F.col("Invoice").startswith("C"))
  .withColumn("Description", F.trim("Description"))
  .withColumn("Country", F.trim("Country"))
  .withColumn("LineTotal", F.round(F.col("Quantity") * F.col("Price"), 2))
  # Remove exact duplicate lines
  .dropDuplicates(["Invoice", "StockCode", "Quantity", "InvoiceTs", "Price", "CustomerID"]))
print("after dedupe:", tx.count())

# COMMAND ----------

# DBTITLE 1,Validate rules and rejections
# Give each bad row a reason, so the rejects table explains itself
tx = tx.withColumn("RejectReason",
    F.when(F.col("InvoiceTs").isNull(), "bad_date")
     .when(F.col("CustomerID").isNull(), "missing_customer")
     .when(F.col("Price") <= 0, "invalid_price")
     .when((~F.col("IsCancelled")) & (F.col("Quantity") <= 0), "invalid_quantity"))
 
tx_clean   = tx.filter(F.col("RejectReason").isNull()).drop("RejectReason")
tx_rejects = tx.filter(F.col("RejectReason").isNotNull())
display(tx_rejects.groupBy("RejectReason").count())

# COMMAND ----------

# DBTITLE 1,transform customers
cust = spark.read.format("delta").load(f"{bronze}/customers")
 
# pandas turned nulls into text ('nan', 'None'); restore real nulls
for c in ["CustomerName", "Age", "Gender", "CustomerSegment", "RegistrationDate"]:
    cust = cust.withColumn(c, F.when(F.col(c).isin("nan", "None", "NaT", ""), None)
                               .otherwise(F.trim(F.col(c))))
 
cust_clean = (cust
  .withColumn("CustomerID", F.expr("try_cast(try_cast(CustomerID as double) as int)"))
  .withColumn("Age", F.expr("try_cast(try_cast(Age as double) as int)"))   # '34.0' -> 34
  .withColumn("RegistrationDate", F.expr("try_to_date(RegistrationDate)"))
  .filter(F.col("CustomerID").isNotNull())
  .dropDuplicates(["CustomerID"])
  .drop("_ingest_ts", "_source_file"))
print("customers:", cust_clean.count())

# COMMAND ----------

# DBTITLE 1,Write Silver
# overwrite adds a new Delta version (visible in DESCRIBE HISTORY)
tx_clean.write.format("delta").mode("overwrite").save(f"{silver}/transactions")
tx_rejects.write.format("delta").mode("overwrite").save(f"{silver}/transactions_rejects")
cust_clean.write.format("delta").mode("overwrite").save(f"{silver}/customers")
 
tx_s   = spark.read.format("delta").load(f"{silver}/transactions")
cust_s = spark.read.format("delta").load(f"{silver}/customers")
print("bronze:", bronze_total, "| silver:", tx_s.count(), "| rejected:", tx_rejects.count())

# COMMAND ----------

# DBTITLE 1,Null Rate
# Share of nulls per column in Silver (WARN above 5%)
def null_rates(df, name):
    n = df.count()
    row = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
    for c, v in row.items():
        rate = round(100 * v / n, 2)
        dq.append(("null_rate", name, c, float(rate), "PASS" if rate <= 5 else "WARN"))
null_rates(tx_s, "transactions")
null_rates(cust_s, "customers")
 

# COMMAND ----------

# DBTITLE 1,Duplicates
# Business keys must be unique (expected 0 duplicates)
d1 = tx_s.count() - tx_s.dropDuplicates(["Invoice","StockCode","Quantity","InvoiceTs","Price","CustomerID"]).count()
d2 = cust_s.count() - cust_s.dropDuplicates(["CustomerID"]).count()
dq.append(("duplicates", "transactions", "dup_rows", float(d1), "PASS" if d1 == 0 else "FAIL"))
dq.append(("duplicates", "customers", "dup_customer_id", float(d2), "PASS" if d2 == 0 else "FAIL"))

# COMMAND ----------

# DBTITLE 1,Data Types
# Actual types must match what Gold expects
expected = {"Quantity":"int","Price":"double","CustomerID":"int","InvoiceTs":"timestamp","IsCancelled":"boolean"}
actual = dict(tx_s.dtypes)
for c, t in expected.items():
    dq.append(("type_check", "transactions", c, 0.0, "PASS" if actual.get(c) == t else "FAIL"))
for c, t in {"CustomerID":"int","Age":"int","RegistrationDate":"date"}.items():
    dq.append(("type_check", "customers", c, 0.0, "PASS" if dict(cust_s.dtypes).get(c) == t else "FAIL"))

# COMMAND ----------

# DBTITLE 1,Values ranges
# Values must be sensible
bad_price = tx_s.filter(F.col("Price") <= 0).count()
future    = tx_s.filter(F.col("InvoiceTs") > F.current_timestamp()).count()
bad_age   = cust_s.filter((F.col("Age") < 10) | (F.col("Age") > 100)).count()
for name, tbl, v in [("price_le_0","transactions",bad_price),
                     ("future_dates","transactions",future),
                     ("age_out_of_range","customers",bad_age)]:
    dq.append(("range_check", tbl, name, float(v), "PASS" if v == 0 else "WARN"))
display(cust_s.groupBy("Gender").count())   # eyeball the category values

# COMMAND ----------

# DBTITLE 1,Cancellation Logic
# Cancelled invoices should have negative quantities; normal sales positive
c1 = tx_s.filter(F.col("IsCancelled") & (F.col("Quantity") > 0)).count()
c2 = tx_s.filter(~F.col("IsCancelled") & (F.col("Quantity") < 0)).count()
dq.append(("cancel_logic", "transactions", "cancelled_with_positive_qty", float(c1), "PASS" if c1 == 0 else "WARN"))
dq.append(("cancel_logic", "transactions", "sale_with_negative_qty", float(c2), "PASS" if c2 == 0 else "FAIL"))

# COMMAND ----------

# DBTITLE 1,Referential Integrity report
# Every transaction CustomerID must exist in customers (left_anti = orphans)
orphans = tx_s.join(F.broadcast(cust_s.select("CustomerID")), "CustomerID", "left_anti").count()
dq.append(("ref_integrity", "transactions", "orphan_customer_ids", float(orphans), "PASS" if orphans == 0 else "FAIL"))
 
# Save all checks as one report table (deliverable 8)
report = (spark.createDataFrame(dq, "check string, tbl string, metric string, value double, status string")
          .withColumn("run_ts", F.current_timestamp()))
report.write.format("delta").mode("overwrite").save(f"{silver}/dq_report")
display(report.orderBy("status", "check"))

# COMMAND ----------

# DBTITLE 1,Silver history
# Evidence for time travel: one version per overwrite
display(spark.sql(f"DESCRIBE HISTORY delta.`{silver}/transactions`"))
 