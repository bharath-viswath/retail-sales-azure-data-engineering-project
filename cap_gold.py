# Databricks notebook source
# ===== 03_gold: star schema (fact + 4 dimensions), SCD1/SCD2, KPIs =====
from pyspark.sql import functions as F
from delta.tables import DeltaTable
 
spark.conf.set("fs.azure.account.key.stbharathlake01.dfs.core.windows.net",
               dbutils.secrets.get("project-scope", "lake-key"))
silver = "abfss://silver@stbharathlake01.dfs.core.windows.net"
gold   = "abfss://gold@stbharathlake01.dfs.core.windows.net"
 
spark.conf.set("spark.sql.adaptive.enabled", "true")   # AQE on (evidence for deliverable 9)
 
tx   = spark.read.format("delta").load(f"{silver}/transactions")
cust = spark.read.format("delta").load(f"{silver}/customers")

# COMMAND ----------

# One row per calendar day between first and last invoice
r = tx.select(F.min(F.to_date("InvoiceTs")).alias("a"), F.max(F.to_date("InvoiceTs")).alias("b")).first()
dim_date = (spark.sql(f"select explode(sequence(to_date('{r.a}'), to_date('{r.b}'), interval 1 day)) as full_date")
  .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
  .withColumn("year", F.year("full_date")).withColumn("quarter", F.quarter("full_date"))
  .withColumn("month", F.month("full_date")).withColumn("month_name", F.date_format("full_date", "MMMM"))
  .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
  .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7)))
dim_date.write.format("delta").mode("overwrite").save(f"{gold}/dim_date")
print("dim_date:", dim_date.count())

# COMMAND ----------

dim_country = (tx.select(F.trim("Country").alias("country_name")).distinct()
  .withColumn("country_key", F.xxhash64("country_name")))
dim_country.write.format("delta").mode("overwrite").save(f"{gold}/dim_country")
print("dim_country:", dim_country.count())

# COMMAND ----------

# One row per StockCode; take the description from the latest invoice
dim_product = (tx.groupBy("StockCode")
  .agg(F.max_by("Description", "InvoiceTs").alias("Description"))
  .withColumn("product_key", F.xxhash64("StockCode")))
dim_product.write.format("delta").mode("overwrite").save(f"{gold}/dim_product")
print("dim_product:", dim_product.count())

# COMMAND ----------

# effective_from/to + is_current track history; 9999-12-31 means "still open"
dim_customer = (cust
  .withColumn("effective_from", F.lit("2009-01-01").cast("timestamp"))
  .withColumn("effective_to", F.lit("9999-12-31").cast("timestamp"))
  .withColumn("is_current", F.lit(True))
  .withColumn("customer_sk", F.xxhash64("CustomerID", "effective_from"))
  .select("customer_sk", "CustomerID", "CustomerName", "Age", "Gender",
          "CustomerSegment", "RegistrationDate", "effective_from", "effective_to", "is_current"))
dim_customer.write.format("delta").mode("overwrite").save(f"{gold}/dim_customer")
print("dim_customer:", dim_customer.count())

# COMMAND ----------

# Join dimensions to get surrogate keys; dims are small, so broadcast them
dc = spark.read.format("delta").load(f"{gold}/dim_customer").filter("is_current").select("CustomerID", "customer_sk")
dco = spark.read.format("delta").load(f"{gold}/dim_country").select("country_name", "country_key")
 
fact = (tx
  .join(F.broadcast(dc), "CustomerID")
  .join(F.broadcast(dco), F.trim(tx.Country) == dco.country_name)
  .select("Invoice", "customer_sk", "country_key",
          F.xxhash64("StockCode").alias("product_key"),
          F.date_format("InvoiceTs", "yyyyMMdd").cast("int").alias("date_key"),
          "Quantity", "Price", "LineTotal", "IsCancelled", "InvoiceTs"))
fact.explain()   # screenshot this: shows BroadcastHashJoin (deliverable 9)
fact.write.format("delta").mode("overwrite").partitionBy("date_key").save(f"{gold}/fact_sales") \
    if False else fact.write.format("delta").mode("overwrite").save(f"{gold}/fact_sales")
print("fact_sales:", spark.read.format("delta").load(f"{gold}/fact_sales").count())

# COMMAND ----------

dp = DeltaTable.forPath(spark, f"{gold}/dim_product")
sample = [r.StockCode for r in dp.toDF().limit(3).collect()]
print("BEFORE"); display(dp.toDF().filter(F.col("StockCode").isin(sample)))
 
changes = (dp.toDF().filter(F.col("StockCode").isin(sample))
           .withColumn("Description", F.concat(F.lit("UPDATED "), F.col("Description"))))
(dp.alias("t").merge(changes.alias("s"), "t.StockCode = s.StockCode")
   .whenMatchedUpdate(set={"Description": "s.Description"}).execute())   # SCD1: old value is lost
print("AFTER"); display(dp.toDF().filter(F.col("StockCode").isin(sample)))

# COMMAND ----------

dt = DeltaTable.forPath(spark, f"{gold}/dim_customer")
cur = dt.toDF().filter("is_current")
ids = [r.CustomerID for r in cur.limit(5).collect()]
print("BEFORE"); display(dt.toDF().filter(F.col("CustomerID").isin(ids)).orderBy("CustomerID"))
 
# Simulated source feed: these 5 customers moved to segment 'VIP'
src = cur.filter(F.col("CustomerID").isin(ids)).withColumn("CustomerSegment", F.lit("VIP"))
 
# changed rows appear twice: once with a merge key (to close the old row), once with null (to insert the new row)
changed = src.alias("s").join(cur.alias("t"), "CustomerID") \
              .filter("s.CustomerSegment <> t.CustomerSegment").select("s.*")
staged = (changed.withColumn("mergeKey", F.col("CustomerID"))
          .unionByName(changed.withColumn("mergeKey", F.lit(None).cast("int"))))
 
(dt.alias("t").merge(staged.alias("s"), "t.CustomerID = s.mergeKey AND t.is_current = true")
   .whenMatchedUpdate(set={"is_current": "false", "effective_to": "current_timestamp()"})
   .whenNotMatchedInsert(values={
        "customer_sk": "xxhash64(s.CustomerID, current_timestamp())",
        "CustomerID": "s.CustomerID", "CustomerName": "s.CustomerName", "Age": "s.Age",
        "Gender": "s.Gender", "CustomerSegment": "s.CustomerSegment",
        "RegistrationDate": "s.RegistrationDate",
        "effective_from": "current_timestamp()",
        "effective_to": "timestamp'9999-12-31'", "is_current": "true"}).execute())
print("AFTER"); display(dt.toDF().filter(F.col("CustomerID").isin(ids)).orderBy("CustomerID", "effective_from"))

# COMMAND ----------

spark.sql(f"OPTIMIZE delta.`{gold}/fact_sales` ZORDER BY (customer_sk, date_key)")  # co-locates rows for faster filters
 
fs = spark.read.format("delta").load(f"{gold}/fact_sales")
import time
t=time.time(); fs.groupBy("country_key").sum("LineTotal").collect(); print("uncached:", round(time.time()-t,2))
fs.cache(); fs.count()                                    # materialise the cache
t=time.time(); fs.groupBy("country_key").sum("LineTotal").collect(); print("cached  :", round(time.time()-t,2))

# COMMAND ----------

f  = spark.read.format("delta").load(f"{gold}/fact_sales").filter("NOT IsCancelled")
dd = spark.read.format("delta").load(f"{gold}/dim_date")
dco= spark.read.format("delta").load(f"{gold}/dim_country")
 
monthly = (f.join(F.broadcast(dd), "date_key").groupBy("year", "month")
           .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"),
                F.countDistinct("Invoice").alias("orders"))
           .withColumn("avg_order_value", F.round(F.col("revenue")/F.col("orders"), 2)).orderBy("year", "month"))
by_country = (f.join(F.broadcast(dco), "country_key").groupBy("country_name")
              .agg(F.round(F.sum("LineTotal"), 2).alias("revenue")).orderBy(F.desc("revenue")))
monthly.write.format("delta").mode("overwrite").save(f"{gold}/kpi_monthly_revenue")
by_country.write.format("delta").mode("overwrite").save(f"{gold}/kpi_revenue_by_country")
display(monthly); display(by_country.limit(10))

# COMMAND ----------

# DBTITLE 1,Business KPIs section
# MAGIC %md
# MAGIC ## Business KPIs
# MAGIC Fifteen KPIs built on the star schema. **Gross** revenue excludes cancellations; **net** revenue includes them (cancellations are negative). Customer attributes come from the SCD2 version that was current at the time of each sale. Product KPIs exclude non-product codes (POST, M, DOT, BANK CHARGES, ...). December 2011 is a partial month (data ends 2011-12-09). Each KPI is saved as a `kpi_*` Delta table in the gold container.

# COMMAND ----------

# DBTITLE 1,KPI setup: enriched sales and helpers
# KPI setup: join the fact to all dimensions once and reuse it in every KPI below
from pyspark.sql import Window

fact_all = spark.read.format("delta").load(f"{gold}/fact_sales")
dim_cust = spark.read.format("delta").load(f"{gold}/dim_customer")
dim_prod = spark.read.format("delta").load(f"{gold}/dim_product")
dim_dt   = spark.read.format("delta").load(f"{gold}/dim_date")
dim_ctry = spark.read.format("delta").load(f"{gold}/dim_country")

sales_all = (fact_all
  .join(F.broadcast(dim_cust.select("customer_sk", "CustomerID", "CustomerSegment", "Gender", "Age")), "customer_sk")
  .join(F.broadcast(dim_prod.select("product_key", "StockCode", "Description")), "product_key")
  .join(F.broadcast(dim_dt.select("date_key", "year", "month", "day_of_week", "is_weekend")), "date_key")
  .join(F.broadcast(dim_ctry), "country_key")
  .withColumn("is_product", F.col("StockCode").rlike("^[0-9]")))   # real products start with a digit
sales = sales_all.filter("NOT IsCancelled")                          # completed sales only (gross)

# Last date in the data, used for recency and to flag the partial last month
max_date = sales_all.agg(F.max(F.to_date("InvoiceTs"))).first()[0]
snapshot_date = F.date_add(F.lit(max_date), 1)

def save_kpi(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{gold}/{name}")
    return df

print("sales rows:", sales_all.count(), "| last date:", max_date)

# COMMAND ----------

# DBTITLE 1,KPI 1: Headline business summary
# KPI 1: Headline numbers - how big is the business?
not_c, is_c = ~F.col("IsCancelled"), F.col("IsCancelled")
kpi_summary = (sales_all.agg(
    F.round(F.sum(F.when(not_c, F.col("LineTotal"))), 2).alias("gross_revenue"),
    F.round(F.sum(F.when(is_c, F.col("LineTotal"))), 2).alias("cancelled_value"),
    F.round(F.sum("LineTotal"), 2).alias("net_revenue"),
    F.countDistinct(F.when(not_c, F.col("Invoice"))).alias("orders"),
    F.countDistinct(F.when(not_c, F.col("CustomerID"))).alias("active_customers"),
    F.sum(F.when(not_c, F.col("Quantity"))).alias("units_sold"))
  .withColumn("avg_order_value", F.round(F.col("gross_revenue") / F.col("orders"), 2))
  .withColumn("revenue_per_customer", F.round(F.col("gross_revenue") / F.col("active_customers"), 2)))
display(save_kpi(kpi_summary, "kpi_summary"))

# COMMAND ----------

# DBTITLE 1,KPI 2: Month-over-month revenue growth
# KPI 2: Month-over-month revenue growth - is the business growing?
w = Window.orderBy("year", "month")
kpi_mom = (sales.groupBy("year", "month")
  .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"), F.countDistinct("Invoice").alias("orders"))
  .withColumn("prev_revenue", F.lag("revenue").over(w))
  .withColumn("mom_growth_pct", F.round((F.col("revenue") - F.col("prev_revenue")) / F.col("prev_revenue") * 100, 2))
  .withColumn("is_partial_month", (F.col("year") == max_date.year) & (F.col("month") == max_date.month)
              & F.lit(F.last_day(F.lit(max_date)).cast("string") != F.lit(str(max_date))))
  .orderBy("year", "month"))
display(save_kpi(kpi_mom, "kpi_mom_growth"))

# COMMAND ----------

# DBTITLE 1,KPI 3: Top 10 products by revenue
# KPI 3: Top 10 products by revenue - which products drive the money?
prod_perf = (sales.filter("is_product").groupBy("StockCode", "Description")
  .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"), F.sum("Quantity").alias("units_sold"),
       F.countDistinct("Invoice").alias("orders"), F.countDistinct("CustomerID").alias("customers")))
kpi_top_rev = prod_perf.orderBy(F.desc("revenue")).limit(10)
display(save_kpi(kpi_top_rev, "kpi_top_products_revenue"))

# COMMAND ----------

# DBTITLE 1,KPI 4: Top 10 products by units sold
# KPI 4: Top 10 products by units sold - what moves the most volume (inventory planning)?
kpi_top_units = prod_perf.orderBy(F.desc("units_sold")).limit(10)
display(save_kpi(kpi_top_units, "kpi_top_products_units"))

# COMMAND ----------

# DBTITLE 1,KPI 5: Monthly cancellation rate
# KPI 5: Cancellation rate per month - share of invoices and of value that gets cancelled
kpi_cancel = (sales_all.groupBy("year", "month").agg(
    F.countDistinct("Invoice").alias("total_invoices"),
    F.countDistinct(F.when(F.col("IsCancelled"), F.col("Invoice"))).alias("cancelled_invoices"),
    F.sum(F.when(~F.col("IsCancelled"), F.col("LineTotal"))).alias("gross_revenue"),
    F.coalesce(F.sum(F.when(F.col("IsCancelled"), F.abs("LineTotal"))), F.lit(0)).alias("cancelled_value"))
  .withColumn("cancel_rate_pct", F.round(F.col("cancelled_invoices") / F.col("total_invoices") * 100, 2))
  .withColumn("cancel_value_pct", F.round(F.col("cancelled_value") / F.col("gross_revenue") * 100, 2))
  .withColumn("gross_revenue", F.round("gross_revenue", 2)).withColumn("cancelled_value", F.round("cancelled_value", 2))
  .orderBy("year", "month"))
display(save_kpi(kpi_cancel, "kpi_cancellation_rate"))

# COMMAND ----------

# DBTITLE 1,KPI 6: Top 10 most-cancelled products
# KPI 6: Most-cancelled products - quality or listing problems to investigate
kpi_returned = (sales_all.filter("IsCancelled AND is_product").groupBy("StockCode", "Description")
  .agg(F.sum(F.abs("Quantity")).alias("cancelled_units"),
       F.round(F.sum(F.abs("LineTotal")), 2).alias("cancelled_value"),
       F.countDistinct("Invoice").alias("cancelled_invoices"))
  .orderBy(F.desc("cancelled_value")).limit(10))
display(save_kpi(kpi_returned, "kpi_top_cancelled_products"))

# COMMAND ----------

# DBTITLE 1,KPI 7: Revenue by customer segment
# KPI 7: Revenue by customer segment (segment at the time of sale, via SCD2)
kpi_segment = (sales.groupBy("CustomerSegment")
  .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"), F.countDistinct("Invoice").alias("orders"),
       F.countDistinct("CustomerID").alias("customers"))
  .withColumn("revenue_share_pct", F.round(F.col("revenue") / F.sum("revenue").over(Window.partitionBy()) * 100, 2))
  .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
  .withColumn("revenue_per_customer", F.round(F.col("revenue") / F.col("customers"), 2))
  .orderBy(F.desc("revenue")))
display(save_kpi(kpi_segment, "kpi_revenue_by_segment"))

# COMMAND ----------

# DBTITLE 1,KPI 8: Revenue by gender and age group
# KPI 8: Revenue by gender and age group - who are the best-paying demographics?
age_group = (F.when(F.col("Age") < 25, "18-24").when(F.col("Age") < 35, "25-34").when(F.col("Age") < 45, "35-44")
              .when(F.col("Age") < 55, "45-54").when(F.col("Age") < 65, "55-64").otherwise("65+"))
kpi_demo = (sales.withColumn("age_group", age_group).groupBy("Gender", "age_group")
  .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"), F.countDistinct("CustomerID").alias("customers"),
       F.countDistinct("Invoice").alias("orders"))
  .withColumn("revenue_per_customer", F.round(F.col("revenue") / F.col("customers"), 2))
  .orderBy("Gender", "age_group"))
display(save_kpi(kpi_demo, "kpi_revenue_by_demographics"))

# COMMAND ----------

# DBTITLE 1,KPI 9: Repeat customer rate
# KPI 9: Repeat customer rate - how many customers come back?
cust_orders = sales.groupBy("CustomerID").agg(F.countDistinct("Invoice").alias("orders"))
kpi_retention = (cust_orders.agg(
    F.count("*").alias("total_customers"),
    F.sum(F.when(F.col("orders") > 1, 1).otherwise(0)).alias("repeat_customers"),
    F.sum(F.when(F.col("orders") == 1, 1).otherwise(0)).alias("one_time_customers"),
    F.round(F.avg("orders"), 2).alias("avg_orders_per_customer"))
  .withColumn("repeat_rate_pct", F.round(F.col("repeat_customers") / F.col("total_customers") * 100, 2)))
display(save_kpi(kpi_retention, "kpi_repeat_customer_rate"))

# COMMAND ----------

# DBTITLE 1,KPI 10: Top 10 customers by lifetime revenue
# KPI 10: Top 10 customers by lifetime revenue - key accounts to protect
total_rev = sales.agg(F.sum("LineTotal")).first()[0]
names = dim_cust.filter("is_current").select("CustomerID", "CustomerName", "CustomerSegment")
kpi_top_cust = (sales.groupBy("CustomerID")
  .agg(F.round(F.sum("LineTotal"), 2).alias("lifetime_revenue"), F.countDistinct("Invoice").alias("orders"),
       F.to_date(F.min("InvoiceTs")).alias("first_purchase"), F.to_date(F.max("InvoiceTs")).alias("last_purchase"))
  .withColumn("revenue_share_pct", F.round(F.col("lifetime_revenue") / F.lit(total_rev) * 100, 2))
  .join(names, "CustomerID")
  .orderBy(F.desc("lifetime_revenue")).limit(10))
display(save_kpi(kpi_top_cust, "kpi_top_customers"))

# COMMAND ----------

# DBTITLE 1,KPI 11: RFM customer segmentation
# KPI 11: RFM segmentation (Recency, Frequency, Monetary) - who to reward, retain or win back
# Scores 1-5 use percent_rank, so customers with equal values get the same score
def score(col, ascending=True):
    order = F.col(col).asc() if ascending else F.col(col).desc()
    return F.least(F.floor(F.percent_rank().over(Window.orderBy(order)) * 5) + 1, F.lit(5)).cast("int")

rfm = (sales.groupBy("CustomerID")
  .agg(F.max("InvoiceTs").alias("last_purchase"), F.countDistinct("Invoice").alias("frequency"),
       F.round(F.sum("LineTotal"), 2).alias("monetary"))
  .withColumn("recency_days", F.datediff(snapshot_date, F.to_date("last_purchase")))
  .withColumn("r_score", score("recency_days", ascending=False))   # more recent = higher score
  .withColumn("f_score", score("frequency"))
  .withColumn("m_score", score("monetary"))
  .withColumn("rfm_segment",
      F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 4), "Champions")
       .when(F.col("f_score") >= 4, "Loyal")
       .when((F.col("r_score") >= 4) & (F.col("f_score") <= 2), "New / Promising")
       .when((F.col("r_score") <= 2) & (F.col("f_score") >= 3), "At Risk")
       .when((F.col("r_score") <= 2) & (F.col("f_score") <= 2), "Lost / Hibernating")
       .otherwise("Need Attention")))
save_kpi(rfm, "kpi_customer_rfm")      # one row per customer

kpi_rfm_summary = (rfm.groupBy("rfm_segment")
  .agg(F.count("*").alias("customers"), F.round(F.avg("recency_days"), 1).alias("avg_recency_days"),
       F.round(F.avg("frequency"), 1).alias("avg_orders"), F.round(F.sum("monetary"), 2).alias("revenue"))
  .withColumn("revenue_share_pct", F.round(F.col("revenue") / F.sum("revenue").over(Window.partitionBy()) * 100, 2))
  .orderBy(F.desc("revenue")))
display(save_kpi(kpi_rfm_summary, "kpi_rfm_summary"))

# COMMAND ----------

# DBTITLE 1,KPI 12: Monthly active, new and returning customers
# KPI 12: Monthly active, new and returning customers - is growth from acquisition or retention?
sales_ym = sales.withColumn("ym", F.col("year") * 100 + F.col("month"))
first_month = sales_ym.groupBy("CustomerID").agg(F.min("ym").alias("ym"))
new_cust = first_month.groupBy("ym").agg(F.count("*").alias("new_customers"))
kpi_monthly_cust = (sales_ym.groupBy("year", "month", "ym").agg(F.countDistinct("CustomerID").alias("active_customers"))
  .join(new_cust, "ym", "left").fillna(0, ["new_customers"])
  .withColumn("returning_customers", F.col("active_customers") - F.col("new_customers"))
  .withColumn("returning_pct", F.round(F.col("returning_customers") / F.col("active_customers") * 100, 2))
  .drop("ym").orderBy("year", "month"))
display(save_kpi(kpi_monthly_cust, "kpi_monthly_customers"))

# COMMAND ----------

# DBTITLE 1,KPI 13: Sales by day of week and hour
# KPI 13: Sales by day of week and hour - when do customers buy (staffing, campaign timing)?
kpi_time = (sales.withColumn("dow_num", F.dayofweek("InvoiceTs")).withColumn("hour", F.hour("InvoiceTs"))
  .groupBy("dow_num", "day_of_week", "hour")
  .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"), F.countDistinct("Invoice").alias("orders"))
  .orderBy("dow_num", "hour"))
display(save_kpi(kpi_time, "kpi_sales_by_weekday_hour"))

# COMMAND ----------

# DBTITLE 1,KPI 14: Country performance
# KPI 14: Country performance - revenue share, customers and order value per market
kpi_country = (sales.groupBy("country_name")
  .agg(F.round(F.sum("LineTotal"), 2).alias("revenue"), F.countDistinct("Invoice").alias("orders"),
       F.countDistinct("CustomerID").alias("customers"))
  .withColumn("revenue_share_pct", F.round(F.col("revenue") / F.sum("revenue").over(Window.partitionBy()) * 100, 2))
  .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
  .withColumn("market", F.when(F.col("country_name") == "United Kingdom", "Domestic")
                          .when(F.col("country_name").isin("Unspecified", "European Community"), "Unspecified")
                          .otherwise("International"))
  .orderBy(F.desc("revenue")))
display(save_kpi(kpi_country, "kpi_country_performance"))

# COMMAND ----------

# DBTITLE 1,KPI 15: Basket size metrics per month
# KPI 15: Basket metrics - how big is a typical order (units, distinct products, value)?
invoices = (sales.groupBy("year", "month", "Invoice")
  .agg(F.sum("Quantity").alias("units"), F.countDistinct("StockCode").alias("distinct_products"),
       F.sum("LineTotal").alias("order_value")))
kpi_basket = (invoices.groupBy("year", "month")
  .agg(F.round(F.avg("units"), 1).alias("avg_units_per_order"),
       F.round(F.avg("distinct_products"), 1).alias("avg_products_per_order"),
       F.round(F.avg("order_value"), 2).alias("avg_order_value"),
       F.round(F.percentile_approx("order_value", 0.5), 2).alias("median_order_value"))
  .orderBy("year", "month"))
display(save_kpi(kpi_basket, "kpi_basket_metrics"))

# COMMAND ----------

fs = spark.read.format("delta").load(f"{gold}/fact_sales")
dc = spark.read.format("delta").load(f"{gold}/dim_country")
q = fs.join(F.broadcast(dc), "country_key").groupBy("country_name").sum("LineTotal")
q.explain()
print("AQE enabled:", spark.conf.get("spark.sql.adaptive.enabled"))

# COMMAND ----------

import time
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)   # force a shuffle join
t = time.time(); fs.join(dc, "country_key").groupBy("country_name").sum("LineTotal").collect()
print("shuffle join :", round(time.time()-t, 2), "s")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10*1024*1024)
t = time.time(); fs.join(F.broadcast(dc), "country_key").groupBy("country_name").sum("LineTotal").collect()
print("broadcast join:", round(time.time()-t, 2), "s")

# COMMAND ----------

fs.unpersist()
t = time.time(); fs.groupBy("date_key").sum("LineTotal").collect(); print("uncached:", round(time.time()-t, 2))
fs.cache().count()
t = time.time(); fs.groupBy("date_key").sum("LineTotal").collect(); print("cached  :", round(time.time()-t, 2))

# COMMAND ----------

display(spark.sql(f"OPTIMIZE delta.`{gold}/fact_sales` ZORDER BY (customer_sk, date_key)"))