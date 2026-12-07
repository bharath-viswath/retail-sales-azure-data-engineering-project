# Databricks notebook source
# ===== cap_sql_load: copy Gold tables into Azure SQL =====
spark.conf.set("fs.azure.account.key.stbharathlake01.dfs.core.windows.net",
               dbutils.secrets.get("project-scope", "lake-key"))
gold = "abfss://gold@stbharathlake01.dfs.core.windows.net"
url = ("jdbc:sqlserver://sql-bharath-retail-01.database.windows.net:1433;"
       "database=retail_dw;encrypt=true;loginTimeout=90")
props = {"user": "sqladmin", "password": dbutils.secrets.get("project-scope", "sql-pwd"),
         "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}
 
def load(name, cols=None):
    df = spark.read.format("delta").load(f"{gold}/{name}")
    if cols: df = df.select(*cols)
    (df.write.mode("overwrite").option("truncate", "true")
       .option("batchsize", 10000).jdbc(url, f"dbo.{name}", properties=props))
    print(name, "loaded:", df.count())
 
# dimensions first, then the fact table
load("dim_date"); load("dim_country"); load("dim_product"); load("dim_customer")
load("fact_sales", ["Invoice","customer_sk","country_key","product_key","date_key",
                    "Quantity","Price","LineTotal","IsCancelled","InvoiceTs"])

# COMMAND ----------

# ===== Add partitioning to dbo.fact_sales through JDBC =====
url = ("jdbc:sqlserver://sql-bharath-retail-01.database.windows.net:1433;"
       "database=retail_dw;encrypt=true;loginTimeout=90")
pwd = dbutils.secrets.get("project-scope", "sql-pwd")
 
jvm  = spark._sc._gateway.jvm
conn = jvm.java.sql.DriverManager.getConnection(url, "sqladmin", pwd)
stmt = conn.createStatement()

steps = [
# maps the 5 date ranges of pf_date to storage (note: AS PARTITION, no FUNCTION)
"CREATE PARTITION SCHEME ps_date AS PARTITION pf_date ALL TO ([PRIMARY])",
# rebuilds the clustered key of the fact table on the scheme
"CREATE UNIQUE CLUSTERED INDEX pk_fact_sales ON dbo.fact_sales (date_key, sales_id) "
"WITH (DROP_EXISTING = ON) ON ps_date(date_key)",
] 


for s in steps:
    try:
        stmt.execute(s)
        print("OK   :", s[:60])
    except Exception as e:
        print("FAIL :", s[:60], "->", str(e)[:200])
conn.close()
 
# Check: expect 5 partitions, rows adding up to 401563
q = """SELECT partition_number, rows FROM sys.partitions
       WHERE object_id = OBJECT_ID('dbo.fact_sales') AND index_id = 1"""
display(spark.read.format("jdbc").option("url", url).option("user", "sqladmin")
        .option("password", pwd).option("query", q)
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver").load())