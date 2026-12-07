# Databricks notebook source
# ===== cap_dq_gate: stop the pipeline if any Silver quality check failed =====
spark.conf.set("fs.azure.account.key.stbharathlake01.dfs.core.windows.net",
               dbutils.secrets.get("project-scope", "lake-key"))
silver = "abfss://silver@stbharathlake01.dfs.core.windows.net"
 
r = spark.read.format("delta").load(f"{silver}/dq_report")
display(r.groupBy("status").count())
 
fails = r.filter("status = 'FAIL'")
n = fails.count()
if n > 0:
    display(fails)
    raise Exception(f"DQ gate failed: {n} check(s) failed")   # makes the ADF activity fail
print("DQ gate passed")

# COMMAND ----------

