# Databricks notebook source
# MAGIC %md
# MAGIC ## 99 · Reset — deja el catálogo listo para repetir el demo
# MAGIC Borra las tablas de bronze/silver/gold y los *checkpoints* de Auto Loader; los archivos de `landing` se conservan. Solo toca el catálogo del parámetro `catalog`.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
for s in ["bronze", "silver", "gold"]:
    for r in spark.sql(f"SHOW TABLES IN {catalog}.{s}").collect():
        spark.sql(f"DROP TABLE IF EXISTS {catalog}.{s}.{r.tableName}")
dbutils.fs.rm(f"{landing_root}/_checkpoints", True)
print("reset listo:", catalog)
