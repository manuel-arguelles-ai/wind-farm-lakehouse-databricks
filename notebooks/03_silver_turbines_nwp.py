# Databricks notebook source
# MAGIC %md
# MAGIC ## 03 · Silver — maestro de turbinas y pronóstico NWP
# MAGIC Tipa el maestro de aerogeneradores (coordenadas, altura, modelo) y el pronóstico numérico del viento del sitio. El NWP es la entrada clave del modelo de predicción (notebook 07) y se integra con `MERGE` por hora.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
dbutils.widgets.dropdown("load_mode", "initial", ["initial", "incremental"], "Modo de carga")
load_mode = dbutils.widgets.get("load_mode")
from pyspark.sql import functions as F
from delta.tables import DeltaTable

if load_mode == "initial":  # el maestro solo llega en la carga inicial
    (spark.table(f"{catalog}.bronze.staging_turbines")
     .select("turbine_id", "model", F.col("rated_kw").cast("double"), F.col("hub_height_m").cast("int"),
             F.col("lat").cast("double"), F.col("lon").cast("double"), F.col("row_from_coast").cast("int"),
             F.to_date("commissioned").alias("commissioned"))
     .write.mode("overwrite").saveAsTable(f"{catalog}.silver.turbines"))

nwp = (spark.table(f"{catalog}.bronze.staging_nwp").select(F.to_timestamp("ts", "yyyy-MM-dd HH:mm:ss").alias("ts_utc"),
       F.col("nwp_wind_speed").cast("double").alias("nwp_wind_speed")).dropDuplicates(["ts_utc"]))
tgt = f"{catalog}.silver.nwp"
if not spark.catalog.tableExists(tgt):
    nwp.limit(0).write.saveAsTable(tgt)
(DeltaTable.forName(spark, tgt).alias("t").merge(nwp.alias("s"), "t.ts_utc = s.ts_utc")
 .whenMatchedUpdateAll(condition="NOT (t.nwp_wind_speed <=> s.nwp_wind_speed)").whenNotMatchedInsertAll().execute())
anotar_merge("silver.nwp", load_mode)
