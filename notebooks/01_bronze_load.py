# Databricks notebook source
# MAGIC %md
# MAGIC ## 01 · Bronze — ingesta cruda con Auto Loader
# MAGIC Lee los CSV del Volume y los guarda como Delta **tal cual llegan** (todo como texto: Bronze no interpreta), con metadata de ingesta.
# MAGIC
# MAGIC - `source` = `scada` · `nwp` · `turbines`.
# MAGIC - `load_mode` = `initial` (histórico) o `incremental` (lote nuevo).
# MAGIC
# MAGIC Auto Loader **recuerda qué archivos ya cargó** (checkpoint): ejecutarlo otra vez no repite nada. La tabla `staging_<source>` guarda el lote del modo actual y es lo que Silver procesa.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
dbutils.widgets.dropdown("source", "scada", ["scada", "nwp", "turbines"], "Fuente")
dbutils.widgets.dropdown("load_mode", "initial", ["initial", "incremental"], "Modo de carga")
source, load_mode = dbutils.widgets.get("source"), dbutils.widgets.get("load_mode")
from pyspark.sql import functions as F

SCHEMAS = {  # todo STRING: los valores sucios (-9999, fechas en 3 formatos, espacios) se conservan para auditar
    "scada": "turbine_id STRING, ts STRING, wind_speed STRING, wind_dir STRING, power_kw STRING, status STRING",
    "nwp": "ts STRING, nwp_wind_speed STRING",
    "turbines": "turbine_id STRING, model STRING, rated_kw STRING, hub_height_m STRING, lat STRING, lon STRING, row_from_coast STRING, commissioned STRING",
}
path = f"{landing_root}/{load_mode}/{source}/"
ckpt = f"{landing_root}/_checkpoints/bronze_{load_mode}_{source}"
bronze, staging = f"{catalog}.bronze.{source}", f"{catalog}.bronze.staging_{source}"
print(path, "->", bronze)

# COMMAND ----------
df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("header", True)
      .option("rescuedDataColumn", "_rescued_data").schema(SCHEMAS[source]).load(path)
      .withColumn("read_timestamp", F.current_timestamp()).withColumn("load_mode", F.lit(load_mode))
      .select("*", "_metadata.file_name", "_metadata.file_size"))
(df.writeStream.option("checkpointLocation", ckpt).trigger(availableNow=True).toTable(bronze)).awaitTermination()

# COMMAND ----------
# La tabla de paso es siempre «todo lo que Bronze tiene de este modo»: reprocesarla es seguro porque Silver usa MERGE.
spark.sql(f"CREATE OR REPLACE TABLE {staging} AS SELECT * FROM {bronze} WHERE load_mode = '{load_mode}'")
print(f"bronze.{source}: {spark.table(bronze).count()} filas | staging ({load_mode}): {spark.table(staging).count()} filas")
