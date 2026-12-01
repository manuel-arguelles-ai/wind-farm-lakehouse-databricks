# Databricks notebook source
# MAGIC %md
# MAGIC ## 02 · Silver — SCADA limpio, cuarentena y MERGE
# MAGIC Reglas explícitas (cada una la verifica `qa/oraculo.py` por separado):
# MAGIC
# MAGIC | # | Regla | Destino |
# MAGIC |---|---|---|
# MAGIC | 1 | Duplicado exacto de la fila cruda | se elimina |
# MAGIC | 2 | `turbine_id` fuera del maestro | cuarentena `turbina_desconocida` |
# MAGIC | 3 | Fecha ilegible (se prueban 3 formatos) | cuarentena `fecha_invalida` |
# MAGIC | 4 | Potencia nula | cuarentena `potencia_nula` |
# MAGIC | 5 | Potencia < −50 kW | cuarentena `potencia_imposible` |
# MAGIC | 6 | −50 ≤ potencia < 0 | se corrige a 0 (autoconsumo en parada) |
# MAGIC | 7 | Viento = −9999 | NULL + marca `viento_faltante` (la fila se conserva) |
# MAGIC
# MAGIC Lo limpio entra a `silver.scada` con **MERGE por (turbine_id, ts_utc)**: una lectura corregida actualiza, una nueva inserta, una repetida no hace nada.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
dbutils.widgets.dropdown("load_mode", "initial", ["initial", "incremental"], "Modo de carga")
load_mode = dbutils.widgets.get("load_mode")
from pyspark.sql import functions as F
from delta.tables import DeltaTable

raw_cols = ["turbine_id", "ts", "wind_speed", "wind_dir", "power_kw", "status"]
raw = spark.table(f"{catalog}.bronze.staging_scada").select(*raw_cols).dropDuplicates()  # regla 1
n_bronze = spark.table(f"{catalog}.bronze.staging_scada").count()
print("filas del lote:", n_bronze, "| tras quitar duplicados exactos:", raw.count())

# COMMAND ----------
turbinas = spark.table(f"{catalog}.silver.turbines").select("turbine_id").withColumn("_ok", F.lit(True))
ts_utc = F.coalesce(F.try_to_timestamp("ts", F.lit("yyyy-MM-dd HH:mm:ss")), F.try_to_timestamp("ts", F.lit("dd/MM/yyyy HH:mm")),
                    F.try_to_timestamp("ts", F.lit("yyyyMMddHHmm")))
t = (raw.withColumn("turbine_id", F.trim("turbine_id")).join(turbinas, "turbine_id", "left")
        .withColumn("ts_utc", ts_utc).withColumn("power", F.expr("try_cast(power_kw AS DOUBLE)")).withColumn("wind", F.expr("try_cast(wind_speed AS DOUBLE)"))
        .withColumn("motivo", F.when(F.col("_ok").isNull(), "turbina_desconocida").when(F.col("ts_utc").isNull(), "fecha_invalida")
                    .when(F.col("power").isNull(), "potencia_nula").when(F.col("power") < -50, "potencia_imposible")))

quarantine = t.filter("motivo IS NOT NULL").select("turbine_id", "ts", "wind_speed", "power_kw", "status", "motivo").withColumn("load_mode", F.lit(load_mode))
qt = f"{catalog}.silver.scada_quarantine"
spark.sql(f"CREATE TABLE IF NOT EXISTS {qt} (turbine_id STRING, ts STRING, wind_speed STRING, power_kw STRING, status STRING, motivo STRING, load_mode STRING)")
spark.sql(f"DELETE FROM {qt} WHERE load_mode = '{load_mode}'")  # reejecutar el mismo modo no duplica la cuarentena
quarantine.write.mode("append").saveAsTable(qt)

clean = (t.filter("motivo IS NULL")
         .select("turbine_id", "ts_utc",
                 F.when(F.col("wind") == -9999, None).otherwise(F.col("wind")).alias("wind_speed"),
                 F.col("wind_dir").cast("double").alias("wind_dir"),
                 F.greatest(F.col("power"), F.lit(0.0)).alias("power_kw"),  # regla 6
                 F.upper(F.trim("status")).alias("status"),
                 (F.col("wind") == -9999).alias("viento_faltante"))  # regla 7
         .dropDuplicates(["turbine_id", "ts_utc"]))
display(quarantine.groupBy("motivo").count())

# COMMAND ----------
# MAGIC %md
# MAGIC ### MERGE a `silver.scada`
# MAGIC La condición `WHEN MATCHED AND <algo cambió>` hace que reprocesar el mismo lote **actualice 0 filas**: sin ella, Delta contaría como actualizadas filas idénticas.

# COMMAND ----------
tgt = f"{catalog}.silver.scada"
if not spark.catalog.tableExists(tgt):
    clean.limit(0).write.saveAsTable(tgt)
cambio = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in ["wind_speed", "wind_dir", "power_kw", "status", "viento_faltante"])
(DeltaTable.forName(spark, tgt).alias("t").merge(clean.alias("s"), "t.turbine_id = s.turbine_id AND t.ts_utc = s.ts_utc")
 .whenMatchedUpdateAll(condition=cambio).whenNotMatchedInsertAll().execute())
anotar_merge("silver.scada", load_mode)
