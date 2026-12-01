# Databricks notebook source
# MAGIC %md
# MAGIC ## utilities — variables y funciones compartidas
# MAGIC Todos los notebooks hacen `%run ./utilities`. El catálogo llega como parámetro: cada entorno del bundle (`dev`, `prod`) envía el suyo.

# COMMAND ----------
dbutils.widgets.text("catalog", "windlh", "Catálogo")  # parámetro: el job de cada entorno envía su catálogo
catalog = dbutils.widgets.get("catalog")
landing_root = f"/Volumes/{catalog}/landing/raw"  # Volume donde llegan los archivos (CSV y PDF)
RATED_KW = 3450.0  # potencia nominal de cada aerogenerador (GW-3450)
spark.sql(f"USE CATALOG {catalog}")
print("catalog:", catalog, "| landing:", landing_root)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Registro de cargas
# MAGIC Cada `MERGE` anota cuántas filas insertó y actualizó en `gold.load_log`. El historial de Delta se recorta con el tiempo; este registro no. La validación lo lee para demostrar que una segunda ejecución del mismo lote inserta 0 y actualiza 0.

# COMMAND ----------
def anotar_merge(tabla: str, modo: str):
    """Copia al registro las métricas del último MERGE de `tabla` (las lee del historial de Delta)."""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.load_log
                  (tabla STRING, modo STRING, momento TIMESTAMP, insertadas BIGINT, actualizadas BIGINT, filas_tabla BIGINT)""")
    h = spark.sql(f"DESCRIBE HISTORY {catalog}.{tabla}").filter("operation = 'MERGE'").orderBy("version", ascending=False).first()
    m = h["operationMetrics"]
    ins, upd = int(m.get("numTargetRowsInserted") or 0), int(m.get("numTargetRowsUpdated") or 0)
    filas = spark.table(f"{catalog}.{tabla}").count()
    spark.sql(f"INSERT INTO {catalog}.gold.load_log VALUES ('{tabla}', '{modo}', current_timestamp(), {ins}, {upd}, {filas})")
    print(f"MERGE {tabla} [{modo}]: insertadas={ins} actualizadas={upd} filas={filas}")
    return ins, upd
