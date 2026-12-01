# Databricks notebook source
# MAGIC %md
# MAGIC ## run_all — todo el pipeline en orden (alternativa al job)
# MAGIC Ejecuta los notebooks en secuencia con `dbutils.notebook.run`. Útil para correr el demo desde un notebook; en producción usa el job del bundle.

# COMMAND ----------
dbutils.widgets.text("catalog", "windlh", "Catálogo")
c = dbutils.widgets.get("catalog")
pasos = [("00_setup_catalog", {}), ("01_bronze_load", {"source": "turbines", "load_mode": "initial"}),
         ("01_bronze_load", {"source": "nwp", "load_mode": "initial"}), ("01_bronze_load", {"source": "scada", "load_mode": "initial"}),
         ("03_silver_turbines_nwp", {"load_mode": "initial"}), ("02_silver_scada", {"load_mode": "initial"}),
         ("04_docs_ai_extraction", {}), ("05_gold_geo", {}), ("06_gold_fact_power", {}), ("98_validacion", {"fase": "tras_initial"}),
         ("01_bronze_load", {"source": "scada", "load_mode": "incremental"}), ("01_bronze_load", {"source": "nwp", "load_mode": "incremental"}),
         ("03_silver_turbines_nwp", {"load_mode": "incremental"}), ("02_silver_scada", {"load_mode": "incremental"}),
         ("02_silver_scada", {"load_mode": "incremental"}),  # segunda pasada: debe insertar 0 y actualizar 0
         ("06_gold_fact_power", {}), ("07_ml_forecast", {}), ("98_validacion", {"fase": "tras_incremental"})]
for nb, p in pasos:
    print("▶", nb, p)
    dbutils.notebook.run(f"./{nb}", 3600, {"catalog": c, **p})
