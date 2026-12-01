# Databricks notebook source
# MAGIC %md
# MAGIC ## 04 · Procesamiento documental con IA generativa
# MAGIC Los informes de mantenimiento llegan como **PDF de texto libre**. Dos pasos, ambos en SQL sobre el Volume:
# MAGIC
# MAGIC 1. `ai_parse_document` convierte cada PDF en texto.
# MAGIC 2. `ai_query` (modelo de código abierto servido por Databricks) extrae campos con **esquema JSON obligatorio**.
# MAGIC
# MAGIC El resultado va a `silver.maintenance_events`. La calidad no se asume: el notebook 98 la mide contra la verdad del generador (`data/verdad/events_truth.csv`) y el job falla si baja del umbral.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
dbutils.widgets.text("modelo", "databricks-meta-llama-3-3-70b-instruct", "Modelo (serving endpoint)")
modelo = dbutils.widgets.get("modelo")
from pyspark.sql import functions as F

texto = spark.sql(f"""
  SELECT regexp_extract(path, '([^/]+)\\\\.pdf$', 1) AS archivo, path,
         concat_ws('\\n', transform(variant_get(ai_parse_document(content), '$.document.elements', 'array<variant>'),
                                   e -> variant_get(e, '$.content', 'string'))) AS texto
  FROM read_files('{landing_root}/initial/reports', format => 'binaryFile')""")
texto.write.mode("overwrite").saveAsTable(f"{catalog}.silver.maintenance_reports")
display(spark.table(f"{catalog}.silver.maintenance_reports").limit(2))

# COMMAND ----------
# MAGIC %md
# MAGIC ### Extracción estructurada
# MAGIC El prompt fija el vocabulario (componentes y severidades) y pide `null` si el dato no está: se prefiere un campo vacío a uno inventado.

# COMMAND ----------
PROMPT = """Extrae del informe de mantenimiento los campos pedidos. Responde SOLO con el JSON. Si un dato no aparece, usa null.
- turbine_id: formato WTG-NN
- fecha_inicio: AAAA-MM-DD
- hora_inicio: entero 0-23
- componente: uno de caja_multiplicadora, rodamiento_generador, sistema_pitch, anemometro, convertidor, sistema_yaw
- severidad: baja, media o alta
- horas_parada: entero
- requiere_repuesto: true o false
Informe:
"""
RESP = """{"type":"json_schema","json_schema":{"name":"informe","strict":true,"schema":{"type":"object","properties":{
 "turbine_id":{"type":["string","null"]},"fecha_inicio":{"type":["string","null"]},"hora_inicio":{"type":["integer","null"]},
 "componente":{"type":["string","null"]},"severidad":{"type":["string","null"]},"horas_parada":{"type":["integer","null"]},
 "requiere_repuesto":{"type":["boolean","null"]}},
 "required":["turbine_id","fecha_inicio","hora_inicio","componente","severidad","horas_parada","requiere_repuesto"],"additionalProperties":false}}}"""
ext = spark.sql(f"""
  SELECT archivo, from_json(ai_query('{modelo}', concat('{PROMPT}', texto), responseFormat => '{RESP}'),
         'turbine_id STRING, fecha_inicio STRING, hora_inicio INT, componente STRING, severidad STRING, horas_parada INT, requiere_repuesto BOOLEAN') AS j
  FROM {catalog}.silver.maintenance_reports""").select("archivo", "j.*").withColumn("modelo", F.lit(modelo)).withColumn("extraido_en", F.current_timestamp())
ext.write.mode("overwrite").saveAsTable(f"{catalog}.silver.maintenance_events")
display(spark.table(f"{catalog}.silver.maintenance_events"))
