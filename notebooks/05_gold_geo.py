# Databricks notebook source
# MAGIC %md
# MAGIC ## 05 · Gold — dimensión geoespacial de turbinas
# MAGIC Con las funciones nativas **H3** y **ST_** de Databricks SQL: celda H3 (resolución 8), distancia al vecino más cercano y distancia al centroide del parque. También exporta un **GeoJSON** (`gold.exports`) que se dibuja en cualquier visor GIS.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_turbine AS
WITH t AS (SELECT * FROM {catalog}.silver.turbines),
nn AS (  -- vecino más cercano (m): distancia geodésica entre turbinas
  SELECT a.turbine_id, MIN(st_distancesphere(st_point(a.lon, a.lat), st_point(b.lon, b.lat))) AS nn_m
  FROM t a JOIN t b ON a.turbine_id <> b.turbine_id GROUP BY a.turbine_id),
c AS (SELECT AVG(lon) AS clon, AVG(lat) AS clat FROM t)
SELECT t.turbine_id, t.model, t.rated_kw, t.hub_height_m, t.lat, t.lon, t.row_from_coast, t.commissioned,
       h3_longlatash3string(t.lon, t.lat, 8) AS h3_res8,
       round(nn.nn_m, 1) AS vecino_mas_cercano_m,
       round(st_distancesphere(st_point(t.lon, t.lat), st_point(c.clon, c.clat)), 1) AS dist_centroide_m
FROM t JOIN nn USING (turbine_id) CROSS JOIN c""")
display(spark.table(f"{catalog}.gold.dim_turbine").orderBy("turbine_id"))

# COMMAND ----------
import json
feats = [{"type": "Feature", "geometry": {"type": "Point", "coordinates": [r.lon, r.lat]},
          "properties": {"turbine_id": r.turbine_id, "model": r.model, "h3_res8": r.h3_res8, "fila": r.row_from_coast}}
         for r in spark.table(f"{catalog}.gold.dim_turbine").orderBy("turbine_id").collect()]
dbutils.fs.put(f"/Volumes/{catalog}/gold/exports/turbines.geojson", json.dumps({"type": "FeatureCollection", "features": feats}), True)
print("GeoJSON exportado:", len(feats), "turbinas")
