# Databricks notebook source
# MAGIC %md
# MAGIC ## 06 · Gold — hechos de potencia, sensores congelados y conciliación
# MAGIC - `fact_power_hourly`: una fila por turbina-hora con energía (kWh), disponibilidad y marca `sensor_congelado` (regla 8: ≥ 6 horas con la misma potencia, 0 < P < 99 % nominal; técnica *gaps-and-islands* con ventanas).
# MAGIC - `kpi_turbine_daily`: energía, factor de capacidad y disponibilidad por turbina y día.
# MAGIC - `event_reconciliation`: cada parada que dicen los **informes PDF** (extraídos con IA) contra las horas `MAINT` que registró el **SCADA**.
# MAGIC
# MAGIC El hecho se reconstruye completo en cada corrida (no con MERGE): detectar un sensor congelado necesita mirar a través de la frontera entre lotes.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.fact_power_hourly AS
WITH s AS (
  SELECT *, lag(power_kw) OVER w AS p0, lag(ts_utc) OVER w AS t0 FROM {catalog}.silver.scada
  WINDOW w AS (PARTITION BY turbine_id ORDER BY ts_utc)),
r AS (SELECT *, sum(CASE WHEN p0 IS NULL OR power_kw <> p0 OR (unix_timestamp(ts_utc) - unix_timestamp(t0)) <> 3600 THEN 1 ELSE 0 END)
                OVER (PARTITION BY turbine_id ORDER BY ts_utc) AS isla FROM s),
f AS (SELECT *, count(*) OVER (PARTITION BY turbine_id, isla) AS largo FROM r)
SELECT turbine_id, ts_utc, CAST(ts_utc AS DATE) AS fecha, wind_speed, wind_dir, power_kw, status, viento_faltante,
       (largo >= 6 AND power_kw > 0 AND power_kw < 0.99 * {RATED_KW}) AS sensor_congelado,
       CASE WHEN largo >= 6 AND power_kw > 0 AND power_kw < 0.99 * {RATED_KW} THEN 0.0 ELSE power_kw END AS energia_kwh,
       (status <> 'MAINT') AS disponible
FROM f""")

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.kpi_turbine_daily AS
SELECT turbine_id, fecha, round(sum(energia_kwh)/1000, 2) AS energia_mwh,
       round(sum(energia_kwh) / (sum(CASE WHEN NOT sensor_congelado THEN 1 ELSE 0 END) * {RATED_KW}), 4) AS factor_capacidad,
       round(avg(CASE WHEN disponible THEN 1.0 ELSE 0.0 END), 4) AS disponibilidad, count(*) AS horas
FROM {catalog}.gold.fact_power_hourly GROUP BY turbine_id, fecha""")

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.event_reconciliation AS
WITH v AS (
  SELECT e.archivo, e.turbine_id, e.fecha_inicio, e.hora_inicio, e.componente, e.severidad, e.horas_parada AS horas_informe,
         to_timestamp(e.fecha_inicio) + make_interval(0, 0, 0, 0, e.hora_inicio, 0, 0) AS t0
  FROM {catalog}.silver.maintenance_events e),
w AS (
  SELECT v.*, count(f.ts_utc) AS filas_scada, coalesce(sum(CASE WHEN f.status = 'MAINT' THEN 1 ELSE 0 END), 0) AS horas_scada
  FROM v LEFT JOIN {catalog}.gold.fact_power_hourly f
    ON f.turbine_id = v.turbine_id AND f.ts_utc >= v.t0 AND f.ts_utc < v.t0 + make_interval(0, 0, 0, 0, 0, 0, v.horas_informe * 3600)
  GROUP BY ALL)
SELECT *, (filas_scada > 0 AND abs(horas_informe - horas_scada) <= 2) AS conciliado FROM w""")
display(spark.table(f"{catalog}.gold.event_reconciliation").orderBy("fecha_inicio"))
