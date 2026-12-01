# Databricks notebook source
# MAGIC %md
# MAGIC ## 98 · Validación — el job falla si una cifra no coincide con el oráculo
# MAGIC Compara tablas reales con `esperado.py` (generado desde `qa/oraculo.py`, un cálculo independiente en pandas). Además mide la **extracción con IA** contra la verdad de los informes, comprueba la capa de calidad (contratos, constraints de Delta, perfilamiento y deriva) y exige que el modelo de pronóstico gane a las líneas base.
# MAGIC Parámetro `fase`: `tras_initial` o `tras_incremental`.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
# MAGIC %run ./esperado

# COMMAND ----------
dbutils.widgets.dropdown("fase", "tras_initial", ["tras_initial", "tras_incremental"], "Fase")
fase = dbutils.widgets.get("fase")
E = ESPERADO[fase]
import json
res = []  # (comprobación, esperado, obtenido, ok)

def chk(nombre, esperado, obtenido, tol=0.0):
    ok = abs(float(esperado) - float(obtenido)) <= tol
    res.append((nombre, esperado, obtenido, ok))

def q(sql):
    return spark.sql(sql).first()[0]

modo = "initial" if fase == "tras_initial" else "incremental"
lote = spark.table(f"{catalog}.bronze.staging_scada")
chk("bronze.scada filas acumuladas", E["bronze_scada_filas"], q(f"SELECT count(*) FROM {catalog}.bronze.scada"))
quar = {r.motivo: r["count"] for r in spark.table(f"{catalog}.silver.scada_quarantine").filter(f"load_mode = '{modo}'").groupBy("motivo").count().collect()}
for motivo, n in E["cuarentena" if fase == "tras_initial" else "cuarentena_lote"].items():
    chk(f"cuarentena · {motivo}", n, quar.get(motivo, 0))
if fase == "tras_initial":
    chk("duplicados exactos eliminados", E["duplicados_exactos"], lote.count() - lote.select("turbine_id", "ts", "wind_speed", "wind_dir", "power_kw", "status").distinct().count())
else:
    log = spark.table(f"{catalog}.gold.load_log").filter("tabla = 'silver.scada' AND modo = 'incremental'").orderBy("momento").collect()
    chk("MERGE incremental · insertadas (1.ª pasada)", E["merge_insertadas"], log[0].insertadas)
    chk("MERGE incremental · actualizadas (1.ª pasada)", E["merge_actualizadas"], log[0].actualizadas)
    chk("MERGE idempotente · insertadas (2.ª pasada)", 0, log[-1].insertadas)
    chk("MERGE idempotente · actualizadas (2.ª pasada)", 0, log[-1].actualizadas)
    chk("lotes del MERGE registrados (≥ 2)", 1, int(len(log) >= 2))
chk("silver.scada filas", E["silver_scada_filas"], q(f"SELECT count(*) FROM {catalog}.silver.scada"))
chk("viento faltante", E["filas_viento_faltante"], q(f"SELECT sum(CAST(viento_faltante AS INT)) FROM {catalog}.gold.fact_power_hourly"))
chk("sensor congelado (filas)", E["filas_sensor_congelado"], q(f"SELECT sum(CAST(sensor_congelado AS INT)) FROM {catalog}.gold.fact_power_hourly"))
chk("energía MWh", E["energia_mwh"], q(f"SELECT sum(energia_kwh)/1000 FROM {catalog}.gold.fact_power_hourly"), tol=0.1)
chk("factor de capacidad %", E["factor_capacidad_pct"], q(f"SELECT 100*sum(energia_kwh)/(sum(CASE WHEN NOT sensor_congelado THEN 1 ELSE 0 END)*{RATED_KW}) FROM {catalog}.gold.fact_power_hourly"), tol=0.01)
chk("disponibilidad %", E["disponibilidad_pct"], q(f"SELECT 100*avg(CASE WHEN disponible THEN 1.0 ELSE 0 END) FROM {catalog}.gold.fact_power_hourly"), tol=0.01)
chk("horas en mantenimiento (SCADA)", E["horas_mant"], q(f"SELECT count(*) FROM {catalog}.gold.fact_power_hourly WHERE status = 'MAINT'"))
chk("eventos conciliados informe ↔ SCADA", E["eventos_conciliados"], q(f"SELECT count(*) FROM {catalog}.gold.event_reconciliation WHERE conciliado"))
chk("turbinas en el maestro", ESPERADO["turbinas"], q(f"SELECT count(*) FROM {catalog}.gold.dim_turbine"))

# --- calidad de la extracción con IA, contra la verdad de los informes ---
ev = {r.archivo.split("_")[0]: r for r in spark.table(f"{catalog}.silver.maintenance_events").collect()}
campos = ["turbine_id", "fecha_inicio", "hora_inicio", "componente", "severidad", "horas_parada", "requiere_repuesto"]
acierto = {c: 0 for c in campos}
for t in TRUTH_EVENTS:
    r = ev.get(t["event_id"])
    for c in campos:
        if r is not None and r[c] == t[c]:
            acierto[c] += 1
n = len(TRUTH_EVENTS)
chk("informes procesados", n, len(ev))
for c in campos:
    chk(f"extracción IA · {c} ≥ 90 %", 1, int(acierto[c] / n >= 0.9))
print({c: f"{acierto[c]}/{n}" for c in campos})

# --- calidad: contratos, constraints de Delta, perfilamiento y deriva (los produce el notebook 08) ---
dq = spark.table(f"{catalog}.gold.dq_resultados").filter(f"fase = '{fase}'")
chk("contratos · 4 contratos evaluados", 4, dq.select("contrato").distinct().count())
chk("contratos · reglas con violaciones", 0, dq.filter("NOT ok").count())
chk("contratos · filas que violan alguna regla", 0, dq.agg({"filas_violan": "sum"}).first()[0] or 0)
props = spark.sql(f"DESCRIBE DETAIL {catalog}.silver.scada").first()["properties"]
chk("constraints de Delta activos en silver.scada (≥ 7)", 1, int(sum(k.startswith("delta.constraints.") for k in props) >= 7))
n_antes = q(f"SELECT count(*) FROM {catalog}.silver.scada")
try:  # el motor debe rechazar una potencia negativa aunque el código de limpieza no la hubiera filtrado
    spark.sql(f"INSERT INTO {catalog}.silver.scada VALUES ('WTG-01', current_timestamp(), 5.0, 10.0, -1.0, 'RUN', false)")
    rechazada = 0
except Exception as e:
    rechazada = int("CONSTRAINT" in str(e).upper() or "CHECK" in str(e).upper())  # que sea por el constraint, no por otro error
chk("constraint · una potencia negativa es rechazada por Delta", 1, rechazada)
chk("constraint · la escritura rechazada no dejó filas", n_antes, q(f"SELECT count(*) FROM {catalog}.silver.scada"))
pc = spark.table(f"{catalog}.gold.perfil_columnas").filter(f"fase = '{fase}'")
chk("perfilamiento · columnas perfiladas (6 de SCADA + 2 de NWP)", 8, pc.count())
chk("perfilamiento · detecta el centinela −9999 (mínimo de wind_speed)", -9999, pc.filter("columna = 'wind_speed'").first().minimo)
st = pc.filter("columna = 'status'").first()
chk("perfilamiento · variantes crudas de status", 9 if fase == "tras_initial" else 10, st.distintos_crudos)
chk("perfilamiento · valores de status normalizados", 3 if fase == "tras_initial" else 4, st.distintos_normalizados)
if fase == "tras_incremental":
    dv = spark.table(f"{catalog}.gold.perfil_deriva")
    chk("deriva · métricas evaluadas", 1, int(dv.count() > 0))
    chk("deriva · detecta STOP como valor nuevo de status", 1, int(dv.filter("alerta AND columna = 'status' AND metrica = 'valor_nuevo' AND detalle LIKE '%STOP%'").count() == 1))
    chk("deriva · es la única alerta (viento y potencia sin cambio relevante)", 1, dv.filter("alerta").count())

if fase == "tras_incremental":
    met = {r.metodo: r for r in spark.table(f"{catalog}.gold.forecast_metrics").collect()}
    ml, fis, per = met["ml"], met["fisico"], met["persistencia"]
    cmp_ = {r.comparacion: r for r in spark.table(f"{catalog}.gold.forecast_comparacion").collect()}
    ven = spark.table(f"{catalog}.gold.forecast_metrics_ventanas").collect()
    chk("pronóstico: 4 ventanas de origen móvil", 4, len(ven))
    chk("pronóstico: MAE del modelo gana a persistencia (mejora ≥ 25 %)", 1, int(ml.skill_mae_vs_persistencia >= 0.25))
    chk("pronóstico: RMSE del modelo gana a persistencia (mejora ≥ 25 %)", 1, int(ml.skill_rmse_vs_persistencia >= 0.25))
    chk("pronóstico: el modelo gana también al modelo físico (MAE)", 1, int(ml.mae_kw < fis.mae_kw))
    chk("pronóstico: ventaja sobre el físico distinguible de 0 (IC 95 %)", 1, int(cmp_["ml_vs_fisico"].ic95_alto < 0))
    chk("pronóstico: ventaja sobre persistencia distinguible de 0 (IC 95 %)", 1, int(cmp_["ml_vs_persistencia"].ic95_alto < 0))
    chk("pronóstico: el modelo gana al físico en cada ventana", 4, sum(int(r.mae_ml_kw < r.mae_fisico_kw) for r in ven))
    chk("pronóstico: nMAE < 15 % de la capacidad", 1, int(ml.nmae_pct < 15))
    chk("pronóstico: RMSE ≥ MAE en los tres métodos", 3, sum(int(r.rmse_kw >= r.mae_kw) for r in (ml, fis, per)))
    chk("pronóstico: el IC del MAE contiene al MAE", 1, int(ml.mae_ic95_bajo <= ml.mae_kw <= ml.mae_ic95_alto))
    chk("pronóstico: cubre horas con historial incompleto", 1, int(spark.table(f"{catalog}.gold.forecast_backtest").filter("persistencia_kw IS NULL").count() > 0))
    chk("pronóstico: MAE por hora del día (24 horas)", 24, q(f"SELECT count(*) FROM {catalog}.gold.forecast_metrics_por_hora"))
    print(f"MAE ml {ml.mae_kw:.1f} [{ml.mae_ic95_bajo:.0f}–{ml.mae_ic95_alto:.0f}] | físico {fis.mae_kw:.1f} | persistencia {per.mae_kw:.1f} kW | "
          f"RMSE {ml.rmse_kw:.1f}/{fis.rmse_kw:.1f}/{per.rmse_kw:.1f} | nMAE {ml.nmae_pct:.2f} % | sesgo {ml.sesgo_kw:.1f} kW")

# COMMAND ----------
for nombre, esp, obt, ok in res:
    print(("✅" if ok else "❌"), f"{nombre}: esperado={esp} obtenido={obt}")
fallos = [r for r in res if not r[3]]
salida = json.dumps({"fase": fase, "comprobaciones": len(res), "fallos": len(fallos), "detalle": [dict(zip(["nombre", "esperado", "obtenido", "ok"], r)) for r in res]}, default=str)
if fallos:
    raise AssertionError(f"{len(fallos)} de {len(res)} comprobaciones fallaron: {[f[0] for f in fallos]}")
dbutils.notebook.exit(salida)
