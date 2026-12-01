# Databricks notebook source
# MAGIC %md
# MAGIC ## 07 · Modelo predictivo — potencia a 24 horas (serie temporal)
# MAGIC Predice la potencia de cada turbina **24 horas adelante** a partir de:
# MAGIC - el pronóstico NWP del viento para la hora objetivo (y su cuadrado y cubo: la curva de potencia es cúbica),
# MAGIC - la hora del día (seno/coseno),
# MAGIC - la potencia observada 24 y 48 horas antes de la hora objetivo y el promedio del día anterior (todo lo que se sabe al momento de pronosticar),
# MAGIC - la fila de la turbina respecto a la costa (efecto estela).
# MAGIC
# MAGIC **Datos faltantes:** una lectura en cuarentena deja un hueco en los rezagos. El modelo (`HistGradientBoostingRegressor`) admite valores nulos de forma nativa, así que esas horas **se pronostican igual**, con los rezagos que existan; el promedio del día anterior se calcula con al menos 12 de 24 horas. Las únicas horas que se excluyen son las del propio sensor congelado o con viento faltante.
# MAGIC
# MAGIC **Tres métodos, mismas horas.** El modelo de ML se compara con dos referencias:
# MAGIC - **Persistencia**: la potencia de ayer a la misma hora. No usa el pronóstico de viento, así que es una referencia débil.
# MAGIC - **Modelo físico**: el pronóstico NWP pasado por la curva de potencia teórica del aerogenerador (arranque 3 m/s, nominal 12 m/s, corte 25 m/s). Es la referencia que un modelo de ML debe superar para justificar su existencia: usa el mismo viento pronosticado, pero sin aprender nada de los datos.
# MAGIC
# MAGIC Las comparaciones se hacen **sobre las mismas horas** (las que tienen la potencia de ayer); además se informa cuántas horas más cubre el modelo.
# MAGIC
# MAGIC **Validación de origen móvil (*rolling-origin*).** En lugar de una sola ventana de prueba se usan **4 ventanas consecutivas de 7 días**: para cada una se reentrena con todo lo anterior y se evalúa en esos 7 días, sin mezclar pasado y futuro. Así se ve si el resultado depende de una semana afortunada.
# MAGIC
# MAGIC **Incertidumbre.** Las horas de un mismo día no son independientes, así que los intervalos de confianza del 95 % se calculan con *bootstrap por bloques de días*: se remuestrean días completos (2 000 veces), no horas sueltas. Se reportan para el MAE de cada método y para la **diferencia** entre métodos; si el intervalo de la diferencia no contiene 0, la ventaja es estadísticamente distinguible.
# MAGIC
# MAGIC **Métricas** (en kW salvo las normalizadas): MAE, RMSE, sesgo (error medio con signo), nMAE y nRMSE (error ÷ capacidad instalada, estándar en eólica), mejora (*skill*) sobre cada referencia y el MAE por hora del día. Se registran en MLflow, junto con el modelo en Unity Catalog.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
import mlflow, numpy as np, pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

fh = spark.sql(f"""
  SELECT f.turbine_id, f.ts_utc, f.power_kw, f.sensor_congelado, f.viento_faltante, d.row_from_coast, n.nwp_wind_speed
  FROM {catalog}.gold.fact_power_hourly f JOIN {catalog}.gold.dim_turbine d USING (turbine_id)
  JOIN {catalog}.silver.nwp n USING (ts_utc)""").toPandas().sort_values(["turbine_id", "ts_utc"])

def features(g: pd.DataFrame) -> pd.DataFrame:
    g = g.set_index("ts_utc").asfreq("h")  # las horas ausentes quedan como NaN, no desaparecen del eje temporal
    out = pd.DataFrame(index=g.index)
    out["nwp"], out["nwp2"], out["nwp3"] = g.nwp_wind_speed, g.nwp_wind_speed ** 2, g.nwp_wind_speed ** 3
    h = out.index.hour
    out["h_sin"], out["h_cos"] = np.sin(2 * np.pi * h / 24), np.cos(2 * np.pi * h / 24)
    out["p_lag24"], out["p_lag48"] = g.power_kw.shift(24), g.power_kw.shift(48)
    out["p_media_dia_previo"] = g.power_kw.shift(24).rolling(24, min_periods=12).mean()  # tolera huecos
    out["fila"] = g.row_from_coast.ffill()
    out["y"] = g.power_kw
    out["valido"] = (~g.sensor_congelado.fillna(True).astype(bool)) & (~g.viento_faltante.fillna(True).astype(bool))
    out["turbine_id"] = g.turbine_id.ffill()
    return out.reset_index()

df = pd.concat([features(g) for _, g in fh.groupby("turbine_id")]).dropna(subset=["nwp", "y"])  # solo se exige lo imprescindible
df = df[df.valido].copy()
CUT_IN, RATED_V, CUT_OUT = 3.0, 12.0, 25.0  # curva de potencia teórica (ficha del fabricante)

def curva_teorica(v):
    v = np.asarray(v, dtype=float)
    p = np.zeros_like(v)
    r = (v >= CUT_IN) & (v < RATED_V)
    p[r] = RATED_KW * (v[r] ** 3 - CUT_IN ** 3) / (RATED_V ** 3 - CUT_IN ** 3)
    p[(v >= RATED_V) & (v <= CUT_OUT)] = RATED_KW
    return p

df["fisico"] = curva_teorica(df.nwp)
X = ["nwp", "nwp2", "nwp3", "h_sin", "h_cos", "p_lag24", "p_lag48", "p_media_dia_previo", "fila"]
N_FOLDS, DIAS = 4, 7
fin = df.ts_utc.max()
cortes = [fin - pd.Timedelta(days=DIAS * k) for k in range(N_FOLDS, 0, -1)]  # origen de cada ventana; la última es la de siempre
print(f"{len(df)} filas útiles | {N_FOLDS} ventanas de {DIAS} días | orígenes: {[str(c) for c in cortes]}")

# COMMAND ----------
mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(f"/Shared/{catalog}_power_forecast")

def entrenar(train):
    return HistGradientBoostingRegressor(max_iter=300, learning_rate=0.08, random_state=42).fit(train[X], train.y)

pred = []
with mlflow.start_run(run_name="hgb_24h_rolling_origin") as run:
    for k, corte in enumerate(cortes, 1):
        train = df[df.ts_utc <= corte]
        test = df[(df.ts_utc > corte) & (df.ts_utc <= corte + pd.Timedelta(days=DIAS))]
        model = entrenar(train)
        pred.append(test.assign(ml=np.clip(model.predict(test[X]), 0, RATED_KW), ventana=k, corte=str(corte), n_train=len(train)))
    bt = pd.concat(pred)
    comp = bt.dropna(subset=["p_lag24"]).copy()          # horas donde existen los tres métodos: comparación justa
    comp["persistencia"] = comp.p_lag24
    METODOS = {"ml": "ml", "fisico": "fisico", "persistencia": "persistencia"}
    for k in METODOS: comp[f"e_{k}"] = comp[k] - comp.y
    comp["dia"] = comp.ts_utc.dt.floor("D")

# COMMAND ----------
# Métricas por método (acumuladas en las 4 ventanas) e intervalos de confianza por bootstrap de días
rng = np.random.default_rng(42)
dias = comp.dia.unique()
por_dia = comp.groupby("dia").agg(**{f"sa_{k}": (f"e_{k}", lambda e: e.abs().sum()) for k in METODOS},
                                  **{f"s2_{k}": (f"e_{k}", lambda e: (e ** 2).sum()) for k in METODOS}, n=("y", "size"))
idx = rng.integers(0, len(por_dia), size=(2000, len(por_dia)))   # remuestreo de días completos
n_d = por_dia.n.to_numpy()
def boot(col_a, col_b=None):
    a = por_dia[col_a].to_numpy()[idx].sum(1) / n_d[idx].sum(1)
    if col_b is None: return a
    return a - por_dia[col_b].to_numpy()[idx].sum(1) / n_d[idx].sum(1)
ic = lambda v: (float(np.percentile(v, 2.5)), float(np.percentile(v, 97.5)))

filas = []
for k in METODOS:
    e = comp[f"e_{k}"]
    lo, hi = ic(boot(f"sa_{k}"))
    filas.append(dict(metodo=k, mae_kw=float(e.abs().mean()), mae_ic95_bajo=lo, mae_ic95_alto=hi,
                      rmse_kw=float(np.sqrt((e ** 2).mean())), sesgo_kw=float(e.mean()),
                      nmae_pct=100 * float(e.abs().mean()) / RATED_KW, nrmse_pct=100 * float(np.sqrt((e ** 2).mean())) / RATED_KW))
met = pd.DataFrame(filas).set_index("metodo")
for ref in ["persistencia", "fisico"]:
    met[f"skill_mae_vs_{ref}"] = 1 - met.mae_kw / met.loc[ref, "mae_kw"]
    met[f"skill_rmse_vs_{ref}"] = 1 - met.rmse_kw / met.loc[ref, "rmse_kw"]
met = met.reset_index()
met["n_comparables"], met["n_dias"] = len(comp), len(dias)

# Diferencia de MAE (modelo − referencia) con su intervalo: negativa = el modelo se equivoca menos
difs = []
for ref in ["persistencia", "fisico"]:
    d = boot("sa_ml", f"sa_{ref}")
    lo, hi = ic(d)
    difs.append(dict(comparacion=f"ml_vs_{ref}", dif_mae_kw=float(comp.e_ml.abs().mean() - comp[f"e_{ref}"].abs().mean()),
                     ic95_bajo=lo, ic95_alto=hi, distinguible_de_cero=bool(hi < 0 or lo > 0)))
difs = pd.DataFrame(difs)

# Por ventana: ¿el resultado es estable semana a semana?
filas_v = []
for (k_v, corte_v), g in comp.groupby(["ventana", "corte"]):
    filas_v.append({"ventana": k_v, "corte": corte_v,
                    **{f"mae_{k}_kw": float(g[f"e_{k}"].abs().mean()) for k in METODOS},
                    **{f"rmse_{k}_kw": float(np.sqrt((g[f"e_{k}"] ** 2).mean())) for k in METODOS},
                    "n_comparables": len(g), "n_train": int(g.n_train.iloc[0])})
v = pd.DataFrame(filas_v)
v["skill_mae_vs_persistencia"] = 1 - v.mae_ml_kw / v.mae_persistencia_kw
v["skill_mae_vs_fisico"] = 1 - v.mae_ml_kw / v.mae_fisico_kw

m = {f"{r.metodo}_{c}": float(r[c]) for _, r in met.iterrows() for c in ["mae_kw", "rmse_kw", "sesgo_kw", "nmae_pct", "nrmse_pct"]}
m.update(skill_mae_vs_persistencia=float(met.set_index("metodo").loc["ml", "skill_mae_vs_persistencia"]),
         skill_mae_vs_fisico=float(met.set_index("metodo").loc["ml", "skill_mae_vs_fisico"]),
         n_comparables=len(comp), n_extra_cubiertas_por_el_modelo=len(bt) - len(comp))
with mlflow.start_run(run_id=run.info.run_id):
    mlflow.log_params({"modelo": "HistGradientBoostingRegressor", "horizonte_h": 24, "ventanas": N_FOLDS, "dias_por_ventana": DIAS, "n_train_ultima": int(v.n_train.iloc[-1])})
    mlflow.log_metrics(m)
    # el modelo que se registra es el de la última ventana, entrenado con todo lo anterior a los últimos 7 días
    modelo_final = entrenar(df[df.ts_utc <= cortes[-1]])
    info = mlflow.sklearn.log_model(modelo_final, "model", input_example=df[X].head(3), registered_model_name=f"{catalog}.ml.power_forecast_24h")
print(met.round(3).to_string()); print(difs.round(2).to_string()); print(v.round(3).to_string())

# COMMAND ----------
tabla = lambda pdf, nombre: spark.createDataFrame(pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.gold.{nombre}")
out = bt[["turbine_id", "ts_utc", "ventana", "y", "p_lag24", "fisico", "ml"]].rename(
    columns={"y": "real_kw", "p_lag24": "persistencia_kw", "fisico": "fisico_kw", "ml": "pred_kw"})
tabla(out, "forecast_backtest")
tabla(met.assign(run_id=run.info.run_id), "forecast_metrics")
tabla(difs, "forecast_comparacion")
tabla(v, "forecast_metrics_ventanas")
por_hora = (comp.assign(hora=comp.ts_utc.dt.hour).groupby("hora").agg(
    mae_modelo_kw=("e_ml", lambda e: e.abs().mean()), mae_fisico_kw=("e_fisico", lambda e: e.abs().mean()),
    mae_persistencia_kw=("e_persistencia", lambda e: e.abs().mean()), n=("y", "size")).reset_index())
tabla(por_hora, "forecast_metrics_por_hora")
display(spark.table(f"{catalog}.gold.forecast_metrics"))
