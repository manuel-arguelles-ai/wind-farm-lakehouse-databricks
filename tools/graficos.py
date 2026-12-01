"""Genera docs/img/{mapa-turbinas,pronostico,energia-diaria}.png desde las tablas Gold (vía SQL warehouse).
Uso: WAREHOUSE_ID=... DATABRICKS_PROFILE=pf CATALOG=windlh python tools/graficos.py"""
import json, os, subprocess
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

P, W, C = os.environ.get("DATABRICKS_PROFILE", "pf"), os.environ["WAREHOUSE_ID"], os.environ.get("CATALOG", "windlh")
OUT = os.path.join(os.path.dirname(__file__), "..", "docs", "img")

def q(sql):
    r = json.loads(subprocess.run(["databricks", "-p", P, "api", "post", "/api/2.0/sql/statements", "--json",
        json.dumps({"warehouse_id": W, "statement": sql, "wait_timeout": "50s"})], capture_output=True, text=True, check=True).stdout)
    cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
    df = pd.DataFrame(r["result"]["data_array"], columns=cols)
    for c in df.columns:  # convierte a número solo las columnas que lo son (fechas y textos se quedan)
        try:
            df[c] = pd.to_numeric(df[c])
        except (ValueError, TypeError):
            pass
    return df

plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})

m = q(f"SELECT d.turbine_id, d.lat, d.lon, d.row_from_coast, sum(k.energia_mwh)/sum(k.horas)*1000/3450 AS fc FROM {C}.gold.dim_turbine d JOIN {C}.gold.kpi_turbine_daily k USING (turbine_id) GROUP BY ALL")
fig, ax = plt.subplots(figsize=(7.5, 4.6))
s = ax.scatter(m.lon, m.lat, c=m.fc * 100, s=260, cmap="viridis", edgecolor="white", linewidth=1.5)
for _, r in m.iterrows():
    ax.annotate(r.turbine_id[-2:], (r.lon, r.lat), ha="center", va="center", color="white", fontsize=8, weight="bold")
ax.annotate("viento dominante\n(del sur)", xy=(m.lon.mean(), m.lat.min() - 0.0012), xytext=(m.lon.mean(), m.lat.min() - 0.0045),
            ha="center", arrowprops=dict(arrowstyle="->"), fontsize=9)
ax.set_title("Pampa Alta · factor de capacidad por turbina\n(las filas del norte reciben menos viento: efecto estela)", fontsize=10)
ax.set_xlabel("longitud"); ax.set_ylabel("latitud"); fig.colorbar(s, label="factor de capacidad (%)")
fig.tight_layout(); fig.savefig(f"{OUT}/mapa-turbinas.png", dpi=160); plt.close(fig)

f = q(f"SELECT turbine_id, ts_utc, real_kw, pred_kw, persistencia_kw, fisico_kw FROM {C}.gold.forecast_backtest WHERE turbine_id = 'WTG-07' AND ventana = 4 ORDER BY ts_utc")
f["ts_utc"] = pd.to_datetime(f.ts_utc)
f = f.set_index("ts_utc").asfreq("h").reset_index()  # una hora excluida (sensor congelado o viento faltante) queda como hueco, no como línea recta
met = q(f"SELECT * FROM {C}.gold.forecast_metrics").set_index("metodo")
fig, ax = plt.subplots(figsize=(9, 4))
ax.plot(f.ts_utc, f.real_kw, color="#222", lw=2, label="real")
ax.plot(f.ts_utc, f.pred_kw, color="#0b7285", lw=1.8, label=f"modelo ML (MAE {met.loc['ml','mae_kw']:.0f} kW)")
ax.plot(f.ts_utc, f.fisico_kw, color="#7048e8", lw=1.2, ls="-.", label=f"físico: NWP + curva teórica ({met.loc['fisico','mae_kw']:.0f} kW)")
ax.plot(f.ts_utc, f.persistencia_kw, color="#e8590c", lw=1.2, ls="--", label=f"persistencia ({met.loc['persistencia','mae_kw']:.0f} kW)")
ax.set_ylabel("potencia (kW)")
ax.set_title("WTG-07 · última ventana de prueba (7 días no vistos en el entrenamiento)", fontsize=11)
ax.legend(frameon=False, ncol=2, loc="upper center", bbox_to_anchor=(0.5, -0.12), fontsize=9); fig.tight_layout(); fig.savefig(f"{OUT}/pronostico.png", dpi=160); plt.close(fig)

h = q(f"SELECT hora, mae_modelo_kw, mae_fisico_kw, mae_persistencia_kw FROM {C}.gold.forecast_metrics_por_hora ORDER BY hora")
fig, ax = plt.subplots(figsize=(9, 3.4))
ax.plot(h.hora, h.mae_persistencia_kw, color="#e8590c", ls="--", marker="o", ms=3, label="persistencia")
ax.plot(h.hora, h.mae_fisico_kw, color="#7048e8", ls="-.", marker="o", ms=3, label="físico")
ax.plot(h.hora, h.mae_modelo_kw, color="#0b7285", marker="o", ms=3, label="modelo ML")
ax.set_xlabel("hora del día (UTC)"); ax.set_ylabel("MAE (kW)"); ax.set_xticks(range(0, 24, 2))
ax.set_title("Error absoluto medio por hora del día (4 ventanas)", fontsize=11); ax.legend(frameon=False, ncol=3)
fig.tight_layout(); fig.savefig(f"{OUT}/mae-por-hora.png", dpi=160); plt.close(fig)

# MAE con intervalo de confianza (acumulado) y por ventana
v = q(f"SELECT * FROM {C}.gold.forecast_metrics_ventanas ORDER BY ventana")
fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.6), gridspec_kw=dict(width_ratios=[1, 1.5]))
orden, col = [("persistencia", "#e8590c"), ("fisico", "#7048e8"), ("ml", "#0b7285")], None
for i, (k, c) in enumerate(orden):
    r = met.loc[k]
    a1.bar(i, r.mae_kw, color=c, width=0.6, yerr=[[r.mae_kw - r.mae_ic95_bajo], [r.mae_ic95_alto - r.mae_kw]], capsize=5)
    a1.text(i, r.mae_ic95_alto + 12, f"{r.mae_kw:.0f}", ha="center", fontsize=9)
a1.set_xticks(range(3)); a1.set_xticklabels(["persistencia", "físico", "modelo ML"], fontsize=9); a1.set_ylabel("MAE (kW)")
a1.set_title("MAE acumulado e IC 95 %\n(bootstrap por días)", fontsize=10)
w = 0.27
for j, (k, c) in enumerate(orden):
    a2.bar(v.ventana + (j - 1) * w, v[f"mae_{k}_kw"], width=w, color=c, label=["persistencia", "físico", "modelo ML"][j])
a2.set_xticks(v.ventana); a2.set_xticklabels([f"V{int(x)}\n{str(c)[5:10]}" for x, c in zip(v.ventana, v.corte)], fontsize=8)
a2.set_title("MAE por ventana de 7 días (origen móvil)", fontsize=10); a2.legend(frameon=False, fontsize=8, ncol=3, loc="upper center", bbox_to_anchor=(0.5, -0.2))
fig.tight_layout(); fig.savefig(f"{OUT}/metricas-ic-ventanas.png", dpi=160); plt.close(fig)

k = q(f"SELECT fecha, sum(energia_mwh) AS mwh, 100*avg(disponibilidad) AS disp FROM {C}.gold.kpi_turbine_daily GROUP BY fecha ORDER BY fecha")
k["fecha"] = pd.to_datetime(k.fecha)
fig, ax = plt.subplots(figsize=(9, 3.6))
ax.bar(k.fecha, k.mwh, color="#0b7285", width=0.85); ax.set_ylabel("energía diaria de la flota (MWh)")
ax2 = ax.twinx(); ax2.plot(k.fecha, k.disp, color="#e8590c", lw=1.6); ax2.set_ylim(90, 100.5); ax2.set_ylabel("disponibilidad (%)", color="#e8590c")
import matplotlib.dates as mdates
ax.xaxis.set_major_locator(mdates.MonthLocator()); ax.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
ax.axvline(pd.Timestamp("2026-04-16"), color="#777", ls=":"); ax.text(pd.Timestamp("2026-04-15"), ax.get_ylim()[1] * 0.99, "lote incremental →", ha="right", va="top", fontsize=9, color="#333", bbox=dict(fc="white", ec="none", pad=1.5))
ax.set_title("Energía y disponibilidad diarias (Gold)"); fig.tight_layout(); fig.savefig(f"{OUT}/energia-diaria.png", dpi=160); plt.close(fig)

# Calidad: reglas de contrato evaluadas por tabla y distribución de `status` en cada lote (perfilamiento)
dq = q(f"SELECT contrato, fase, count(*) reglas, sum(filas_violan) violan FROM {C}.gold.dq_resultados GROUP BY ALL")
cat = q(f"SELECT fase, valor, pct FROM {C}.gold.perfil_categorias WHERE columna = 'status' AND clase = 'valor'")
fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.6), gridspec_kw=dict(width_ratios=[1.2, 1]))
ult = dq[dq.fase == "tras_incremental"].sort_values("contrato")
a1.barh([c.split(".", 1)[1] for c in ult.contrato], ult.reglas, color="#2e8b57")
for i, (r, v) in enumerate(zip(ult.reglas, ult.violan)):
    a1.text(r + 0.4, i, f"{int(r)} reglas · {int(v)} filas que violan", va="center", fontsize=9)
a1.set_xlim(0, ult.reglas.max() * 1.9); a1.set_xlabel("reglas del contrato evaluadas")
a1.set_title("Contratos de datos: 0 filas que violan", fontsize=10)
vals = ["RUN", "CURT", "MAINT", "STOP"]; w = 0.38
for j, (fase, col, lab) in enumerate((("tras_initial", "#868e96", "lote inicial"), ("tras_incremental", "#0b7285", "lote incremental"))):
    d = cat[cat.fase == fase].set_index("valor").pct.reindex(vals).fillna(0)
    a2.bar([i + (j - 0.5) * w for i in range(len(vals))], d.values, width=w, color=col, label=lab)
a2.set_xticks(range(len(vals))); a2.set_xticklabels(vals); a2.set_yscale("symlog", linthresh=0.1); a2.set_ylabel("% de filas (escala log)")
a2.annotate("STOP: valor nuevo\n(alerta de deriva)", xy=(3.2, 0.0138), xytext=(1.9, 8), fontsize=9, arrowprops=dict(arrowstyle="->"))
a2.set_title("Perfilamiento: valores de status por lote", fontsize=10); a2.legend(frameon=False, fontsize=8)
fig.tight_layout(); fig.savefig(f"{OUT}/calidad-resumen.png", dpi=160); plt.close(fig)
print("ok")
