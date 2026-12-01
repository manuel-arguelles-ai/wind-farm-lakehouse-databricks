"""Oráculo independiente: recalcula las cifras de control SOLO con pandas, leyendo los CSV crudos.

No comparte código con los notebooks. Si ambos coinciden, la lógica de Spark está bien;
si difieren, el job de validación (notebook 98) falla.  Uso:  python qa/oraculo.py > qa/esperado.json
Reglas (idénticas a docs/DESIGN.md):
  1. Duplicado exacto de fila cruda -> se elimina (cuenta en `duplicados_exactos`).
  2. turbine_id fuera del maestro        -> cuarentena `turbina_desconocida`.
  3. fecha ilegible                      -> cuarentena `fecha_invalida`.
  4. potencia nula                       -> cuarentena `potencia_nula`.
  5. potencia < -50 kW                   -> cuarentena `potencia_imposible`.
  6. -50 <= potencia < 0                 -> 0 (autoconsumo en parada).
  7. viento = -9999                      -> NULL y marca `viento_faltante` (la fila se conserva).
  8. >= 6 horas seguidas con la misma potencia (0 < P < 99 % nominal) -> marca `sensor_congelado`, se excluye de la energía.
  9. Incremental: MERGE por (turbine_id, ts); misma llave = actualiza.
"""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
L = ROOT / "data" / "landing"
RATED = 3450.0


def parse_ts(s: pd.Series) -> pd.Series:
    a = pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S", errors="coerce")
    b = pd.to_datetime(s, format="%d/%m/%Y %H:%M", errors="coerce")
    c = pd.to_datetime(s, format="%Y%m%d%H%M", errors="coerce")
    return a.fillna(b).fillna(c)


def limpiar(raw: pd.DataFrame, turbinas: set[str]):
    q: dict[str, int] = {}
    n0 = len(raw)
    raw = raw.drop_duplicates()
    dup = n0 - len(raw)
    raw = raw.copy()
    raw["turbine_id"] = raw.turbine_id.str.strip()
    raw["ts_p"] = parse_ts(raw.ts.astype(str))
    reasons = pd.Series("", index=raw.index)
    reasons[~raw.turbine_id.isin(turbinas)] = "turbina_desconocida"
    reasons[(reasons == "") & raw.ts_p.isna()] = "fecha_invalida"
    reasons[(reasons == "") & raw.power_kw.isna()] = "potencia_nula"
    reasons[(reasons == "") & (raw.power_kw < -50)] = "potencia_imposible"
    for k, v in reasons[reasons != ""].value_counts().items():
        q[k] = int(v)
    ok = raw[reasons == ""].copy()
    ok["power_kw"] = ok.power_kw.clip(lower=0)
    ok["viento_faltante"] = ok.wind_speed == -9999
    ok.loc[ok.viento_faltante, "wind_speed"] = None
    ok["status"] = ok.status.str.strip().str.upper()
    ok = ok.rename(columns={"ts_p": "ts_utc"}).drop(columns="ts")
    return ok.drop_duplicates(["turbine_id", "ts_utc"], keep="last"), q, dup


def marcar_congelado(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["turbine_id", "ts_utc"]).reset_index(drop=True).copy()
    df["sensor_congelado"] = False
    hora = pd.Timedelta(hours=1)
    for _, g in df.groupby("turbine_id"):
        p = g.power_kw.values
        h = g.ts_utc.values
        idx = g.index.values
        i = 0
        while i < len(p):
            j = i
            while j + 1 < len(p) and p[j + 1] == p[i] and (h[j + 1] - h[j]) == hora.to_timedelta64():
                j += 1
            if j - i + 1 >= 6 and 0 < p[i] < 0.99 * RATED:
                df.loc[idx[i : j + 1], "sensor_congelado"] = True
            i = j + 1
    return df


def cifras(silver: pd.DataFrame, truth: pd.DataFrame) -> dict:
    util = silver[~silver.sensor_congelado]
    energia = util.power_kw.sum() / 1000.0                       # MWh (1 h por fila)
    cap = len(util) * RATED / 1000.0
    disp = (silver.status != "MAINT").mean()
    # conciliación informes vs SCADA: horas MAINT dentro de la ventana de cada parada
    ok = 0
    for _, e in truth.iterrows():
        t0 = pd.Timestamp(e.fecha_inicio) + pd.Timedelta(hours=int(e.hora_inicio))
        w = silver[(silver.turbine_id == e.turbine_id) & (silver.ts_utc >= t0) & (silver.ts_utc < t0 + pd.Timedelta(hours=int(e.horas_parada)))]
        if len(w) and abs((w.status == "MAINT").sum() - e.horas_parada) <= 2:
            ok += 1
    return dict(
        silver_scada_filas=int(len(silver)),
        filas_viento_faltante=int(silver.viento_faltante.sum()),
        filas_sensor_congelado=int(silver.sensor_congelado.sum()),
        energia_mwh=round(float(energia), 1),
        factor_capacidad_pct=round(float(energia / cap * 100), 2),
        disponibilidad_pct=round(float(disp * 100), 2),
        horas_mant=int((silver.status == "MAINT").sum()),
        eventos_conciliados=int(ok),
    )


def main() -> dict:
    turb = pd.read_csv(L / "initial/turbines/turbines.csv")
    truth = pd.read_csv(ROOT / "data/verdad/events_truth.csv")
    ids = set(turb.turbine_id)
    raw1 = pd.read_csv(L / "initial/scada/scada_initial.csv", dtype={"ts": str})
    s1, q1, d1 = limpiar(raw1, ids)
    out = {"turbinas": len(turb), "eventos_informes": len(truth)}
    s1c = marcar_congelado(s1)
    out["tras_initial"] = dict(bronze_scada_filas=len(raw1), duplicados_exactos=d1, cuarentena=q1, **cifras(s1c, truth))
    raw2 = pd.read_csv(L / "incremental/scada/scada_incremental.csv", dtype={"ts": str})
    s2, q2, d2 = limpiar(raw2, ids)
    llaves1 = set(zip(s1.turbine_id, s1.ts_utc))
    upd = sum((t, h) in llaves1 for t, h in zip(s2.turbine_id, s2.ts_utc))
    ins = len(s2) - upd
    merged = pd.concat([s1, s2]).drop_duplicates(["turbine_id", "ts_utc"], keep="last")
    mc = marcar_congelado(merged)
    out["tras_incremental"] = dict(
        bronze_scada_filas=len(raw1) + len(raw2), lote_filas=len(raw2), duplicados_exactos_lote=d2, cuarentena_lote=q2,
        merge_insertadas=ins, merge_actualizadas=upd, **cifras(mc, truth),
    )
    return out


if __name__ == "__main__":
    print(json.dumps(main(), indent=2, ensure_ascii=False))
