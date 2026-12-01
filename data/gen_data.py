"""Generador de datos sintéticos y reproducibles (semilla fija) para el parque eólico «Pampa Alta».

Produce, bajo data/landing/:
  initial/turbines/turbines.csv            20 aerogeneradores con coordenadas
  initial/scada/scada_initial.csv          SCADA horario, 1-ene a 15-abr-2026 (con errores reales de captura)
  initial/nwp/nwp_initial.csv              pronóstico numérico del viento (NWP) del sitio
  initial/reports/*.pdf                    informes de mantenimiento en texto libre (una parada = un informe)
  incremental/scada/scada_incremental.csv  SCADA 16 a 30-abr-2026 + 20 correcciones de lecturas ya cargadas
  incremental/nwp/nwp_incremental.csv

Y data/verdad/events_truth.csv (la verdad de las paradas, usada solo por qa/ para medir la extracción con IA).

Uso:  python data/gen_data.py     (los PDF requieren reportlab; los CSV solo numpy/pandas)
El parque es ficticio: la ubicación está inspirada en la costa de Ica (Perú), no representa un parque real.
"""
from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pandas as pd

SEED = 42
ROOT = Path(__file__).resolve().parent
LANDING = ROOT / "landing"
TRUTH = ROOT / "verdad"

N_ROWS, N_COLS = 4, 5            # 20 turbinas
SPACING_M = 650.0
ORIGIN_LAT, ORIGIN_LON = -15.2400, -75.2000
RATED_KW = 3450.0
CUT_IN, RATED_V, CUT_OUT = 3.0, 12.0, 25.0
START = pd.Timestamp("2026-01-01 00:00:00")
SPLIT = pd.Timestamp("2026-04-16 00:00:00")   # desde aquí es lote incremental
END = pd.Timestamp("2026-05-01 00:00:00")     # exclusivo

COMPONENTES = {
    "caja_multiplicadora": ["la caja multiplicadora", "el multiplicador", "la caja de engranajes"],
    "rodamiento_generador": ["el rodamiento del generador", "los cojinetes del generador"],
    "sistema_pitch": ["el sistema de pitch", "el actuador de paso de pala", "el control de ángulo de pala"],
    "anemometro": ["el anemómetro", "el sensor de viento de la góndola"],
    "convertidor": ["el convertidor de potencia", "el inversor del convertidor"],
    "sistema_yaw": ["el sistema de orientación (yaw)", "el motor de yaw"],
}
SEVERIDAD_HORAS = {"baja": (4, 10), "media": (11, 30), "alta": (31, 72)}


def power_curve(v: np.ndarray) -> np.ndarray:
    p = np.zeros_like(v)
    ramp = (v >= CUT_IN) & (v < RATED_V)
    p[ramp] = RATED_KW * (v[ramp] ** 3 - CUT_IN ** 3) / (RATED_V ** 3 - CUT_IN ** 3)
    p[(v >= RATED_V) & (v <= CUT_OUT)] = RATED_KW
    return p


def build_turbines() -> pd.DataFrame:
    rows = []
    m_per_deg_lat = 111_320.0
    m_per_deg_lon = 111_320.0 * np.cos(np.radians(ORIGIN_LAT))
    for r in range(N_ROWS):
        for c in range(N_COLS):
            i = r * N_COLS + c + 1
            rows.append(
                dict(
                    turbine_id=f"WTG-{i:02d}",
                    model="GW-3450" if i <= 12 else "GW-3450-HS",
                    rated_kw=RATED_KW,
                    hub_height_m=110 if i <= 12 else 120,
                    lat=round(ORIGIN_LAT + (r * SPACING_M) / m_per_deg_lat, 6),
                    lon=round(ORIGIN_LON + (c * SPACING_M) / m_per_deg_lon, 6),
                    row_from_coast=r,   # la fila 0 es la primera que recibe el viento del sur
                    commissioned="2024-03-15" if i <= 12 else "2025-02-10",
                )
            )
    return pd.DataFrame(rows)


def simulate(rng: np.random.RandomState, turbines: pd.DataFrame):
    hours = pd.date_range(START, END - pd.Timedelta(hours=1), freq="h")
    n = len(hours)
    hod = hours.hour.values
    doy = hours.day_of_year.values
    # viento del sitio: media estacional + ciclo diurno (máx. ~16 h) + AR(1)
    base = 8.8 + 0.6 * np.cos(2 * np.pi * (doy - 30) / 365)
    diurnal = 1.8 * np.cos(2 * np.pi * (hod - 16) / 24)
    ar = np.zeros(n)
    for t in range(1, n):
        ar[t] = 0.93 * ar[t - 1] + rng.normal(0, 0.55)
    site_v = np.clip(base + diurnal + ar, 0.2, 30)
    nwp = np.clip(site_v + rng.normal(0, 0.9, n), 0, 32)  # NWP = verdad + error

    # paradas planificadas: la verdad que luego se «escribe» en PDF
    events = []
    eid = 0
    for _ in range(26):
        t_id = turbines.turbine_id.iloc[rng.randint(0, len(turbines))]
        sev = rng.choice(["baja", "media", "alta"], p=[0.45, 0.4, 0.15])
        lo, hi = SEVERIDAD_HORAS[sev]
        dur = int(rng.randint(lo, hi + 1))
        start_idx = int(rng.randint(24, n - 80))
        comp = list(COMPONENTES)[rng.randint(0, len(COMPONENTES))]
        eid += 1
        events.append(
            dict(
                event_id=f"EV-{eid:03d}",
                turbine_id=t_id,
                fecha_inicio=hours[start_idx].strftime("%Y-%m-%d"),
                hora_inicio=int(hours[start_idx].hour),
                componente=comp,
                severidad=sev,
                horas_parada=dur,
                requiere_repuesto=bool(sev != "baja" and rng.rand() < 0.7),
                _start_idx=start_idx,
            )
        )
    # evitar que dos paradas de la misma turbina se solapen
    events = sorted(events, key=lambda e: (e["turbine_id"], e["_start_idx"]))
    keep, last = [], {}
    for e in events:
        prev = last.get(e["turbine_id"], -1)
        if e["_start_idx"] > prev + 6:
            keep.append(e)
            last[e["turbine_id"]] = e["_start_idx"] + e["horas_parada"]
    events = keep
    ev = pd.DataFrame(events)

    recs = []
    for _, tb in turbines.iterrows():
        wake = 0.965 ** tb.row_from_coast                      # estela: filas traseras ven menos viento
        v = np.clip(site_v * wake * (1 + rng.normal(0, 0.025)) + rng.normal(0, 0.35, n), 0, 32)
        p = power_curve(v) * (1 + rng.normal(0, 0.015, n))
        p = np.clip(p, 0, RATED_KW)
        status = np.array(["RUN"] * n, dtype=object)
        # recorte (curtailment) esporádico: tope de red a 60 %
        curt = rng.rand(n) < 0.012
        p[curt] = np.minimum(p[curt], 0.6 * RATED_KW)
        status[curt] = "CURT"
        # viento bajo cut-in / sobre cut-out = parada operativa normal
        status[(v < CUT_IN)] = "STOP"
        p[(v < CUT_IN)] = -rng.uniform(0, 12, (v < CUT_IN).sum())  # autoconsumo
        # paradas de mantenimiento
        for _, e in ev[ev.turbine_id == tb.turbine_id].iterrows():
            s, d = e._start_idx, e.horas_parada
            p[s : s + d] = 0.0
            status[s : s + d] = "MAINT"
        recs.append(
            pd.DataFrame(
                dict(
                    turbine_id=tb.turbine_id,
                    ts=hours,
                    wind_speed=np.round(v, 2),
                    wind_dir=np.round((200 + rng.normal(0, 18, n)) % 360, 1),
                    power_kw=np.round(p, 1),
                    status=status,
                )
            )
        )
    scada = pd.concat(recs, ignore_index=True)
    # episodio de sensor congelado: WTG-14 repite potencia 14 horas
    idx = scada.index[(scada.turbine_id == "WTG-14") & (scada.ts >= "2026-02-10 06:00") & (scada.ts < "2026-02-10 20:00")]
    scada.loc[idx, "power_kw"] = 1812.4
    scada.loc[idx, "status"] = "RUN"
    site = pd.DataFrame(dict(ts=hours, nwp_wind_speed=np.round(nwp, 2)))
    return scada, site, ev


def ensuciar(scada: pd.DataFrame, rng: np.random.RandomState) -> pd.DataFrame:
    """Convierte el SCADA limpio en el archivo que realmente llega: formatos, centinelas, duplicados, ids malos."""
    df = scada.copy()
    n = len(df)
    fmt = rng.choice(["iso", "dmy", "compact"], size=n, p=[0.72, 0.2, 0.08])
    ts = df.ts
    out = np.where(fmt == "iso", ts.dt.strftime("%Y-%m-%d %H:%M:%S"),
          np.where(fmt == "dmy", ts.dt.strftime("%d/%m/%Y %H:%M"), ts.dt.strftime("%Y%m%d%H%M")))
    df["ts"] = out
    df["wind_speed"] = df.wind_speed.astype(object)
    df.loc[rng.rand(n) < 0.008, "wind_speed"] = -9999
    df["power_kw"] = df.power_kw.astype(object)
    df.loc[rng.rand(n) < 0.004, "power_kw"] = None
    bad = rng.rand(n) < 0.005
    df.loc[bad, "power_kw"] = rng.uniform(-900, -200, bad.sum()).round(1)       # imposible: inválido
    df["status"] = [s if r > 0.15 else (s.lower() if r > 0.07 else f" {s} ") for s, r in zip(df.status, rng.rand(n))]
    badid = rng.rand(n) < 0.005
    df.loc[badid, "turbine_id"] = "WTG-99"
    dup = df.sample(frac=0.015, random_state=SEED)
    df = pd.concat([df, dup], ignore_index=True).sample(frac=1, random_state=SEED + 1).reset_index(drop=True)
    return df


def write_reports(ev: pd.DataFrame, rng: np.random.RandomState) -> None:
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer

    out = LANDING / "initial" / "reports"
    out.mkdir(parents=True, exist_ok=True)
    styles = getSampleStyleSheet()
    tecnicos = ["J. Quispe", "M. Huamán", "R. Salazar", "L. Paredes", "C. Rojas"]
    for _, e in ev.iterrows():
        comp = COMPONENTES[e.componente][rng.randint(0, len(COMPONENTES[e.componente]))]
        fecha = pd.Timestamp(e.fecha_inicio)
        meses = ["ene", "feb", "mar", "abr", "may", "jun"]
        fecha_txt = rng.choice([fecha.strftime("%d/%m/%Y"), f"{fecha.day} de {meses[fecha.month-1]} de {fecha.year}"])
        rep = "Se solicitó repuesto al almacén central." if e.requiere_repuesto else "No se requirió repuesto; se resolvió con insumos de sitio."
        sev_txt = {"baja": "de impacto menor", "media": "de impacto moderado", "alta": "crítica, con riesgo de daño mayor"}[e.severidad]
        body = [
            f"INFORME DE MANTENIMIENTO N.º {e.event_id}",
            f"Parque eólico Pampa Alta · Turbina {e.turbine_id.replace('WTG-', 'WTG ')} ({e.turbine_id})",
            f"El {fecha_txt}, a las {int(e.hora_inicio):02d}:00 h, el SCADA registró una alarma y la turbina quedó fuera de servicio.",
            f"Tras la inspección en góndola se confirmó una falla en {comp}, calificada como {sev_txt} (severidad {e.severidad}).",
            f"La unidad estuvo detenida {int(e.horas_parada)} horas hasta su rearme y retorno a operación normal. {rep}",
            f"Técnico responsable: {tecnicos[rng.randint(0, len(tecnicos))]}. Se recomienda seguimiento vibracional por 7 días.",
        ]
        doc = SimpleDocTemplate(str(out / f"{e.event_id}_{e.turbine_id}.pdf"), pagesize=A4, title=f"Informe {e.event_id}",
                                author="Pampa Alta O&M", invariant=1)
        doc.build([x for line in body for x in (Paragraph(line, styles["Normal"]), Spacer(1, 10))])


def main() -> None:
    rng = np.random.RandomState(SEED)
    turb = build_turbines()
    scada, site, ev = simulate(rng, turb)
    TRUTH.mkdir(parents=True, exist_ok=True)
    scada.to_csv(TRUTH / "scada_limpio.csv.gz", index=False)    # verdad limpia (no se publica en landing)
    ev.drop(columns="_start_idx").to_csv(TRUTH / "events_truth.csv", index=False)

    for sub in ("initial/turbines", "initial/scada", "initial/nwp", "incremental/scada", "incremental/nwp"):
        (LANDING / sub).mkdir(parents=True, exist_ok=True)
    turb.to_csv(LANDING / "initial/turbines/turbines.csv", index=False)

    ini = scada[scada.ts < SPLIT]
    inc = scada[scada.ts >= SPLIT]
    ensuciar(ini, rng).to_csv(LANDING / "initial/scada/scada_initial.csv", index=False)
    dirty_inc = ensuciar(inc, rng)
    # 20 correcciones sobre lecturas ya cargadas (misma llave turbina+hora, potencia revisada)
    corr = ini.sample(20, random_state=SEED).copy()
    corr["power_kw"] = (corr.power_kw.clip(lower=0) * 0.9 + 25).round(1)
    corr["ts"] = corr.ts.dt.strftime("%Y-%m-%d %H:%M:%S")
    corr["status"] = "RUN"
    pd.concat([dirty_inc, corr], ignore_index=True).to_csv(LANDING / "incremental/scada/scada_incremental.csv", index=False)
    site[site.ts < SPLIT].to_csv(LANDING / "initial/nwp/nwp_initial.csv", index=False)
    site[site.ts >= SPLIT].to_csv(LANDING / "incremental/nwp/nwp_incremental.csv", index=False)
    try:
        write_reports(ev, np.random.RandomState(SEED + 7))
    except ImportError:
        print("reportlab no instalado: se omiten los PDF")
    print(f"turbinas={len(turb)} filas_scada_inicial={len(ini)} incremental={len(inc)} eventos={len(ev)}")


if __name__ == "__main__":
    main()
