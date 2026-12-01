"""Los contratos de datos son válidos y los cumple lo que produce el oráculo, sin necesitar un workspace."""
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "qa"))
import contratos  # noqa: E402
import oraculo  # noqa: E402

CONTRATOS = {c["table"]: c for c in contratos.cargar()}


def test_hay_un_contrato_por_tabla_clave():
    assert set(CONTRATOS) == {"silver.scada", "silver.nwp", "silver.turbines", "gold.fact_power_hourly"}


def test_la_estructura_de_cada_contrato_es_valida():
    assert [e for c in CONTRATOS.values() for e in contratos.errores_de_estructura(c)] == []


@pytest.fixture(scope="module")
def datos():
    L = oraculo.L
    turb = pd.read_csv(L / "initial/turbines/turbines.csv")
    turb["commissioned"] = pd.to_datetime(turb.commissioned)
    ids = set(turb.turbine_id)
    s1, _, _ = oraculo.limpiar(pd.read_csv(L / "initial/scada/scada_initial.csv", dtype={"ts": str}), ids)
    s2, _, _ = oraculo.limpiar(pd.read_csv(L / "incremental/scada/scada_incremental.csv", dtype={"ts": str}), ids)
    scada = oraculo.marcar_congelado(pd.concat([s1, s2]).drop_duplicates(["turbine_id", "ts_utc"], keep="last"))
    nwp = pd.concat([pd.read_csv(L / "initial/nwp/nwp_initial.csv"), pd.read_csv(L / "incremental/nwp/nwp_incremental.csv")])
    nwp = nwp.rename(columns={"ts": "ts_utc"}).assign(ts_utc=lambda d: pd.to_datetime(d.ts_utc)).drop_duplicates("ts_utc")
    gold = scada.assign(fecha=scada.ts_utc.dt.date, disponible=scada.status != "MAINT",
                        energia_kwh=lambda d: d.power_kw.where(~d.sensor_congelado, 0.0))
    return {"silver.scada": scada, "silver.nwp": nwp, "silver.turbines": turb, "gold.fact_power_hourly": gold}


def test_los_datos_limpios_cumplen_cada_contrato(datos):
    refs = {"silver.turbines.turbine_id": datos["silver.turbines"].turbine_id}
    for tabla, c in CONTRATOS.items():
        malas = [r for r in contratos.evaluar(c, datos[tabla], refs) if r["violan"]]
        assert malas == [], f"{tabla}: {malas}"


def test_un_dato_malo_si_viola_el_contrato(datos):
    """El evaluador no es un sello de goma: con datos corrompidos tiene que fallar."""
    c = CONTRATOS["silver.scada"]
    refs = {"silver.turbines.turbine_id": datos["silver.turbines"].turbine_id}
    malo = datos["silver.scada"].head(10).copy()
    malo.loc[malo.index[0], "power_kw"] = -5.0
    malo.loc[malo.index[1], "status"] = "RUNNING"
    malo.loc[malo.index[2], "turbine_id"] = "WTG-99"
    malo = pd.concat([malo, malo.head(1)])  # llave duplicada
    viol = {r["regla"]: r["violan"] for r in contratos.evaluar(c, malo, refs) if r["violan"]}
    assert {"power_kw:min_0", "status:valores_permitidos", "llave_primaria_unica"} <= set(viol)
    assert any(k.startswith("turbine_id:referencia") for k in viol)
