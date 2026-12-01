"""Pruebas locales (sin Spark): los datos son reproducibles y el oráculo hace lo que dice su docstring."""
import json
import subprocess
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "qa"))
import oraculo  # noqa: E402


def test_oraculo_reproduce_lo_guardado():
    assert oraculo.main() == json.loads((ROOT / "qa/esperado.json").read_text())


def test_fecha_en_tres_formatos():
    s = pd.Series(["2026-01-01 05:00:00", "01/02/2026 05:00", "202603010500", "basura"])
    assert oraculo.parse_ts(s).isna().tolist() == [False, False, False, True]


def test_limpiar_aplica_las_reglas():
    raw = pd.DataFrame(
        dict(turbine_id=["WTG-01", "WTG-01", "WTG-99", "WTG-02", "WTG-03", "WTG-04"],
             ts=["2026-01-01 00:00:00"] * 2 + ["2026-01-01 00:00:00"] * 4,
             wind_speed=[5, 5, 5, -9999, 5, 5], wind_dir=[200] * 6,
             power_kw=[-20.0, -20.0, 100.0, 50.0, None, -300.0], status=[" run ", " run ", "RUN", "RUN", "RUN", "RUN"]))
    ok, q, dup = oraculo.limpiar(raw, {f"WTG-0{i}" for i in range(1, 5)})
    assert dup == 1                                              # duplicado exacto
    assert q == {"turbina_desconocida": 1, "potencia_nula": 1, "potencia_imposible": 1}
    assert ok.loc[ok.turbine_id == "WTG-01", "power_kw"].iloc[0] == 0   # autoconsumo -> 0
    assert ok.loc[ok.turbine_id == "WTG-01", "status"].iloc[0] == "RUN"
    assert bool(ok.loc[ok.turbine_id == "WTG-02", "viento_faltante"].iloc[0])


def test_sensor_congelado_ignora_potencia_nominal():
    h = pd.date_range("2026-01-01", periods=8, freq="h")
    df = pd.DataFrame(dict(turbine_id="T", ts_utc=h, power_kw=[1812.4] * 6 + [3450.0] * 2, status="RUN"))
    df2 = pd.DataFrame(dict(turbine_id="T", ts_utc=h, power_kw=[3450.0] * 8, status="RUN"))
    assert oraculo.marcar_congelado(df).sensor_congelado.sum() == 6
    assert oraculo.marcar_congelado(df2).sensor_congelado.sum() == 0   # a potencia nominal es normal


def test_generador_es_determinista(tmp_path):
    # corre el generador en el repo y comprueba que no cambia ningún archivo versionado
    subprocess.run([sys.executable, str(ROOT / "data/gen_data.py")], check=True, capture_output=True)
    out = subprocess.run(["git", "status", "--porcelain", "data/landing"], cwd=ROOT, capture_output=True, text=True).stdout
    assert out.strip() == "", out
